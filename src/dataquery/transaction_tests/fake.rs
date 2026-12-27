//! Transactions on a store that behaves differently from PostgreSQL.

use std::{
    error::Error,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::FutureExt;
use tokio::time::sleep;

use super::{
    Definition, Ended, Endpoint, Graph, Plain, Reported, Step, Work, decide, define, kind, then,
};
use crate::{
    dataquery::{
        self, HandlerError, HandlerResult, Operation, StreamContext,
        collector::Emissions,
        transaction::{
            NativeTransaction, TransactionScope, TransactionStore, make_transaction_endpoint,
        },
    },
    operators::TransactionStream,
    runtime::{
        common::{MessageContext, Payload},
        config::{QueryEndpointConfig, TransactionIsolationLevel},
        environment::metrics::Metrics,
        transaction::{
            TransactionCollectorFunc,
            TransactionDecision::{self, Commit, Continue, Rollback},
            TransactionError,
            TransactionOutcome::{self, Committed, Failed, Joined, RolledBack, Unknown},
        },
    },
};

type Level = Option<TransactionIsolationLevel>;

#[derive(Default)]
struct State {
    written: Mutex<Vec<i32>>,
    log: Mutex<Vec<&'static str>>,
    commit_error: Mutex<Option<TransactionError>>,
    commit_time: Mutex<Duration>,
    begin_fails: AtomicBool,
    failed_operation_aborts: AtomicBool,
    operation_timeout: Mutex<Duration>,
    open: AtomicUsize,
    begun: AtomicUsize,
    running: AtomicUsize,
}

#[derive(Clone, Default)]
struct Store(Arc<State>);

struct Native {
    state: Arc<State>,
    work: Vec<i32>,
    ended: bool,
}

impl Native {
    fn end(&mut self, how: &'static str) {
        if !std::mem::replace(&mut self.ended, true) {
            self.state.log.lock().unwrap().push(how);
            self.state.open.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Drop for Native {
    fn drop(&mut self) {
        self.end("closed");
    }
}

#[async_trait]
impl NativeTransaction for Native {
    fn operation_timeout(&self) -> Duration {
        *self.state.operation_timeout.lock().unwrap()
    }

    async fn commit(mut self: Box<Self>) -> Result<(), TransactionError> {
        let time = *self.state.commit_time.lock().unwrap();
        sleep(time).await;
        self.end("commit");
        if let Some(error) = self.state.commit_error.lock().unwrap().take() {
            return Err(error);
        }
        self.state.written.lock().unwrap().append(&mut self.work);
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> HandlerResult {
        self.end("rollback");
        Ok(())
    }

    async fn operation_error(&mut self, error: HandlerError) -> (HandlerError, bool) {
        let usable = !self.state.failed_operation_aborts.load(Ordering::SeqCst);
        (error, usable)
    }
}

#[async_trait]
impl TransactionStore for Store {
    type Native = Native;
    type Options = Level;

    fn identity(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }

    fn options(&self, config: &QueryEndpointConfig) -> Level {
        config.isolation_level
    }

    fn check_join(&self, outer: &Level, inner: &Level) -> HandlerResult {
        if inner > outer {
            return Err("stricter".into());
        }
        Ok(())
    }

    async fn begin(&self, _: &str, _: &Level) -> Result<Native, HandlerError> {
        if self.0.begin_fails.load(Ordering::SeqCst) {
            return Err("no connection".into());
        }
        self.0.begun.fetch_add(1, Ordering::SeqCst);
        self.0.open.fetch_add(1, Ordering::SeqCst);
        Ok(Native {
            state: Arc::clone(&self.0),
            work: Vec::new(),
            ended: false,
        })
    }
}

#[derive(Debug)]
struct Failure;

impl std::fmt::Display for Failure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("no")
    }
}

impl Error for Failure {}

type Action = Arc<
    dyn Fn(MessageContext, i32) -> futures::future::BoxFuture<'static, HandlerResult> + Send + Sync,
>;

struct Write {
    store: Store,
    action: Option<Action>,
    /// A plain Query: it joins, or writes by itself.
    query: bool,
}

#[async_trait]
impl Operation<(), i32, i32, Reported, Plain> for Write {
    async fn execute(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
        _: &mut (),
        value: Payload<i32>,
        _: &Plain,
    ) -> HandlerResult {
        let scope = if self.query {
            match TransactionScope::find(sc.invocation(), self.store.identity()) {
                Some(scope) => scope,
                None => {
                    self.store.0.written.lock().unwrap().push(*value);
                    return Ok(());
                }
            }
        } else {
            TransactionScope::require(sc.invocation(), sc.stream.name())?
        };
        let mut operation = scope.operation(sc.invocation(), context).await?;
        let emissions = Emissions::default();
        let results = sc.collect.buffered(&emissions);
        let state = Arc::clone(&self.store.0);
        let context = operation.context();
        let result = async {
            let native = operation.native::<Native>()?;
            assert_eq!(state.running.fetch_add(1, Ordering::SeqCst), 0);
            tokio::task::yield_now().await;
            let result = match &self.action {
                Some(action) => action(context.clone(), *value).await,
                None => Ok(()),
            };
            state.running.fetch_sub(1, Ordering::SeqCst);
            result?;
            native.work.push(*value);
            results.collect(context, *value).await;
            Ok(())
        }
        .await;
        let result = operation.finish(result).await;
        emissions.deliver().await;
        result
    }
}

impl Store {
    fn written(&self) -> Vec<i32> {
        self.0.written.lock().unwrap().clone()
    }
    fn log(&self) -> Vec<&'static str> {
        self.0.log.lock().unwrap().clone()
    }
    fn open(&self) -> usize {
        self.0.open.load(Ordering::SeqCst)
    }

    fn step(
        &self,
        graph: &Graph,
        handler: Plain,
        action: Option<Action>,
        after: Option<super::Then>,
    ) -> Step {
        let write = Write {
            store: self.clone(),
            action,
            query: false,
        };
        graph.statement(after, |stream| {
            dataquery::make_statement_consumer(stream, Arc::new(handler), write).unwrap();
        })
    }

    fn write(&self, graph: &Graph) -> Step {
        self.step(graph, Plain::default(), None, None)
    }

    fn acting<F, Fut>(&self, graph: &Graph, action: F) -> Step
    where
        F: Fn(MessageContext, i32) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        let action: Action = Arc::new(move |context, value| Box::pin(action(context, value)));
        self.step(graph, Plain::default(), Some(action), None)
    }

    fn query(&self, graph: &Graph) -> Step {
        let write = Write {
            store: self.clone(),
            action: None,
            query: true,
        };
        graph.query(|stream| {
            dataquery::make_endpoint_consumer(stream, Plain::default(), write)
                .map(|consumer| stream.set_query_consumer(consumer))
                .unwrap()
                .unwrap();
        })
    }

    fn bind(&self, entry: &TransactionStream<i32, i32>) -> Ended {
        self.bind_with(entry, Endpoint::default())
    }

    fn bind_with(&self, entry: &TransactionStream<i32, i32>, handler: Endpoint<Level>) -> Ended {
        let ended = Arc::clone(&handler.ended);
        make_transaction_endpoint(entry, self.clone(), handler).unwrap();
        ended
    }
}

fn ended(ended: &Ended) -> Vec<(TransactionOutcome, Option<&'static str>)> {
    ended.lock().unwrap().clone()
}

const SAVE: &[Definition] = &[define("Save")];

fn setup() -> (Store, Graph) {
    (Store::default(), Graph::new(SAVE))
}

async fn call(
    entry: &TransactionStream<i32, i32>,
    decisions: &[TransactionDecision],
) -> Result<(), TransactionError> {
    entry
        .consume(MessageContext::new(), 7, decide(decisions))
        .await
}

fn is(result: &Result<(), TransactionError>, expected: &str) {
    match result {
        Ok(()) => panic!("expected {expected}"),
        Err(error) => assert_eq!(kind(error), expected, "{error}"),
    }
}

#[tokio::test]
async fn the_decision_is_executed_before_the_call_returns() {
    for (decision, written, outcome) in [
        (Commit, vec![1, 2], Committed),
        (Rollback, vec![], RolledBack),
    ] {
        let (store, graph) = setup();
        let write = store.write(&graph);
        let step = write.clone();
        let save = graph.transaction("Save", move |context, value, out| {
            let write = step.clone();
            async move {
                write.run(&context, 1).await;
                write.run(&context, 2).await;
                out.out(context, value).await;
            }
        });
        let log = store.bind(&save);
        let probe = store.clone();
        let collector =
            TransactionCollectorFunc(move |context: MessageContext, value: Payload<i32>| {
                assert_eq!(*value, 7);
                // The collector runs outside the transaction and only decides.
                assert!(TransactionScope::find(&context, probe.identity()).is_none());
                assert!(probe.log().is_empty());
                async move { decision }
            });
        save.consume(MessageContext::new(), 7, Arc::new(collector))
            .await
            .unwrap();
        assert_eq!((store.written(), store.open()), (written, 0));
        assert_eq!(write.values(), [1, 2]);
        assert_eq!(ended(&log), [(outcome, None)]);
    }
}

#[tokio::test]
async fn a_failed_operation_leaves_through_the_error_output() {
    for aborts in [false, true] {
        let (store, graph) = setup();
        store
            .0
            .failed_operation_aborts
            .store(aborts, Ordering::SeqCst);
        let good = store.write(&graph);
        let bad = store.acting(&graph, |_, _| async { Err(Failure.into()) });
        let failed = bad.clone();
        let save = graph.transaction("Save", move |context, value, out| {
            let (good, bad) = (good.clone(), bad.clone());
            async move {
                good.run(&context, 1).await;
                bad.run(&context, 2).await;
                bad.run(&context, 3).await;
                out.out(context, value).await;
            }
        });
        let log = store.bind(&save);
        let result = call(&save, &[Commit]).await;
        assert_eq!(failed.errors().len(), 2);
        assert_eq!(failed.errors()[0].text, "no");
        if aborts {
            is(&result, "aborted");
            let error = result.unwrap_err();
            assert!(error.source().unwrap().is::<Failure>(), "typed cause");
            assert_eq!(
                error.to_string(),
                "Transaction \"Save\": transaction aborted: no"
            );
            assert_eq!(ended(&log), [(Failed, Some("aborted"))]);
            assert!(store.written().is_empty());
        } else {
            result.unwrap();
            assert_eq!(store.written(), [1]);
        }
        assert_eq!(store.open(), 0);
    }
}

#[tokio::test]
async fn the_next_operation_runs_inside_the_emission() {
    let (store, graph) = setup();
    let second = store.write(&graph);
    let first = store.step(
        &graph,
        Plain::default(),
        None,
        then(move |context, value| {
            let second = second.clone();
            async move { second.run(&context, value + 1).await }
        }),
    );
    let save = graph.transaction("Save", move |context, value, out| {
        let first = first.clone();
        async move {
            first.run(&context, 1).await;
            out.out(context, value).await;
        }
    });
    store.bind(&save);
    call(&save, &[Commit]).await.unwrap();
    assert_eq!(store.written(), [1, 2]);
}

#[tokio::test]
async fn the_application_decides_after_the_context_has_ended() {
    for deadline in [true, false] {
        for decision in [Commit, Rollback, Continue] {
            let (store, graph) = setup();
            let write = store.write(&graph);
            let late = store.write(&graph);
            let refused = late.clone();
            let caller = MessageContext::new();
            let cancelled = caller.clone();
            let save = graph.transaction("Save", move |context, value, out| {
                let (write, late, cancelled) = (write.clone(), late.clone(), cancelled.clone());
                async move {
                    write.run(&context, 1).await;
                    if !deadline {
                        cancelled.cancel();
                    }
                    sleep(Duration::from_millis(40)).await;
                    late.run(&context, 2).await;
                    out.out(context, value).await;
                }
            });
            store.bind_with(
                &save,
                Endpoint {
                    timeout: deadline.then_some(Duration::from_millis(20)),
                    ..Endpoint::default()
                },
            );
            let collector = decide(&[decision]);
            let result = save.consume(caller, 7, collector.clone()).await;
            if decision == Continue {
                is(&result, "no decision");
            } else {
                result.unwrap();
            }
            assert_eq!(refused.errors().len(), 1);
            assert_eq!(collector.seen(), [7]);
            let written = if decision == Commit { vec![1] } else { vec![] };
            assert_eq!((store.written(), store.open()), (written, 0));
        }
    }
}

#[tokio::test]
async fn no_result_rolls_back_when_the_context_ends() {
    let (store, graph) = setup();
    let save = graph.transaction("Save", |_, _, _| async {});
    let log = store.bind(&save);
    let context = MessageContext::new().with_timeout_limit(Duration::from_millis(20));
    let result = save.consume(context, 7, decide(&[Commit])).await;
    is(&result, "no decision");
    assert_eq!((store.log(), store.open()), (vec!["rollback"], 0));
    assert_eq!(ended(&log), [(RolledBack, Some("no decision"))]);
}

#[tokio::test]
async fn an_operation_is_interrupted_by_its_timeout_not_the_call() {
    let (store, graph) = setup();
    *store.0.operation_timeout.lock().unwrap() = Duration::from_millis(20);
    let slow = store.acting(&graph, |context, _| async move {
        context.cancelled().await;
        Err("timeout".into())
    });
    let write = store.write(&graph);
    let failed = slow.clone();
    let save = graph.transaction("Save", move |context, value, out| {
        let (slow, write) = (slow.clone(), write.clone());
        async move {
            slow.run(&context, 1).await;
            write.run(&context, 2).await;
            out.out(context, value).await;
        }
    });
    store.bind(&save);
    call(&save, &[Commit]).await.unwrap();
    assert_eq!((failed.errors().len(), store.written()), (1, vec![2]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_branches_are_queued() {
    let (store, graph) = setup();
    let write = store.write(&graph);
    let save = graph.transaction("Save", move |context, _, out| {
        let write = write.clone();
        async move {
            for number in 0..8 {
                let (write, context, out) = (write.clone(), context.clone(), out.clone());
                tokio::spawn(async move {
                    write.run(&context, number).await;
                    out.out(context, number).await;
                });
            }
        }
    });
    store.bind(&save);
    let mut decisions = [Continue; 8];
    decisions[7] = Commit;
    call(&save, &decisions).await.unwrap();
    let mut written = store.written();
    written.sort();
    assert_eq!(written, (0..8).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn results_after_the_decision_are_dropped_and_callbacks_do_not_overlap() {
    let (store, graph) = setup();
    let finished = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::clone(&finished);
    let save = graph.transaction("Save", move |context, _, out| {
        for number in 0..3 {
            let (context, out, release) = (context.clone(), out.clone(), Arc::clone(&release));
            tokio::spawn(async move {
                out.out(context, number).await;
                release.add_permits(1);
            });
        }
        async {}
    });
    store.bind(&save);
    let calls = Arc::new(AtomicUsize::new(0));
    let running = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let collector = TransactionCollectorFunc(move |_: MessageContext, _: Payload<i32>| {
        let (calls, running) = (Arc::clone(&counted), Arc::clone(&running));
        async move {
            assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0);
            sleep(Duration::from_millis(5)).await;
            running.fetch_sub(1, Ordering::SeqCst);
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                Commit
            } else {
                Continue
            }
        }
    });
    save.consume(MessageContext::new(), 0, Arc::new(collector))
        .await
        .unwrap();
    let _ = finished.acquire_many(3).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn late_operations_are_refused() {
    let (store, graph) = setup();
    let (write, query) = (store.write(&graph), store.query(&graph));
    let (late_write, late_query) = (write.clone(), query.clone());
    let kept = Arc::new(Mutex::new(None));
    let keep = Arc::clone(&kept);
    let save = graph.transaction("Save", move |context, value, out| {
        *keep.lock().unwrap() = Some((context.clone(), out.clone()));
        async move { out.out(context, value).await }
    });
    store.bind(&save);
    let collector = decide(&[Commit]);
    save.consume(MessageContext::new(), 7, collector.clone())
        .await
        .unwrap();
    let (context, out) = kept.lock().unwrap().take().unwrap();
    late_write.run(&context, 1).await;
    late_query.run(&context, 2).await;
    out.out(context, 99).await;
    assert_eq!(
        (write.kinds(), query.kinds()),
        (vec!["closed"], vec!["closed"])
    );
    assert_eq!((store.written(), collector.seen()), (vec![], vec![7]));
}

#[tokio::test]
async fn a_statement_needs_a_transaction_and_a_query_joins_one() {
    let (store, graph) = setup();
    let (write, query) = (store.write(&graph), store.query(&graph));
    let (outside, plain) = (write.clone(), query.clone());
    let save = graph.transaction("Save", move |context, value, out| {
        let (write, query) = (write.clone(), query.clone());
        async move {
            write.run(&context, 1).await;
            query.run(&context, 2).await;
            out.out(context, value).await;
        }
    });
    store.bind(&save);
    call(&save, &[Rollback]).await.unwrap();
    assert!(store.written().is_empty());
    call(&save, &[Commit]).await.unwrap();
    outside.run(&MessageContext::new(), 9).await;
    assert_eq!(outside.kinds(), ["required"]);
    assert!(outside.errors()[0].text.contains("\"Write\""));
    plain.run(&MessageContext::new(), 3).await;
    assert_eq!(store.written(), [1, 2, 3]);
}

#[tokio::test]
async fn a_nested_call_joins() {
    for decision in [Commit, Rollback] {
        let store = Store::default();
        let graph = Graph::new(&[define("Inner"), define("Outer")]);
        let write = store.write(&graph);
        let step = write.clone();
        let inner = graph.transaction("Inner", move |context, value, out| {
            let write = step.clone();
            async move {
                write.run(&context, 2).await;
                out.out(context, value).await;
            }
        });
        let inner_log = store.bind(&inner);
        let probe = store.clone();
        let outer = graph.transaction("Outer", move |context, value, out| {
            let (write, inner, probe) = (write.clone(), inner.clone(), probe.clone());
            async move {
                write.run(&context, 1).await;
                inner
                    .consume(context.clone(), value, decide(&[decision]))
                    .await
                    .unwrap();
                assert!(probe.log().is_empty());
                write.run(&context, 3).await;
                out.out(context, value).await;
            }
        });
        store.bind(&outer);
        let result = call(&outer, &[Commit]).await;
        if decision == Commit {
            result.unwrap();
            assert_eq!(store.written(), [1, 2, 3]);
            assert_eq!(ended(&inner_log), [(Joined, None)]);
        } else {
            is(&result, "aborted");
            let text = result.unwrap_err().to_string();
            assert!(text.contains("\"Inner\" was rolled back"), "{text}");
            assert_eq!(ended(&inner_log), [(RolledBack, None)]);
            assert!(store.written().is_empty());
        }
        assert_eq!(store.0.begun.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn a_stricter_nested_call_is_refused_and_another_store_is_separate() {
    let (store, other) = (Store::default(), Store::default());
    let graph = Graph::new(&[
        Definition {
            level: Some(TransactionIsolationLevel::Serializable),
            ..define("Strict")
        },
        define("Separate"),
        define("Outer"),
    ]);
    let (write, separate_write) = (store.write(&graph), other.write(&graph));
    let strict = graph.transaction("Strict", |_, _, _| async { panic!("must not run") });
    store.bind(&strict);
    let separate = graph.transaction("Separate", move |context, value, out| {
        let write = separate_write.clone();
        async move {
            write.run(&context, 1).await;
            out.out(context, value).await;
        }
    });
    other.bind(&separate);
    let outer = graph.transaction("Outer", move |context, value, out| {
        let (strict, separate, write) = (strict.clone(), separate.clone(), write.clone());
        async move {
            let refused = strict
                .consume(context.clone(), value, decide(&[Commit]))
                .await;
            is(&refused, "not started");
            assert!(refused.unwrap_err().to_string().contains("stricter"));
            separate
                .consume(context.clone(), value, decide(&[Commit]))
                .await
                .unwrap();
            write.run(&context, 2).await;
            out.out(context, value).await;
        }
    });
    store.bind(&outer);
    call(&outer, &[Rollback]).await.unwrap();
    assert_eq!((store.written(), other.written()), (vec![], vec![1]));
    assert_eq!((store.open(), other.open()), (0, 0));
}

fn failed(make: fn(String, Arc<dyn Error + Send + Sync>) -> TransactionError) -> TransactionError {
    make("Save".into(), Arc::new(Failure))
}

#[tokio::test]
async fn commit_errors_keep_their_meaning() {
    for (error, expected, outcome) in [
        (
            failed(|transaction, source| TransactionError::Conflict {
                transaction,
                source,
            }),
            "conflict",
            Failed,
        ),
        (
            failed(|transaction, source| TransactionError::CommitFailed {
                transaction,
                source,
            }),
            "commit failed",
            Failed,
        ),
        (
            failed(|transaction, source| TransactionError::OutcomeUnknown {
                transaction,
                source,
            }),
            "unknown",
            Unknown,
        ),
    ] {
        let (store, graph) = setup();
        *store.0.commit_error.lock().unwrap() = Some(error);
        let save = graph.transaction("Save", |context, value, out| async move {
            out.out(context, value).await;
        });
        let log = store.bind(&save);
        let result = call(&save, &[Commit]).await;
        is(&result, expected);
        assert!(result.unwrap_err().source().unwrap().is::<Failure>());
        assert_eq!(ended(&log), [(outcome, Some(expected))]);
    }
}

#[tokio::test(start_paused = true)]
async fn an_unconfirmed_commit_is_unknown_and_closes_the_connection() {
    let (store, graph) = setup();
    *store.0.commit_time.lock().unwrap() = Duration::from_secs(60);
    let save = graph.transaction("Save", |context, value, out| async move {
        out.out(context, value).await;
    });
    let log = store.bind(&save);
    is(&call(&save, &[Commit]).await, "unknown");
    assert_eq!((store.log(), store.open()), (vec!["closed"], 0));
    assert_eq!(ended(&log), [(Unknown, Some("unknown"))]);
}

#[tokio::test]
async fn not_started() {
    for reason in ["refused", "store", "disabled", "cancelled"] {
        let store = Store::default();
        store
            .0
            .begin_fails
            .store(reason == "store", Ordering::SeqCst);
        let graph = Graph::new(&[Definition {
            enabled: reason != "disabled",
            ..define("Save")
        }]);
        let save = graph.transaction("Save", |_, _, _| async { panic!("must not run") });
        let log = store.bind_with(
            &save,
            Endpoint {
                refuse: reason == "refused",
                ..Endpoint::default()
            },
        );
        let context = MessageContext::new();
        if reason == "cancelled" {
            context.cancel();
        }
        let result = save.consume(context, 7, decide(&[Commit])).await;
        is(&result, "not started");
        assert_eq!(store.open(), 0);
        let expected = usize::from(matches!(reason, "store" | "cancelled"));
        assert_eq!(ended(&log).len(), expected, "{reason}");
    }
}

#[tokio::test]
async fn a_panic_closes_the_connection() {
    for place in ["body", "operation", "behind", "collector"] {
        let (store, graph) = setup();
        let write = store.step(
            &graph,
            Plain::default(),
            Some(Arc::new(move |_, _| {
                Box::pin(async move {
                    assert_ne!(place, "operation");
                    Ok(())
                })
            })),
            then(move |_, _| async move { assert_ne!(place, "behind") }),
        );
        let save = graph.transaction("Save", move |context, value, out| {
            let write = write.clone();
            async move {
                write.run(&context, 1).await;
                assert_ne!(place, "body");
                out.out(context, value).await;
            }
        });
        store.bind(&save);
        let collector = TransactionCollectorFunc(move |_: MessageContext, _: Payload<i32>| {
            assert_ne!(place, "collector");
            async { Commit }
        });
        let consumed = save.consume(MessageContext::new(), 7, Arc::new(collector));
        let result = std::panic::AssertUnwindSafe(consumed).catch_unwind().await;
        assert!(result.is_err(), "{place}");
        assert_eq!((store.log(), store.open()), (vec!["closed"], 0), "{place}");
        assert!(store.written().is_empty());
    }
}

#[tokio::test]
async fn a_collector_that_panics_on_another_task_ends_the_call() {
    let (store, graph) = setup();
    let save = graph.transaction("Save", |context, value, out| async move {
        tokio::spawn(async move { out.out(context, value).await });
    });
    store.bind(&save);
    let collector = TransactionCollectorFunc(|_: MessageContext, value: Payload<i32>| {
        assert_ne!(*value, 7);
        async { Commit }
    });
    let result = save
        .consume(MessageContext::new(), 7, Arc::new(collector))
        .await;
    is(&result, "no decision");
    assert_eq!(store.log(), ["rollback"]);
}

/// Polls the call until `ready`, then drops it.
async fn abandon(call: impl Future<Output = Result<(), TransactionError>>, ready: Work) {
    tokio::select! {
        biased;
        _ = call => panic!("the call has ended"),
        () = ready => {},
    }
}

#[tokio::test]
async fn a_dropped_call_closes_the_connection() {
    for place in ["operation", "body", "commit"] {
        let (store, graph) = setup();
        if place == "commit" {
            *store.0.commit_time.lock().unwrap() = Duration::from_secs(60);
        }
        let write = store.acting(&graph, move |_, _| async move {
            if place == "operation" {
                std::future::pending::<()>().await;
            }
            Ok(())
        });
        let save = graph.transaction("Save", move |context, value, out| {
            let write = write.clone();
            async move {
                write.run(&context, 1).await;
                if place == "body" {
                    std::future::pending::<()>().await;
                }
                out.out(context, value).await;
            }
        });
        let log = store.bind(&save);
        abandon(
            call(&save, &[Commit]),
            Box::pin(sleep(Duration::from_millis(20))),
        )
        .await;
        assert_eq!((store.log(), store.open()), (vec!["closed"], 0), "{place}");
        assert!(store.written().is_empty());
        assert!(ended(&log).is_empty());
    }
}

#[tokio::test]
async fn an_operation_on_another_task_closes_the_connection_of_a_dropped_call() {
    let (store, graph) = setup();
    let release = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::clone(&release);
    let write = store.acting(&graph, move |_, _| {
        let gate = Arc::clone(&gate);
        async move {
            gate.notified().await;
            Ok(())
        }
    });
    let done = write.clone();
    let save = graph.transaction("Save", move |context, _, _| {
        let write = write.clone();
        async move {
            tokio::spawn(async move { write.run(&context, 1).await });
        }
    });
    store.bind(&save);
    abandon(
        call(&save, &[Commit]),
        Box::pin(sleep(Duration::from_millis(20))),
    )
    .await;
    assert_eq!(store.open(), 1, "the operation still uses it");
    release.notify_one();
    while done.values().is_empty() {
        tokio::task::yield_now().await;
    }
    assert_eq!((store.log(), store.open()), (vec!["closed"], 0));
}

#[tokio::test]
async fn a_dropped_operation_or_nested_call_forbids_the_commit() {
    for nested in [false, true] {
        let store = Store::default();
        let graph = Graph::new(&[define("Save"), define("Inner")]);
        let slow = store.acting(&graph, |_, _| async {
            std::future::pending::<()>().await;
            Ok(())
        });
        let write = store.write(&graph);
        let refused = write.clone();
        let inner = graph.transaction("Inner", |_, _, _| std::future::pending());
        store.bind(&inner);
        let save = graph.transaction("Save", move |context, value, out| {
            let (slow, write, inner) = (slow.clone(), write.clone(), inner.clone());
            async move {
                let limit = Duration::from_millis(10);
                if nested {
                    let call = inner.consume(context.clone(), value, decide(&[Commit]));
                    tokio::time::timeout(limit, call).await.unwrap_err();
                } else {
                    let run = slow.run(&context, 1);
                    tokio::time::timeout(limit, run).await.unwrap_err();
                }
                write.run(&context, 2).await;
                out.out(context, value).await;
            }
        });
        store.bind(&save);
        let result = call(&save, &[Commit]).await;
        is(&result, "aborted");
        assert!(result.unwrap_err().to_string().contains("interrupted"));
        // An interrupted operation leaves no connection for the next one.
        assert_eq!(refused.errors().len(), usize::from(!nested));
        assert_eq!((store.written(), store.open()), (vec![], 0));
    }
}

#[tokio::test]
async fn an_operation_cannot_wait_for_its_own_connection() {
    let store = Store::default();
    let graph = Graph::new(&[define("Save"), define("Inner")]);
    let other = store.write(&graph);
    let refused = other.clone();
    let inner = graph.transaction("Inner", |_, _, _| async { panic!("must not run") });
    store.bind(&inner);
    let write = store.acting(&graph, move |context, value| {
        let (other, inner) = (other.clone(), inner.clone());
        async move {
            other.run(&context, value).await;
            is(
                &inner.consume(context, value, decide(&[Commit])).await,
                "not started",
            );
            Ok(())
        }
    });
    let save = graph.transaction("Save", move |context, value, out| {
        let write = write.clone();
        async move {
            write.run(&context, 1).await;
            out.out(context, value).await;
        }
    });
    store.bind(&save);
    call(&save, &[Commit]).await.unwrap();
    assert!(refused.errors()[0].text.contains("before it has finished"));
    assert_eq!(store.written(), [1]);
}

#[tokio::test]
async fn a_replaced_context_does_not_lose_the_transaction() {
    let (store, graph) = setup();
    let write = store.step(&graph, Plain { detached: true }, None, None);
    let step = write.clone();
    let save = graph.transaction("Save", move |context, value, out| {
        let write = step.clone();
        async move {
            write.run(&context, 1).await;
            out.out(context, value).await;
        }
    });
    store.bind(&save);
    call(&save, &[Rollback]).await.unwrap();
    assert_eq!((write.values(), write.errors().len()), (vec![1], 0));
    assert!(store.written().is_empty());
}

#[tokio::test]
async fn metrics_and_an_incomplete_transaction() {
    let store = Store::default();
    let graph = Graph::with_metrics(SAVE, Metrics::default());
    let holder = Arc::new(OnceLock::new());
    let step = Arc::clone(&holder);
    let save = graph.transaction("Save", move |context, value, out| {
        let write: Step = Step::clone(step.get().unwrap());
        async move {
            write.run(&context, 1).await;
            out.out(context, value).await;
        }
    });
    let error = graph.environment.build_runtime_streams().unwrap_err();
    assert!(error.to_string().contains("an endpoint"), "{error}");
    store.bind(&save);
    graph.environment.build_runtime_streams().unwrap();
    assert!(holder.set(store.write(&graph)).is_ok());
    call(&save, &[Commit]).await.unwrap();
    holder.get().unwrap().run(&MessageContext::new(), 1).await;
    let rendered = graph.environment.metrics().render_prometheus();
    for line in [
        "dataquery_endpoint_requests_total{connector=\"database\",endpoint=\"Save options\",operation=\"Transaction\"} 1",
        "dataquery_statement_requests_total{operation=\"Execute\",statement=\"Write\"} 2",
        "dataquery_statement_results_total{operation=\"Execute\",statement=\"Write\"} 1",
        "dataquery_statement_failures_total{operation=\"Execute\",outcome=\"error\",statement=\"Write\"} 1",
    ] {
        assert!(rendered.contains(line), "{line}\n{rendered}");
    }
}
