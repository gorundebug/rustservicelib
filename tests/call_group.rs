use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use servicelib::{
    CallError, CallGroupStreamConfig, CallMode, CallResult, CallableSubStream, Collect,
    MessageContext, Payload, SubStream, SubStreamCollector, SubStreamCollectorFunc,
    SubStreamConfig, SubStreamEntry,
    operators::{
        CallGroupFunction, CallGroupStream, MapFunction, make_group_call, make_ordered_group_call,
    },
    runtime::{
        config::{
            CallSemantics, MapStreamConfig, RuntimeConfig, RuntimeStreamConfig, StreamConfig,
        },
        environment::{RuntimeEnvironment, RuntimeResult},
    },
};
use tokio::sync::Notify;

#[derive(Default)]
struct Results {
    first: CallResult<i32>,
    second: CallResult<i32>,
}

struct Function {
    outcomes: Arc<Mutex<Vec<Results>>>,
    stop: bool,
}
impl CallGroupFunction<i32, Results, i32> for Function {
    const CAN_STOP: bool = true;
    fn done(&self, _: MessageContext, _: &i32, results: &Results) -> bool {
        self.stop && results.first.ok()
    }
    async fn results(
        &self,
        ctx: MessageContext,
        value: &i32,
        results: &Results,
        out: &impl Collect<i32>,
    ) {
        assert!(ctx.deadline().is_none());
        assert!(results.first.ok());
        let copy = Results {
            first: CallResult {
                value: results.first.value.clone(),
                err: None,
            },
            second: CallResult {
                value: results.second.value.clone(),
                err: match results.second.err.as_ref() {
                    Some(CallError::NotStarted { cause, .. })
                        if matches!(cause.as_ref(), CallError::Stopped { .. }) =>
                    {
                        Some(CallError::NotStarted {
                            cause: Box::new(CallError::Stopped { cause: None }),
                            request_error: None,
                        })
                    }
                    Some(CallError::NotStarted { cause, .. })
                        if matches!(cause.as_ref(), CallError::DeadlineExceeded) =>
                    {
                        Some(CallError::NotStarted {
                            cause: Box::new(CallError::DeadlineExceeded),
                            request_error: None,
                        })
                    }
                    Some(error) => panic!("unexpected call error: {error}"),
                    None => None,
                },
            },
        };
        self.outcomes.lock().unwrap().push(copy);
        out.out(ctx, *value).await;
    }
}

struct Echo;
impl MapFunction<i32, i32> for Echo {
    async fn map(
        &self,
        ctx: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl Collect<i32>,
    ) {
        tokio::task::yield_now().await;
        out.out(ctx.clone(), *value).await;
        out.out(ctx, -1).await;
    }
}

struct Handle {
    entry: SubStream<i32, i32>,
    config: SubStreamConfig,
}
impl SubStreamEntry for Handle {
    fn config(&self) -> &SubStreamConfig {
        &self.config
    }
}
#[async_trait]
impl CallableSubStream<i32, i32> for Handle {
    async fn consume(
        &self,
        ctx: MessageContext,
        value: i32,
        collector: Arc<dyn SubStreamCollector<i32>>,
    ) -> RuntimeResult<()> {
        self.entry.consume(ctx, value, collector).await
    }
}

fn stream(id: i32, source: i32) -> StreamConfig {
    let mut cfg = StreamConfig::new(id, format!("S{id}"));
    cfg.id_source = source;
    cfg.id_service = 1;
    cfg.value_type = Some("int32".into());
    cfg
}

async fn run(mode: CallMode, stop: bool, request_wait: bool) -> Results {
    let first_cfg = SubStreamConfig::from(stream(1, 2));
    let second_cfg = SubStreamConfig::from(stream(3, 4));
    let root_cfg = SubStreamConfig::from(stream(5, 6));
    let a_cfg = MapStreamConfig::from(stream(2, 1));
    let b_cfg = MapStreamConfig::from(stream(4, 3));
    let group_cfg = CallGroupStreamConfig {
        stream: stream(6, 5),
        call_mode: mode,
        timeout: Duration::from_millis(if request_wait { 40 } else { 1000 }),
        stop_early: stop,
    };
    let env = RuntimeEnvironment::default();
    env.publish_runtime_config(Arc::new(
        RuntimeConfig::from_parts(
            CallSemantics::FunctionCall,
            [],
            [
                RuntimeStreamConfig::from(first_cfg.clone()),
                a_cfg.clone().into(),
                second_cfg.clone().into(),
                b_cfg.clone().into(),
                root_cfg.clone().into(),
                group_cfg.clone().into(),
            ],
            [],
            [],
            [],
            [],
        )
        .unwrap(),
    ))
    .unwrap();
    let entry = |cfg: SubStreamConfig, map: &MapStreamConfig| {
        let substream = SubStream::new(&cfg, env.clone());
        let output = substream.stream().map(map, Echo).unwrap();
        substream.set_source(&output).unwrap();
        Arc::new(Handle {
            entry: substream,
            config: cfg,
        }) as Arc<dyn servicelib::SubStreamHandle<i32, i32>>
    };
    let a = entry(first_cfg, &a_cfg);
    let b = entry(second_cfg, &b_cfg);
    let first = make_group_call(
        a,
        |_, value: &i32| Box::pin(std::future::ready(Ok(*value))),
        |r: &mut Results| &mut r.first,
    );
    let second = if mode == CallMode::Sequential {
        make_ordered_group_call(
            b,
            |_, value: &i32, results: &Results| {
                Box::pin(std::future::ready(Ok(
                    *value + **results.first.value.as_ref().unwrap()
                )))
            },
            |r: &mut Results| &mut r.second,
        )
    } else {
        make_group_call(
            b,
            move |ctx, value: &i32| {
                Box::pin(async move {
                    if request_wait {
                        ctx.cancelled().await;
                    }
                    Ok(*value)
                })
            },
            |r: &mut Results| &mut r.second,
        )
    };
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let root = SubStream::new(&root_cfg, env.clone());
    let group = CallGroupStream::make(
        &group_cfg,
        root.stream(),
        Function {
            outcomes: outcomes.clone(),
            stop,
        },
        vec![first, second],
    )
    .unwrap();
    root.set_source(&group).unwrap();
    env.build_runtime_streams().unwrap();
    env.finish_substream_calls().unwrap();
    root.consume(
        MessageContext::new(),
        5,
        Arc::new(SubStreamCollectorFunc(|_, result: Payload<i32>| {
            assert_eq!(*result, 5);
            std::future::ready(true)
        })),
    )
    .await
    .unwrap();
    outcomes.lock().unwrap().pop().unwrap()
}

#[tokio::test]
async fn sequential_reads_earlier_results() {
    let result = run(CallMode::Sequential, false, false).await;
    assert_eq!(result.first.value.as_deref(), Some(&5));
    assert_eq!(result.second.value.as_deref(), Some(&10));
}

#[tokio::test]
async fn parallel_deadline_and_early_stop_during_request() {
    for stop in [false, true] {
        let result = run(CallMode::Parallel, stop, true).await;
        assert_eq!(result.first.value.as_deref(), Some(&5));
        let Some(CallError::NotStarted { cause, .. }) = result.second.err else {
            panic!("call should have been skipped")
        };
        assert!(matches!(
            (stop, *cause),
            (true, CallError::Stopped { .. }) | (false, CallError::DeadlineExceeded)
        ));
    }
}

struct Running {
    kinds: Arc<Mutex<Vec<&'static str>>>,
    stop: bool,
}
impl CallGroupFunction<i32, Results, i32> for Running {
    const CAN_STOP: bool = true;
    fn done(&self, _: MessageContext, _: &i32, results: &Results) -> bool {
        self.stop && results.first.ok()
    }
    async fn results(
        &self,
        ctx: MessageContext,
        value: &i32,
        results: &Results,
        out: &impl Collect<i32>,
    ) {
        assert!(results.first.ok());
        self.kinds.lock().unwrap().push(match &results.second.err {
            None => "ok",
            Some(CallError::NotFinished) => "not finished",
            Some(CallError::NotStarted { .. }) => "not started",
            Some(CallError::Stopped { .. }) => "stopped",
            Some(CallError::DeadlineExceeded) => "deadline",
            Some(CallError::Cancelled) => "cancelled",
            Some(CallError::Failed(_)) => "failed",
        });
        out.out(ctx, *value).await;
    }
}

struct Silent;
impl MapFunction<i32, i32> for Silent {
    async fn map(
        &self,
        _: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        _: &i32,
        _: &impl Collect<i32>,
    ) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn run_silent(
    mode: CallMode,
    stop: bool,
    timeout_ms: u64,
    parent: MessageContext,
) -> &'static str {
    run_bodies(mode, stop, timeout_ms, parent, Echo, Silent).await
}

async fn run_bodies(
    mode: CallMode,
    stop: bool,
    timeout_ms: u64,
    parent: MessageContext,
    first: impl MapFunction<i32, i32> + 'static,
    second: impl MapFunction<i32, i32> + 'static,
) -> &'static str {
    let first_cfg = SubStreamConfig::from(stream(1, 2));
    let second_cfg = SubStreamConfig::from(stream(3, 4));
    let root_cfg = SubStreamConfig::from(stream(5, 6));
    let a_cfg = MapStreamConfig::from(stream(2, 1));
    let b_cfg = MapStreamConfig::from(stream(4, 3));
    let group_cfg = CallGroupStreamConfig {
        stream: stream(6, 5),
        call_mode: mode,
        timeout: Duration::from_millis(timeout_ms),
        stop_early: stop,
    };
    let env = RuntimeEnvironment::default();
    env.publish_runtime_config(Arc::new(
        RuntimeConfig::from_parts(
            CallSemantics::FunctionCall,
            [],
            [
                RuntimeStreamConfig::from(first_cfg.clone()),
                a_cfg.clone().into(),
                second_cfg.clone().into(),
                b_cfg.clone().into(),
                root_cfg.clone().into(),
                group_cfg.clone().into(),
            ],
            [],
            [],
            [],
            [],
        )
        .unwrap(),
    ))
    .unwrap();
    let a = SubStream::new(&first_cfg, env.clone());
    a.set_source(&a.stream().map(&a_cfg, first).unwrap())
        .unwrap();
    let b = SubStream::new(&second_cfg, env.clone());
    b.set_source(&b.stream().map(&b_cfg, second).unwrap())
        .unwrap();
    let call = |entry, config, result: fn(&mut Results) -> &mut CallResult<i32>| {
        make_group_call(
            Arc::new(Handle { entry, config }),
            |_, value: &i32| Box::pin(std::future::ready(Ok(*value))),
            result,
        )
    };
    let calls = vec![
        call(a, first_cfg, |r| &mut r.first),
        call(b, second_cfg, |r| &mut r.second),
    ];
    let kinds = Arc::new(Mutex::new(Vec::new()));
    let root = SubStream::new(&root_cfg, env.clone());
    let function = Running {
        kinds: kinds.clone(),
        stop,
    };
    let group = CallGroupStream::make(&group_cfg, root.stream(), function, calls).unwrap();
    root.set_source(&group).unwrap();
    env.build_runtime_streams().unwrap();
    env.finish_substream_calls().unwrap();
    let _ = root
        .consume(
            parent,
            5,
            Arc::new(SubStreamCollectorFunc(|_, _: Payload<i32>| {
                std::future::ready(true)
            })),
        )
        .await;
    kinds.lock().unwrap().pop().unwrap()
}

#[tokio::test]
async fn running_call_reports_why_the_group_ended() {
    for (mode, stop, expected) in [
        (CallMode::Parallel, false, "deadline"),
        (CallMode::Sequential, false, "deadline"),
        (CallMode::Parallel, true, "stopped"),
        (CallMode::Sequential, true, "not started"),
    ] {
        assert_eq!(
            run_silent(mode, stop, 50, MessageContext::new()).await,
            expected
        );
    }
    let parent = MessageContext::new();
    let (kind, ()) = tokio::join!(
        run_silent(CallMode::Parallel, false, 10_000, parent.clone()),
        async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            parent.cancel();
        }
    );
    assert_eq!(kind, "cancelled");
}

/// Keeps its thread busy until the other call is also running.
struct Busy(Arc<AtomicUsize>);
impl MapFunction<i32, i32> for Busy {
    async fn map(
        &self,
        ctx: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl Collect<i32>,
    ) {
        self.0.fetch_add(1, Ordering::SeqCst);
        let limit = Instant::now() + Duration::from_secs(5);
        while self.0.load(Ordering::SeqCst) < 2 {
            assert!(Instant::now() < limit, "the calls do not run in parallel");
            std::hint::spin_loop();
        }
        out.out(ctx, *value).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn parallel_calls_compute_at_the_same_time() {
    let running = Arc::new(AtomicUsize::new(0));
    let kind = run_bodies(
        CallMode::Parallel,
        false,
        10_000,
        MessageContext::new(),
        Busy(running.clone()),
        Busy(running),
    )
    .await;
    assert_eq!(kind, "ok");
}

/// Never ends by itself; tells when it is dropped.
struct Endless {
    started: Arc<Notify>,
    dropped: Arc<Notify>,
}
struct NotifyOnDrop(Arc<Notify>);
impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}
impl MapFunction<i32, i32> for Endless {
    async fn map(
        &self,
        _: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        _: &i32,
        _: &impl Collect<i32>,
    ) {
        let _dropped = NotifyOnDrop(self.dropped.clone());
        self.started.notify_one();
        std::future::pending::<()>().await;
    }
}

#[tokio::test]
async fn abandoned_group_leaves_no_running_calls() {
    for mode in [CallMode::Parallel, CallMode::Sequential] {
        let (started, dropped) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let body = Endless {
            started: started.clone(),
            dropped: dropped.clone(),
        };
        let caller = tokio::spawn(run_bodies(
            mode,
            false,
            600_000,
            MessageContext::new(),
            Echo,
            body,
        ));
        started.notified().await;
        caller.abort();
        tokio::time::timeout(Duration::from_secs(5), dropped.notified())
            .await
            .expect("the call is still running");
    }
}

struct Panics;
impl MapFunction<i32, i32> for Panics {
    async fn map(
        &self,
        _: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        _: &i32,
        _: &impl Collect<i32>,
    ) {
        panic!("broken body");
    }
}

#[tokio::test]
async fn panic_of_a_call_reaches_the_caller_and_ends_the_others() {
    let (started, dropped) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let body = Endless {
        started,
        dropped: dropped.clone(),
    };
    let error = tokio::spawn(run_bodies(
        CallMode::Parallel,
        false,
        600_000,
        MessageContext::new(),
        body,
        Panics,
    ))
    .await
    .unwrap_err();
    assert_eq!(
        error.into_panic().downcast_ref::<&str>(),
        Some(&"broken body")
    );
    tokio::time::timeout(Duration::from_secs(5), dropped.notified())
        .await
        .expect("the other call is still running");
}
