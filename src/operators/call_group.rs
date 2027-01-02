use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use futures::future::BoxFuture;
use tokio::{sync::Mutex as AsyncMutex, task::JoinSet};
use tracing::Instrument;

use crate::runtime::{
    call_group::{CallError, CallResult},
    collector::{Collect, Collector},
    common::{Consumer, MessageContext, Payload, SubStreamCollectorFunc, SubStreamHandle},
    config::{CallGroupStreamConfig, CallMode, RuntimeConfig, RuntimeStreamConfig},
    environment::{ConfigListener, RuntimeEnvironment, RuntimeError, RuntimeResult},
    stream::Stream,
    substream_calls::SubStreamEntry,
};

pub trait CallGroupFunction<T, S, R>: Send + Sync
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    const CAN_STOP: bool = false;
    fn results(
        &self,
        context: MessageContext,
        value: &T,
        results: &S,
        out: &impl Collect<R>,
    ) -> impl Future<Output = ()> + Send;
    /// Asked serially after a finished call. Must not block or retain results.
    fn done(&self, _context: MessageContext, _value: &T, _results: &S) -> bool {
        false
    }
}

impl<T, S, R, F> CallGroupFunction<T, S, R> for Arc<F>
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: CallGroupFunction<T, S, R>,
{
    const CAN_STOP: bool = F::CAN_STOP;
    fn results(
        &self,
        context: MessageContext,
        value: &T,
        results: &S,
        out: &impl Collect<R>,
    ) -> impl Future<Output = ()> + Send {
        self.as_ref().results(context, value, results, out)
    }
    fn done(&self, context: MessageContext, value: &T, results: &S) -> bool {
        self.as_ref().done(context, value, results)
    }
}

struct GroupContext {
    context: MessageContext,
    stopped: AtomicBool,
}

impl GroupContext {
    fn error(&self) -> Option<CallError> {
        if self.stopped.load(Ordering::Acquire) {
            Some(CallError::Stopped { cause: None })
        } else if self
            .context
            .remaining()
            .is_some_and(|remaining| remaining.is_zero())
        {
            Some(CallError::DeadlineExceeded)
        } else if self.context.is_cancelled() {
            Some(CallError::Cancelled)
        } else {
            None
        }
    }
    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.context.cancel();
    }
}

impl Drop for GroupContext {
    fn drop(&mut self) {
        self.context.cancel();
    }
}

type WriteResult<S> = Box<dyn FnOnce(&mut S) + Send>;

#[async_trait]
trait ErasedCall<T, S>: Send + Sync {
    fn entry(&self) -> &dyn SubStreamEntry;
    fn ordered(&self) -> bool;
    async fn run(
        &self,
        context: &GroupContext,
        value: &T,
        results: &AsyncMutex<S>,
    ) -> WriteResult<S>;
}

pub struct GroupCall<T, S>(Box<dyn ErasedCall<T, S>>);

enum Request<T, S, A> {
    Independent(
        Box<dyn for<'a> Fn(MessageContext, &'a T) -> BoxFuture<'a, RuntimeResult<A>> + Send + Sync>,
    ),
    Ordered(
        Box<
            dyn for<'a> Fn(MessageContext, &'a T, &'a S) -> BoxFuture<'a, RuntimeResult<A>>
                + Send
                + Sync,
        >,
    ),
}

struct BoundCall<T, S, A: Send + Sync + 'static, V: Send + Sync + 'static> {
    entry: Arc<dyn SubStreamHandle<A, V>>,
    request: Request<T, S, A>,
    result: fn(&mut S) -> &mut CallResult<V>,
}

#[async_trait]
impl<T, S, A, V> ErasedCall<T, S> for BoundCall<T, S, A, V>
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
    A: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    fn entry(&self) -> &dyn SubStreamEntry {
        self.entry.as_ref()
    }
    fn ordered(&self) -> bool {
        matches!(self.request, Request::Ordered(_))
    }

    async fn run(
        &self,
        context: &GroupContext,
        value: &T,
        results: &AsyncMutex<S>,
    ) -> WriteResult<S> {
        let mut outcome = CallResult::default();
        if let Some(cause) = context.error() {
            outcome.err = Some(CallError::NotStarted {
                cause: Box::new(cause),
                request_error: None,
            });
        } else {
            let argument = match &self.request {
                Request::Independent(request) => request(context.context.clone(), value).await,
                Request::Ordered(request) => {
                    let results = results.lock().await;
                    request(context.context.clone(), value, &results).await
                }
            };
            if let Some(cause) = context.error() {
                outcome.err = Some(CallError::NotStarted {
                    cause: Box::new(cause),
                    request_error: argument.err(),
                });
            } else {
                match argument {
                    Err(error) => outcome.err = Some(CallError::Failed(error)),
                    Ok(argument) => {
                        let result = Arc::new(OnceLock::new());
                        let captured = result.clone();
                        let collector = Arc::new(SubStreamCollectorFunc(
                            move |_: MessageContext, value: Payload<V>| {
                                let _ = captured.set(value.into_arc());
                                std::future::ready(true)
                            },
                        ));
                        let run = self
                            .entry
                            .consume(context.context.clone(), argument, collector)
                            .await;
                        outcome.value = result.get().cloned();
                        // A SubStream reports any end of its context as a cancellation.
                        outcome.err = run.err().map(|error| match (context.error(), &error) {
                            (Some(CallError::Stopped { .. }), _) => {
                                CallError::Stopped { cause: Some(error) }
                            }
                            (Some(reason), RuntimeError::ContextCancelled) => reason,
                            _ => CallError::Failed(error),
                        });
                    }
                }
            }
        }
        let slot = self.result;
        Box::new(move |results| *slot(results) = outcome)
    }
}

pub fn make_group_call<T, S, A, V>(
    entry: Arc<dyn SubStreamHandle<A, V>>,
    request: impl for<'a> Fn(MessageContext, &'a T) -> BoxFuture<'a, RuntimeResult<A>>
    + Send
    + Sync
    + 'static,
    result: fn(&mut S) -> &mut CallResult<V>,
) -> GroupCall<T, S>
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
    A: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    GroupCall(Box::new(BoundCall {
        entry,
        request: Request::Independent(Box::new(request)),
        result,
    }))
}

pub fn make_ordered_group_call<T, S, A, V>(
    entry: Arc<dyn SubStreamHandle<A, V>>,
    request: impl for<'a> Fn(MessageContext, &'a T, &'a S) -> BoxFuture<'a, RuntimeResult<A>>
    + Send
    + Sync
    + 'static,
    result: fn(&mut S) -> &mut CallResult<V>,
) -> GroupCall<T, S>
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
    A: Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    GroupCall(Box::new(BoundCall {
        entry,
        request: Request::Ordered(Box::new(request)),
        result,
    }))
}

#[derive(Clone, Copy)]
struct Settings {
    sequential: bool,
    stop_early: bool,
    timeout: Duration,
}

struct Reload {
    id: i32,
    ordered: bool,
    can_stop: bool,
    current: ArcSwap<Settings>,
}

impl Reload {
    fn parse(
        config: &CallGroupStreamConfig,
        ordered: bool,
        can_stop: bool,
    ) -> RuntimeResult<Settings> {
        let name = &config.stream.name;
        if config.timeout.is_zero() || config.timeout > Duration::from_millis(9_223_372_036_854) {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "CallGroup {name:?} requires a positive, representable timeout"
            )));
        }
        if ordered && config.call_mode == CallMode::Parallel {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "CallGroup {name:?} request methods read earlier results"
            )));
        }
        if config.stop_early && !can_stop {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "CallGroup {name:?} cannot stop early without a done method"
            )));
        }
        Ok(Settings {
            sequential: config.call_mode == CallMode::Sequential,
            stop_early: config.stop_early,
            timeout: config.timeout,
        })
    }
    fn parse_snapshot(&self, config: &RuntimeConfig) -> RuntimeResult<Settings> {
        let config = config
            .stream_by_id(self.id)
            .ok_or_else(|| RuntimeError::InvalidConfiguration("missing CallGroup".into()))?;
        let RuntimeStreamConfig::CallGroup(config) = config.as_ref() else {
            return Err(RuntimeError::InvalidConfiguration(
                "CallGroup changed its type".into(),
            ));
        };
        Self::parse(config, self.ordered, self.can_stop)
    }
}

impl ConfigListener for Reload {
    fn verify_config(&self, config: &RuntimeConfig) -> RuntimeResult<()> {
        self.parse_snapshot(config).map(|_| ())
    }
    fn apply_config(&self, config: &RuntimeConfig) {
        self.current.store(Arc::new(
            self.parse_snapshot(config)
                .expect("VerifyConfig accepted this snapshot"),
        ));
    }
}

pub fn create<R: Send + Sync + 'static>(
    config: &CallGroupStreamConfig,
    environment: RuntimeEnvironment,
) -> Stream<R> {
    Stream::new(&config.stream, environment)
}

pub struct CallGroupStream<T, S, R: Send + Sync + 'static, F, C = Collector<R>> {
    output: Stream<R>,
    collector: C,
    function: Arc<F>,
    calls: Arc<[GroupCall<T, S>]>,
    settings: Arc<Reload>,
}

/// One message in the group. Parallel calls share it between their tasks.
struct Invocation<T, S, F> {
    group: GroupContext,
    value: Arc<T>,
    results: AsyncMutex<S>,
    function: Arc<F>,
    calls: Arc<[GroupCall<T, S>]>,
    stop_early: bool,
}

impl<T, S, F> Invocation<T, S, F>
where
    T: Send + Sync + 'static,
    S: Send + Sync + 'static,
{
    async fn run<R>(&self, index: usize)
    where
        R: Send + Sync + 'static,
        F: CallGroupFunction<T, S, R>,
    {
        let write = self.calls[index]
            .0
            .run(&self.group, &self.value, &self.results)
            .await;
        let mut results = self.results.lock().await;
        write(&mut results);
        if self.stop_early
            && self.group.error().is_none()
            && self
                .function
                .done(self.group.context.clone(), &self.value, &results)
        {
            self.group.stop();
        }
    }
}

impl<T, S, R, F> CallGroupStream<T, S, R, F>
where
    T: Send + Sync + 'static,
    S: Default + Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: CallGroupFunction<T, S, R> + 'static,
{
    pub fn make(
        config: &CallGroupStreamConfig,
        source: &Stream<T>,
        function: F,
        calls: Vec<GroupCall<T, S>>,
    ) -> RuntimeResult<Stream<R>> {
        let output = create(config, source.environment().clone());
        let operator = Arc::new(Self::from_collector(
            config,
            output.collector(),
            function,
            calls,
        )?);
        source.try_set_consumer(operator, output.id())?;
        Ok(output)
    }

    pub fn from_collector<C: Collect<R>>(
        config: &CallGroupStreamConfig,
        collector: Collector<R, C>,
        function: F,
        calls: Vec<GroupCall<T, S>>,
    ) -> RuntimeResult<CallGroupStream<T, S, R, F, Collector<R, C>>> {
        if calls.is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "CallGroup has no calls".into(),
            ));
        }
        let ordered = calls.iter().any(|call| call.0.ordered());
        let initial = Reload::parse(config, ordered, F::CAN_STOP)?;
        let output = collector.stream().clone();
        let environment = output.environment().config_listener_environment(
            "stream",
            config.stream.id,
            &config.stream.name,
        );
        let settings = Arc::new(Reload {
            id: config.stream.id,
            ordered,
            can_stop: F::CAN_STOP,
            current: ArcSwap::from_pointee(initial),
        });
        for call in &calls {
            environment.register_substream_call(call.0.entry());
        }
        environment.register_config_listener(settings.clone());
        Ok(CallGroupStream {
            output,
            collector,
            function: Arc::new(function),
            calls: calls.into(),
            settings,
        })
    }
}

impl<T, S, R, F, C> CallGroupStream<T, S, R, F, C>
where
    T: Send + Sync + 'static,
    S: Default + Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: CallGroupFunction<T, S, R> + 'static,
    C: Collect<R>,
{
    async fn call_all(&self, context: MessageContext, value: Arc<T>) {
        let settings = **self.settings.current.load();
        let invocation = Arc::new(Invocation {
            group: GroupContext {
                context: context.child().with_timeout_limit(settings.timeout),
                stopped: AtomicBool::new(false),
            },
            value: value.clone(),
            results: AsyncMutex::new(S::default()),
            function: self.function.clone(),
            calls: self.calls.clone(),
            stop_early: settings.stop_early,
        });
        if settings.sequential {
            for index in 0..self.calls.len() {
                invocation.run(index).await;
            }
        } else {
            // A task for each call, like a ParallelCall link: a call that computes
            // does not hold up the others. Dropping the set ends the running ones.
            let mut tasks = JoinSet::new();
            for index in 0..self.calls.len() {
                let invocation = invocation.clone();
                tasks.spawn(async move { invocation.run(index).await }.in_current_span());
            }
            while let Some(ended) = tasks.join_next().await {
                // Otherwise the runtime is stopping: the call stays NotFinished.
                if let Err(Ok(panic)) = ended.map_err(|error| error.try_into_panic()) {
                    std::panic::resume_unwind(panic);
                }
            }
        }
        let results = std::mem::take(&mut *invocation.results.lock().await);
        drop(invocation);
        self.function
            .results(context, &value, &results, &self.collector)
            .await;
    }
}

impl<T, S, R, F, C> Consumer<T> for CallGroupStream<T, S, R, F, C>
where
    T: Send + Sync + 'static,
    S: Default + Send + Sync + 'static,
    R: Send + Sync + 'static,
    F: CallGroupFunction<T, S, R> + 'static,
    C: Collect<R>,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        let (context, span) = self.output.start_span(context, "stream.callgroup");
        crate::runtime::common::instrument_if_present!(
            self.call_all(context, payload.into_arc()),
            span
        );
    }
}
