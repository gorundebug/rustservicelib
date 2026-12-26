use std::{
    collections::HashMap,
    error::Error,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, RwLock},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    operators::InputStream,
    runtime::{
        common::{
            Consumer, MessageContext, Payload, RuntimeEndpointConsumer, RuntimeStream,
            new_stream_id,
        },
        config::CustomEndpointConfig,
        datasource::{DataSource, PendingRequests, StreamContext, custom_endpoint_metric_labels},
        environment::{
            Lifecycle, RuntimeResult,
            metrics::{Float64Histogram, Int64Counter, Int64Gauge, Labels},
        },
        store::RotatingMap,
    },
};

const PENDING_ROTATION_INTERVAL: Duration = Duration::from_secs(30);

// Connector ids and stream ids are separate DSL namespaces. A custom source
// is one lifecycle object per input stream, so keep its lifecycle key in a
// disjoint (negative) namespace instead of colliding with connector-owned
// sources registered in the same ServiceApp map.
fn custom_data_source_id(stream_id: i32) -> i32 {
    stream_id | i32::MIN
}

pub type HandlerError = Box<dyn Error + Send + Sync>;
pub type HandlerResult = Result<(), HandlerError>;

#[async_trait]
pub trait DataProducer<T>: Send + Sync
where
    T: Send + Sync + 'static,
{
    async fn start(
        &self,
        context: MessageContext,
        consumer: Arc<impl Consumer<T> + 'static>,
    ) -> HandlerResult;

    async fn stop(&self, context: MessageContext);
}

pub type ResultCallback<HandlerState, T, R, E> = Arc<
    dyn Fn(
            MessageContext,
            StreamContext<T, R, E>,
            Arc<HandlerState>,
            Payload<R>,
        ) -> Pin<Box<dyn Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

pub struct ResultContext<HandlerState, T, R, E>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    callbacks: Mutex<Option<HashMap<String, ResultCallback<HandlerState, T, R, E>>>>,
    done: CancellationToken,
    span: Option<tracing::Span>,
}

impl<HandlerState, T, R, E> ResultContext<HandlerState, T, R, E>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn new(span: Option<tracing::Span>) -> Self {
        Self {
            callbacks: Mutex::new(Some(HashMap::new())),
            done: CancellationToken::new(),
            span,
        }
    }

    pub fn set_result_callback(
        &self,
        message_id: impl Into<String>,
        callback: ResultCallback<HandlerState, T, R, E>,
    ) {
        let mut callbacks = self
            .callbacks
            .lock()
            .expect("result callbacks lock poisoned");
        let Some(active) = callbacks.as_mut() else {
            drop(callbacks);
            return;
        };
        let replaced = active.insert(message_id.into(), callback);
        drop(callbacks);
        drop(replaced);
    }

    fn close(&self) {
        let callbacks = self
            .callbacks
            .lock()
            .expect("result callbacks lock poisoned")
            .take();
        // Break self-captures after result handlers retire, outside the mutex.
        drop(callbacks);
    }

    pub fn done(&self) {
        crate::runtime::common::event_if_present!(
            self.span.as_ref(),
            || tracing::event!(name: "done_called", tracing::Level::INFO, {})
        );
        self.done.cancel();
    }
}

#[async_trait]
pub trait EndpointHandler<HandlerState, T, R, E>: Send + Sync
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn concurrency(&self, stream: &StreamContext<T, R, E>) -> usize;

    async fn begin_request(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
    ) -> Result<(MessageContext, HandlerState), HandlerError>;

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        handler_state: Arc<HandlerState>,
        value: Payload<T>,
        result_context: Arc<ResultContext<HandlerState, T, R, E>>,
    ) -> HandlerResult;

    fn get_message_id(
        &self,
        context: &MessageContext,
        stream: &StreamContext<T, R, E>,
        handler_state: &HandlerState,
        value: &R,
    ) -> String;

    async fn end_request(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        result: &HandlerResult,
        handler_state: Arc<HandlerState>,
    );
}

struct PendingRequest<HandlerState, T, R, E>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    handler_state: Arc<HandlerState>,
    result_context: Arc<ResultContext<HandlerState, T, R, E>>,
    lifetime: RwLock<()>,
    span: Option<tracing::Span>,
}

struct Concurrency {
    active: AtomicUsize,
    stopped: AtomicBool,
    changed: Notify,
}

struct ActiveRequestGuard<'a> {
    concurrency: &'a Concurrency,
}

struct EndpointMetrics {
    messages_total: Int64Counter,
    request_errors: Int64Counter,
    begin_request_failed: Int64Counter,
    missing_stream_id: Int64Counter,
    late_result: Int64Counter,
    unknown_message_id: Int64Counter,
    duplicate_message_id: Int64Counter,
    active_requests: Int64Gauge,
    pending_requests: PendingRequests,
    request_duration: Float64Histogram,
}

impl Drop for ActiveRequestGuard<'_> {
    fn drop(&mut self) {
        self.concurrency.active.fetch_sub(1, Ordering::AcqRel);
        self.concurrency.changed.notify_waiters();
    }
}

pub struct CustomEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    input_stream: InputStream<T, R, E>,
    stream_context: StreamContext<T, R, E>,
    handler: H,
    pending: RotatingMap<String, Arc<PendingRequest<HandlerState, T, R, E>>>,
    concurrency: Concurrency,
    metrics: EndpointMetrics,
}

impl<HandlerState, T, R, E, H> CustomEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    async fn acquire_concurrency(&self) -> bool {
        loop {
            if self.concurrency.stopped.load(Ordering::Acquire) {
                return false;
            }
            let limit = self.handler.concurrency(&self.stream_context);
            let active = self.concurrency.active.load(Ordering::Acquire);
            if limit == 0 || active < limit {
                if self
                    .concurrency
                    .active
                    .compare_exchange(active, active + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return true;
                }
                continue;
            }
            self.concurrency.changed.notified().await;
        }
    }

    async fn endpoint_request(&self, context: MessageContext, value: Payload<T>) {
        if !self.acquire_concurrency().await {
            return;
        }
        let _active_request = ActiveRequestGuard {
            concurrency: &self.concurrency,
        };
        let context = crate::runtime::datasource::apply_endpoint_tracing(
            context,
            self.input_stream.stream().environment(),
            self.input_stream.endpoint_id(),
        );
        let span = if self.input_stream.stream().environment().tracing_enabled()
            && context.sampling_enabled()
        {
            let (stream_name, pipeline_name, component_name) =
                self.input_stream.stream().tracing_labels();
            let span = tracing::info_span!(
                "local.input",
                stream = stream_name,
                pipeline = pipeline_name,
                component = component_name,
                endpoint = stream_name,
                error = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
                otel.status_message = tracing::field::Empty,
            );
            if !span.is_disabled() {
                let _ = span.set_parent(context.open_telemetry_context().clone());
                Some(span)
            } else {
                None
            }
        } else {
            None
        };
        let context = if let Some(span) = span.as_ref() {
            context.with_span_context(span)
        } else {
            context
        };

        let begin = crate::runtime::common::instrument_if_present!(
            self.handler
                .begin_request(context, self.stream_context.clone()),
            span.clone(),
        );
        let (handler_context, handler_state) = match begin {
            Ok(value) => value,
            Err(error) => {
                if self.metrics.request_duration.is_enabled() {
                    self.metrics.begin_request_failed.inc();
                }
                crate::runtime::telemetry::record_error_if_present!(span.as_ref(), &error);
                crate::runtime::common::event_if_present!(span.as_ref(), || {
                    tracing::event!(
                        name: "begin_request.error",
                        tracing::Level::ERROR,
                        error = %error,
                        "begin_request failed"
                    );
                });
                return;
            }
        };
        crate::runtime::common::event_if_present!(
            span.as_ref(),
            || tracing::event!(name: "begin_request", tracing::Level::INFO, {})
        );
        let handler_context = if handler_context.stream_id().is_some() {
            handler_context
        } else {
            handler_context.with_stream_id(new_stream_id())
        };
        let stream_id = handler_context
            .stream_id()
            .expect("stream ID was just assigned")
            .to_owned();
        let handler_state = Arc::new(handler_state);
        let result_context = Arc::new(ResultContext::new(span.clone()));
        let has_result = self.input_stream.result_stream().is_some();
        let started_at = if self.metrics.request_duration.is_enabled() {
            self.metrics.active_requests.inc();
            Some(Instant::now())
        } else {
            None
        };
        if has_result {
            if let Err(error) = self.pending.set(
                stream_id.clone(),
                Arc::new(PendingRequest {
                    handler_state: Arc::clone(&handler_state),
                    result_context: Arc::clone(&result_context),
                    lifetime: RwLock::new(()),
                    span: span.clone(),
                }),
            ) {
                let result: HandlerResult = Err(Box::new(error));
                crate::runtime::telemetry::record_error_if_present!(
                    span.as_ref(),
                    result.as_ref().expect_err("duplicate pending request"),
                );
                crate::runtime::common::instrument_if_present!(
                    self.handler.end_request(
                        handler_context,
                        self.stream_context.clone(),
                        &result,
                        handler_state,
                    ),
                    span,
                );
                if let Some(started_at) = started_at {
                    self.metrics.active_requests.dec();
                    self.metrics
                        .request_duration
                        .observe(started_at.elapsed().as_secs_f64());
                    self.metrics.request_errors.inc();
                }
                return;
            }
            self.metrics.pending_requests.add(&stream_id);
        }

        let mut result = crate::runtime::common::instrument_if_present!(
            self.handler.consume_message(
                handler_context.clone(),
                self.stream_context.clone(),
                Arc::clone(&handler_state),
                value,
                Arc::clone(&result_context),
            ),
            span.clone(),
        );
        if let Err(error) = &result {
            crate::runtime::telemetry::record_error_if_present!(span.as_ref(), error);
        }
        crate::runtime::common::event_if_present!(span.as_ref(), || match &result {
            Ok(()) => tracing::event!(name: "consume_message", tracing::Level::INFO, {}),
            Err(error) => tracing::event!(
                name: "consume_message.error",
                tracing::Level::ERROR,
                error = %error,
                "custom source handler failed"
            ),
        });

        let mut result_wait_cancelled = false;
        if result.is_ok() && has_result {
            tokio::select! {
                _ = result_context.done.cancelled() => {
                    crate::runtime::common::event_if_present!(span.as_ref(), || tracing::event!(name: "done_received", tracing::Level::INFO, {}));
                }
                _ = handler_context.cancelled() => {
                    result_wait_cancelled = true;
                    result = Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "request context cancelled before ResultContext::done",
                    )));
                }
            }
        }
        let removed_pending = if has_result {
            let pending = self.pending.pop(&stream_id);
            self.metrics.pending_requests.remove(&stream_id);
            pending
        } else {
            None
        };
        let _lifetime = match &removed_pending {
            Some(pending) => Some(pending.lifetime.write().await),
            None => None,
        };
        if result_wait_cancelled && result_context.done.is_cancelled() {
            result = Ok(());
            crate::runtime::common::event_if_present!(
                span.as_ref(),
                || tracing::event!(name: "done_received", tracing::Level::INFO, {})
            );
        } else if result_wait_cancelled {
            crate::runtime::telemetry::record_error_if_present!(
                span.as_ref(),
                "custom source context cancelled"
            );
            crate::runtime::common::event_if_present!(span.as_ref(), || {
                tracing::event!(
                    name: "context_cancelled",
                    tracing::Level::WARN,
                    error = "custom source context cancelled"
                );
            });
        }
        result_context.close();
        crate::runtime::common::instrument_if_present!(
            self.handler.end_request(
                handler_context,
                self.stream_context.clone(),
                &result,
                handler_state,
            ),
            span.clone(),
        );
        if let Some(started_at) = started_at {
            self.metrics.active_requests.dec();
            self.metrics
                .request_duration
                .observe(started_at.elapsed().as_secs_f64());
            if result.is_ok() {
                self.metrics.messages_total.inc();
            } else {
                self.metrics.request_errors.inc();
            }
        }
    }

    async fn consume_result(&self, context: MessageContext, value: Payload<R>) {
        let Some(stream_id) = context.stream_id().map(str::to_owned) else {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.missing_stream_id.inc();
            }
            tracing::error!("consumeResult called without streamID");
            return;
        };
        let Some(pending) = self.pending.get(&stream_id) else {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.late_result.inc();
            }
            tracing::warn!(
                session_id = stream_id,
                "consumeResult: session not found in pending"
            );
            return;
        };
        let _lifetime = pending.lifetime.read().await;
        if !self
            .pending
            .get(&stream_id)
            .is_some_and(|current| Arc::ptr_eq(&current, &pending))
        {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.late_result.inc();
            }
            crate::runtime::common::event_if_present!(
                pending.span.as_ref(),
                || tracing::event!(name: "late_result", tracing::Level::WARN, {})
            );
            return;
        }
        let message_id = crate::runtime::common::scope_if_present!(pending.span.as_ref(), || {
            self.handler.get_message_id(
                &context,
                &self.stream_context,
                &pending.handler_state,
                &value,
            )
        });
        let callback = pending
            .result_context
            .callbacks
            .lock()
            .expect("result callbacks lock poisoned")
            .as_ref()
            .and_then(|callbacks| callbacks.get(&message_id))
            .cloned();
        let Some(callback) = callback else {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.unknown_message_id.inc();
            }
            crate::runtime::common::event_if_present!(pending.span.as_ref(), || {
                tracing::event!(
                    name: "unknown_message_id",
                    tracing::Level::WARN,
                    message_id,
                    session_id = stream_id
                )
            });
            return;
        };
        if crate::runtime::common::instrument_if_present!(
            callback(
                context,
                self.stream_context.clone(),
                Arc::clone(&pending.handler_state),
                value,
            ),
            pending.span.clone(),
        ) {
            let removed = pending
                .result_context
                .callbacks
                .lock()
                .expect("result callbacks lock poisoned")
                .as_mut()
                .and_then(|callbacks| callbacks.remove(&message_id));
            if removed.is_none() {
                if self.metrics.request_duration.is_enabled() {
                    self.metrics.duplicate_message_id.inc();
                }
                crate::runtime::common::event_if_present!(pending.span.as_ref(), || {
                    tracing::event!(
                        name: "duplicate_message_id",
                        tracing::Level::WARN,
                        message_id,
                        session_id = stream_id
                    )
                });
            }
        }
        crate::runtime::common::event_if_present!(
            pending.span.as_ref(),
            || tracing::event!(name: "result_consumed", tracing::Level::INFO, message_id),
        );
    }

    pub fn stop(&self) {
        self.concurrency.stopped.store(true, Ordering::Release);
        self.concurrency.changed.notify_waiters();
    }
}

impl<HandlerState, T, R, E, H> Consumer<T> for CustomEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    async fn consume(&self, context: MessageContext, value: Payload<T>) {
        self.endpoint_request(context, value).await;
    }
}

struct ResultConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    endpoint_consumer: Arc<CustomEndpointConsumer<HandlerState, T, R, E, H>>,
}

impl<HandlerState, T, R, E, H> Consumer<R> for ResultConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    async fn consume(&self, context: MessageContext, value: Payload<R>) {
        self.endpoint_consumer.consume_result(context, value).await;
    }
}

pub struct CustomDataSource<HandlerState, T, R, E, H, P>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
    P: DataProducer<T> + 'static,
{
    id: i32,
    name: String,
    endpoint_consumer: Arc<CustomEndpointConsumer<HandlerState, T, R, E, H>>,
    producer: Arc<P>,
    enabled: bool,
    cancellation: CancellationToken,
    producer_task: AsyncMutex<Option<JoinHandle<()>>>,
}

pub fn make_custom_endpoint_consumer<HandlerState, T, R, E, H, P>(
    input_stream: InputStream<T, R, E>,
    endpoint: &CustomEndpointConfig,
    producer: P,
    handler: H,
) -> RuntimeResult<Arc<CustomDataSource<HandlerState, T, R, E, H, P>>>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
    P: DataProducer<T> + 'static,
{
    let id = custom_data_source_id(input_stream.stream().id());
    let name = input_stream.stream().name();
    let scope = input_stream.stream().environment().metrics().scope(
        "datasource_endpoint",
        custom_endpoint_metric_labels(input_stream.stream().environment(), endpoint)?,
    );
    let pending = RotatingMap::new(PENDING_ROTATION_INTERVAL);
    let endpoint_consumer = Arc::new(CustomEndpointConsumer {
        stream_context: StreamContext::new(input_stream.clone()),
        input_stream: input_stream.clone(),
        handler,
        pending: pending.clone(),
        concurrency: Concurrency {
            active: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
            changed: Notify::new(),
        },
        metrics: EndpointMetrics {
            messages_total: scope.counter(
                "messages_total",
                "Total number of successfully processed messages in data source endpoint",
                Labels::new(),
            )?,
            request_errors: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "request_error".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            begin_request_failed: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "begin_request_failed".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            missing_stream_id: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "missing_stream_id".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            late_result: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "late_result".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            unknown_message_id: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "unknown_message_id".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            duplicate_message_id: scope.counter(
                "events_total",
                "Total number of events in data source endpoint",
                [("event".to_owned(), "duplicate_message_id".to_owned())]
                    .into_iter()
                    .collect(),
            )?,
            active_requests: scope.gauge(
                "active_requests",
                "Number of active requests in data source endpoint",
                Labels::new(),
            )?,
            pending_requests: PendingRequests::new(&scope)?,
            request_duration: scope.histogram(
                "request_duration_seconds",
                "Request duration in seconds for data source endpoint",
                Labels::new(),
                None,
            )?,
        },
    });
    if endpoint.enabled && endpoint_consumer.input_stream.result_stream().is_some() {
        endpoint_consumer
            .input_stream
            .stream()
            .environment()
            .register_storage(Arc::new(pending));
    }
    endpoint_consumer
        .input_stream
        .stream()
        .environment()
        .register_endpoint_consumer(endpoint_consumer.clone())?;
    input_stream.set_result_consumer(Arc::new(ResultConsumer {
        endpoint_consumer: Arc::clone(&endpoint_consumer),
    }));
    Ok(Arc::new(CustomDataSource {
        id,
        name,
        endpoint_consumer,
        producer: Arc::new(producer),
        enabled: endpoint.enabled,
        cancellation: CancellationToken::new(),
        producer_task: AsyncMutex::new(None),
    }))
}

impl<HandlerState, T, R, E, H, P> DataSource for CustomDataSource<HandlerState, T, R, E, H, P>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
    P: DataProducer<T> + 'static,
{
    fn id(&self) -> i32 {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl<HandlerState, T, R, E, H> RuntimeEndpointConsumer
    for CustomEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    fn id(&self) -> i32 {
        self.input_stream.endpoint_id()
    }

    fn function_implementation(&self) -> &'static str {
        std::any::type_name::<H>()
    }
}

#[async_trait]
impl<HandlerState, T, R, E, H, P> Lifecycle for CustomDataSource<HandlerState, T, R, E, H, P>
where
    HandlerState: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
    P: DataProducer<T> + 'static,
{
    async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
        if !self.enabled {
            return Ok(());
        }
        let producer = Arc::clone(&self.producer);
        let consumer = self.endpoint_consumer.clone();
        let cancellation = self.cancellation.clone();
        let context = context.child();
        *self.producer_task.lock().await = Some(tokio::spawn(async move {
            let running = producer.start(context.clone(), consumer);
            tokio::pin!(running);
            tokio::select! {
                _ = &mut running => {}
                _ = cancellation.cancelled() => {
                    // Dropping producer.start can also drop an admitted handler
                    // and its downstream Sink before EndRequest. Cancel the
                    // invocation context and let the existing call unwind.
                    context.cancel();
                    let _ = running.await;
                }
            }
        }));
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        if !self.enabled {
            return Ok(());
        }
        self.endpoint_consumer.stop();
        self.cancellation.cancel();
        self.producer.stop(context.clone()).await;
        let mut task = tokio::select! {
            guard = self.producer_task.lock() => guard,
            _ = context.cancelled() => return Err(crate::runtime::environment::RuntimeError::ContextCancelled),
        };
        if let Some(running) = task.as_mut() {
            tokio::select! {
                _ = running => { task.take(); }
                _ = context.cancelled() => return Err(crate::runtime::environment::RuntimeError::ContextCancelled),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod callback_retirement_tests {
    use super::*;

    #[test]
    fn retirement_releases_self_captures_and_rejects_late_callbacks() {
        let context = Arc::new(ResultContext::<(), (), (), ()>::new(None));
        let weak = Arc::downgrade(&context);
        for id in ["self", "late"] {
            let captured = Arc::clone(&context);
            context.set_result_callback(
                id,
                Arc::new(move |_, _, _, _| {
                    let captured = Arc::clone(&captured);
                    Box::pin(async move {
                        drop(captured);
                        true
                    })
                }),
            );
            if id == "self" {
                context.close();
            }
            assert_eq!(Arc::strong_count(&context), 1);
        }
        drop(context);
        assert!(weak.upgrade().is_none());
    }
}
