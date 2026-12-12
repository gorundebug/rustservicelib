use std::{
    collections::HashMap,
    error::Error,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderMap, Method, StatusCode},
    response::Response,
    routing::any,
};
use tokio::sync::{Mutex as AsyncMutex, RwLock};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    operators::InputStream,
    runtime::{
        common::{
            Consumer, MessageContext, Payload, RuntimeEndpointConsumer, RuntimeStream,
            new_stream_id,
        },
        config::{HttpDataConnectorConfig, HttpEndpointConfig, RuntimeDataConnectorConfig},
        datasource::{DataSource, PendingRequests, StreamContext},
        environment::{
            Lifecycle, RuntimeEnvironment, RuntimeError, RuntimeResult, metrics::Labels,
        },
        store::RotatingMap,
    },
};

pub const IMPLEMENTATION: &str = "rust/axum";
const PENDING_ROTATION_INTERVAL: Duration = Duration::from_secs(30);

pub type HandlerError = Box<dyn Error + Send + Sync>;
pub type HandlerResult = Result<(), HandlerError>;

fn labels(values: &[(&str, &str)]) -> Labels {
    values
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

pub struct AxumDataSource {
    environment: RuntimeEnvironment,
    id: i32,
    name: String,
    router: Mutex<Router>,
    started: Mutex<bool>,
    shutdown: Mutex<CancellationToken>,
    server_task: AsyncMutex<Option<JoinHandle<Result<(), String>>>>,
    request_tasks: TaskTracker,
}

impl AxumDataSource {
    pub fn new(environment: RuntimeEnvironment, config: &HttpDataConnectorConfig) -> Arc<Self> {
        Arc::new(Self {
            environment,
            id: config.id,
            name: config.name.clone(),
            router: Mutex::new(Router::new()),
            started: Mutex::new(false),
            shutdown: Mutex::new(CancellationToken::new()),
            server_task: AsyncMutex::new(None),
            request_tasks: TaskTracker::new(),
        })
    }

    pub fn router(&self) -> Router {
        self.router
            .lock()
            .expect("HTTP datasource router lock poisoned")
            .clone()
    }

    pub fn add_endpoint<HandlerState, ReqT, ResR, T, R, E, H>(
        self: &Arc<Self>,
        input_stream: InputStream<T, R, E>,
        endpoint_config: HttpEndpointConfig,
        handler: H,
    ) -> RuntimeResult<Arc<EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>>>
    where
        HandlerState: Send + 'static,
        ReqT: Send + Sync + 'static,
        ResR: Send + Sync + 'static,
        T: Send + Sync + 'static,
        R: Send + Sync + 'static,
        E: Send + Sync + 'static,
        H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
    {
        if endpoint_config.id_data_connector != self.id {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "HTTP endpoint {:?} references connector {}, expected {}",
                endpoint_config.name, endpoint_config.id_data_connector, self.id
            )));
        }
        if *self
            .started
            .lock()
            .expect("HTTP datasource lifecycle lock poisoned")
        {
            return Err(RuntimeError::ResourceAlreadyStarted(self.name.clone()));
        }
        let endpoint = make_endpoint_consumer_with_tasks(
            input_stream,
            endpoint_config.clone(),
            &self.name,
            handler,
            self.request_tasks.clone(),
        )?;
        let mut router = self
            .router
            .lock()
            .expect("HTTP datasource router lock poisoned");
        *router = std::mem::take(&mut *router).merge(endpoint.router(&endpoint_config));
        Ok(endpoint)
    }

    fn connector_config(&self) -> RuntimeResult<HttpDataConnectorConfig> {
        let runtime = self.environment.runtime_config();
        let connector = runtime.data_connector_by_id(self.id).ok_or_else(|| {
            RuntimeError::InvalidConfiguration(format!(
                "HTTP data connector {} is not configured",
                self.id
            ))
        })?;
        match connector.as_ref() {
            RuntimeDataConnectorConfig::Http(config) => Ok(config.clone()),
            _ => Err(RuntimeError::InvalidConfiguration(format!(
                "data connector {:?} is not HTTP",
                self.name
            ))),
        }
    }

    fn listen_address(config: &HttpDataConnectorConfig) -> String {
        if config.address.is_empty() {
            format!("{}:{}", config.host, config.port)
        } else {
            config.address.clone()
        }
    }
}

impl DataSource for AxumDataSource {
    fn id(&self) -> i32 {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait]
impl Lifecycle for AxumDataSource {
    async fn start(&self, _context: MessageContext) -> RuntimeResult<()> {
        {
            let mut started = self
                .started
                .lock()
                .expect("HTTP datasource lifecycle lock poisoned");
            if *started {
                return Err(RuntimeError::ResourceAlreadyStarted(self.name.clone()));
            }
            *started = true;
        }
        let config = self.connector_config()?;
        self.request_tasks.reopen();
        if !config.use_dedicated_listener {
            return Ok(());
        }

        let listener = match TcpListener::bind(Self::listen_address(&config)).await {
            Ok(listener) => listener,
            Err(error) => {
                *self
                    .started
                    .lock()
                    .expect("HTTP datasource lifecycle lock poisoned") = false;
                return Err(RuntimeError::Transport(error.to_string()));
            }
        };
        let shutdown = CancellationToken::new();
        *self
            .shutdown
            .lock()
            .expect("HTTP datasource shutdown lock poisoned") = shutdown.clone();
        let router = self.router();
        *self.server_task.lock().await = Some(tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .map_err(|error| error.to_string())
        }));
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        self.request_tasks.close();
        self.shutdown
            .lock()
            .expect("HTTP datasource shutdown lock poisoned")
            .cancel();
        let drain = async {
            let mut slot = self.server_task.lock().await;
            if let Some(task) = slot.as_mut() {
                let joined = task.await;
                slot.take();
                joined
                    .map_err(|error| RuntimeError::Transport(error.to_string()))?
                    .map_err(RuntimeError::Transport)?;
            }
            drop(slot);
            // A disconnected client no longer owns its transport future, but
            // its accepted handler still has to finish before graph teardown.
            self.request_tasks.wait().await;
            RuntimeResult::Ok(())
        };
        tokio::select! {
            result = drain => result?,
            _ = context.cancelled() => return Err(RuntimeError::ContextCancelled),
        }
        *self
            .started
            .lock()
            .expect("HTTP datasource lifecycle lock poisoned") = false;
        Ok(())
    }
}

#[derive(Clone)]
pub struct HandlerData {
    pub method: Method,
    pub uri: axum::http::Uri,
    pub headers: Arc<HeaderMap>,
    pub body: Arc<Vec<u8>>,
    response: Arc<Mutex<ResponseData>>,
}

struct ResponseData {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl HandlerData {
    pub fn set_status(&self, status: StatusCode) {
        self.response
            .lock()
            .expect("HTTP response lock poisoned")
            .status = status;
    }

    pub fn set_header(&self, name: axum::http::header::HeaderName, value: axum::http::HeaderValue) {
        self.response
            .lock()
            .expect("HTTP response lock poisoned")
            .headers
            .insert(name, value);
    }

    pub fn set_response_body(&self, body: impl Into<Vec<u8>>) {
        self.response
            .lock()
            .expect("HTTP response lock poisoned")
            .body = body.into();
    }

    fn into_response(self) -> Response<Body> {
        let mut response = self.response.lock().expect("HTTP response lock poisoned");
        let mut result = Response::new(Body::from(std::mem::take(&mut response.body)));
        *result.status_mut() = response.status;
        *result.headers_mut() = response.headers.clone();
        result
    }
}

type ResultCallbackFn<HandlerState, T, R, E> = dyn Fn(
        MessageContext,
        StreamContext<T, R, E>,
        Arc<AsyncMutex<HandlerState>>,
        Payload<R>,
        HandlerData,
    ) -> Pin<Box<dyn Future<Output = bool> + Send>>
    + Send
    + Sync;

pub struct ResultCallback<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    callback: Arc<ResultCallbackFn<HandlerState, T, R, E>>,
    _types: std::marker::PhantomData<fn(ReqT, ResR)>,
}

impl<HandlerState, ReqT, ResR, T, R, E> ResultCallback<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn new<F>(callback: F) -> Self
    where
        F: Fn(
                MessageContext,
                StreamContext<T, R, E>,
                Arc<AsyncMutex<HandlerState>>,
                Payload<R>,
                HandlerData,
            ) -> Pin<Box<dyn Future<Output = bool> + Send>>
            + Send
            + Sync
            + 'static,
    {
        Self {
            callback: Arc::new(callback),
            _types: std::marker::PhantomData,
        }
    }

    async fn call(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        state: Arc<AsyncMutex<HandlerState>>,
        value: Payload<R>,
        data: HandlerData,
    ) -> bool {
        (self.callback)(context, stream, state, value, data).await
    }
}

impl<HandlerState, ReqT, ResR, T, R, E> Clone for ResultCallback<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            callback: Arc::clone(&self.callback),
            _types: std::marker::PhantomData,
        }
    }
}

pub struct ResultContext<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    // None marks a finished request; late registration must not recreate cycles.
    callbacks: Mutex<Option<HashMap<String, ResultCallback<HandlerState, ReqT, ResR, T, R, E>>>>,
    done: tokio_util::sync::CancellationToken,
    span: Option<tracing::Span>,
    _types: std::marker::PhantomData<fn(ReqT, ResR)>,
}

impl<HandlerState, ReqT, ResR, T, R, E> ResultContext<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn new(span: Option<tracing::Span>) -> Self {
        Self {
            callbacks: Mutex::new(Some(HashMap::new())),
            done: tokio_util::sync::CancellationToken::new(),
            span,
            _types: std::marker::PhantomData,
        }
    }

    pub fn set_result_callback(
        &self,
        message_id: impl Into<String>,
        callback: ResultCallback<HandlerState, ReqT, ResR, T, R, E>,
    ) {
        if let Some(callbacks) = self
            .callbacks
            .lock()
            .expect("HTTP result callbacks lock poisoned")
            .as_mut()
        {
            callbacks.insert(message_id.into(), callback);
        }
    }

    fn close(&self) {
        let callbacks = self
            .callbacks
            .lock()
            .expect("HTTP result callbacks lock poisoned")
            .take();
        // Callback captures may own their ResultContext or run user Drop code.
        // Release them outside the registry mutex.
        drop(callbacks);
    }

    pub fn done(&self) {
        if let Some(span) = self.span.as_ref() {
            crate::runtime::common::event_if_enabled!(
                span,
                || tracing::event!(name: "done_called", parent: span, tracing::Level::INFO, {})
            );
        }
        self.done.cancel();
    }
}

#[async_trait]
pub trait EndpointHandler<HandlerState, ReqT, ResR, T, R, E>: Send + Sync
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    async fn begin_request(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        data: HandlerData,
    ) -> Result<(MessageContext, HandlerState), HandlerError>;

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        handler_state: Arc<AsyncMutex<HandlerState>>,
        data: HandlerData,
        result_context: Arc<ResultContext<HandlerState, ReqT, ResR, T, R, E>>,
    ) -> HandlerResult;

    async fn get_message_id(
        &self,
        context: &MessageContext,
        stream: &StreamContext<T, R, E>,
        handler_state: Arc<AsyncMutex<HandlerState>>,
        value: &R,
    ) -> String;

    async fn end_request(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        result: &HandlerResult,
        handler_state: Arc<AsyncMutex<HandlerState>>,
        data: HandlerData,
    );
}

struct PendingRequest<HandlerState, ReqT, ResR, T, R, E>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    state: Arc<AsyncMutex<HandlerState>>,
    data: HandlerData,
    result_context: Arc<ResultContext<HandlerState, ReqT, ResR, T, R, E>>,
    lifetime: RwLock<()>,
    span: Option<tracing::Span>,
}

struct RequestCancellationGuard(MessageContext);

impl Drop for RequestCancellationGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub struct EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    input_stream: InputStream<T, R, E>,
    stream_context: StreamContext<T, R, E>,
    handler: H,
    pending: RotatingMap<String, Arc<PendingRequest<HandlerState, ReqT, ResR, T, R, E>>>,
    messages_total: crate::runtime::environment::metrics::Int64Counter,
    request_errors: crate::runtime::environment::metrics::Int64Counter,
    begin_request_failed: crate::runtime::environment::metrics::Int64Counter,
    missing_stream_id: crate::runtime::environment::metrics::Int64Counter,
    late_result: crate::runtime::environment::metrics::Int64Counter,
    unknown_message_id: crate::runtime::environment::metrics::Int64Counter,
    duplicate_message_id: crate::runtime::environment::metrics::Int64Counter,
    invalid_http_method: crate::runtime::environment::metrics::Int64Counter,
    active_requests: crate::runtime::environment::metrics::Int64Gauge,
    pending_requests: PendingRequests,
    request_duration: crate::runtime::environment::metrics::Float64Histogram,
    endpoint_name: String,
    endpoint_path: String,
    request_tasks: TaskTracker,
}

pub fn make_endpoint_consumer<HandlerState, ReqT, ResR, T, R, E, H>(
    input_stream: InputStream<T, R, E>,
    endpoint_config: HttpEndpointConfig,
    connector_name: &str,
    handler: H,
) -> RuntimeResult<Arc<EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>>>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    make_endpoint_consumer_with_tasks(
        input_stream,
        endpoint_config,
        connector_name,
        handler,
        TaskTracker::new(),
    )
}

fn make_endpoint_consumer_with_tasks<HandlerState, ReqT, ResR, T, R, E, H>(
    input_stream: InputStream<T, R, E>,
    endpoint_config: HttpEndpointConfig,
    connector_name: &str,
    handler: H,
    request_tasks: TaskTracker,
) -> RuntimeResult<Arc<EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>>>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    if endpoint_config.path.is_empty() {
        return Err(RuntimeError::InvalidConfiguration(
            "HTTP datasource endpoint path is empty".to_owned(),
        ));
    }
    let scope = input_stream.stream().environment().metrics().scope(
        "datasource_endpoint",
        labels(&[
            ("connector", connector_name),
            ("endpoint", endpoint_config.name.as_str()),
            ("protocol", ""),
        ]),
    );
    let pending = RotatingMap::new(PENDING_ROTATION_INTERVAL);
    let consumer = Arc::new(EndpointConsumer {
        stream_context: StreamContext::new(input_stream.clone()),
        input_stream: input_stream.clone(),
        handler,
        pending: pending.clone(),
        messages_total: scope.counter(
            "messages_total",
            "Total number of successfully processed messages in data source endpoint",
            Labels::new(),
        )?,
        request_errors: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "request_error")]),
        )?,
        begin_request_failed: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "begin_request_failed")]),
        )?,
        missing_stream_id: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "missing_stream_id")]),
        )?,
        late_result: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "late_result")]),
        )?,
        unknown_message_id: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "unknown_message_id")]),
        )?,
        duplicate_message_id: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "duplicate_message_id")]),
        )?,
        invalid_http_method: scope.counter(
            "events_total",
            "Total number of events in data source endpoint",
            labels(&[("event", "invalid_http_method")]),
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
        endpoint_name: endpoint_config.name.clone(),
        endpoint_path: endpoint_config.path.clone(),
        request_tasks,
    });
    if input_stream.result_stream().is_some() {
        input_stream.set_result_consumer(Arc::new(ResultConsumer {
            endpoint_consumer: Arc::downgrade(&consumer),
        }));
    }
    if input_stream.result_stream().is_some() {
        input_stream
            .stream()
            .environment()
            .register_storage(Arc::new(pending));
    }
    input_stream
        .stream()
        .environment()
        .register_endpoint_consumer(consumer.clone())?;
    Ok(consumer)
}

impl<HandlerState, ReqT, ResR, T, R, E, H> RuntimeEndpointConsumer
    for EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    fn id(&self) -> i32 {
        self.input_stream.endpoint_id()
    }

    fn function_implementation(&self) -> &'static str {
        std::any::type_name::<H>()
    }
}

impl<HandlerState, ReqT, ResR, T, R, E, H> EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    pub fn router(self: &Arc<Self>, config: &HttpEndpointConfig) -> Router {
        let consumer = Arc::clone(self);
        let expected_method = match config.http_method_type {
            crate::api::HTTPMethodType::GET => Method::GET,
            crate::api::HTTPMethodType::POST => Method::POST,
            crate::api::HTTPMethodType::PUT => Method::PUT,
            crate::api::HTTPMethodType::PATCH => Method::PATCH,
            crate::api::HTTPMethodType::DELETE => Method::DELETE,
            crate::api::HTTPMethodType::HEAD => Method::HEAD,
            crate::api::HTTPMethodType::OPTIONS => Method::OPTIONS,
            crate::api::HTTPMethodType::TRACE => Method::TRACE,
            crate::api::HTTPMethodType::CONNECT => Method::CONNECT,
            crate::api::HTTPMethodType::Undefined => return Router::new(),
        };
        Router::new().route(
            &config.path,
            any(move |request| {
                let consumer = Arc::clone(&consumer);
                let expected_method = expected_method.clone();
                async move { consumer.serve_http(request, expected_method).await }
            }),
        )
    }

    async fn serve_http(
        self: Arc<Self>,
        request: Request,
        expected_method: Method,
    ) -> Response<Body> {
        if self.request_tasks.is_closed() {
            return Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(Body::empty())
                .expect("valid HTTP shutdown response");
        }
        let context = MessageContext::new();
        let _request_cancellation = RequestCancellationGuard(context.clone());
        let consumer = Arc::clone(&self);
        // Run on the transport task in the normal case. Cancellation transfers
        // the owned operation to Tokio without dropping ConsumeMessage or
        // EndRequest. Its tracker token remains live throughout that transfer.
        let request_context = context.clone();
        let operation = self.request_tasks.track_future(async move {
            consumer
                .serve_http_request(request, expected_method, context)
                .await
        });
        crate::runtime::common::CompleteOnDrop::new(request_context, operation).await
    }

    async fn serve_http_request(
        &self,
        request: Request,
        expected_method: Method,
        context: MessageContext,
    ) -> Response<Body> {
        if request.method() != expected_method {
            if self.request_duration.is_enabled() {
                self.invalid_http_method.inc();
            }
            return Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(Body::empty())
                .expect("valid HTTP method error response");
        }
        let (parts, body) = request.into_parts();
        let body = match to_bytes(body, usize::MAX).await {
            Ok(body) => Vec::from(body),
            Err(error) => {
                return Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Body::from(error.to_string()))
                    .expect("valid HTTP error response");
            }
        };
        let response = Arc::new(Mutex::new(ResponseData {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Vec::new(),
        }));
        let data = HandlerData {
            method: parts.method,
            uri: parts.uri,
            headers: Arc::new(parts.headers),
            body: Arc::new(body),
            response,
        };
        let metadata = data
            .headers
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_owned(), value.to_owned()))
            })
            .collect();
        let environment = self.input_stream.stream().environment();
        let tracing_enabled = environment.tracing_enabled();
        let context = if tracing_enabled {
            crate::runtime::datasource::apply_endpoint_tracing(
                context.with_metadata(metadata),
                environment,
                self.input_stream.endpoint_id(),
            )
        } else {
            context.with_metadata_untraced(metadata)
        };
        let span = if tracing_enabled && context.sampling_enabled() {
            let (stream_name, pipeline_name, component_name) =
                self.input_stream.stream().tracing_labels();
            let span = tracing::info_span!(
                "http.input",
                stream = stream_name,
                pipeline = pipeline_name,
                component = component_name,
                endpoint = %self.endpoint_name,
                method = %data.method,
                // Use the configured route, never request-specific identifiers.
                path = %self.endpoint_path,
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
                .begin_request(context, self.stream_context.clone(), data.clone()),
            span.clone(),
        );
        let (context, state) = match begin {
            Ok(begin) => begin,
            Err(error) => {
                if self.request_duration.is_enabled() {
                    self.begin_request_failed.inc();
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
                return data.into_response();
            }
        };
        crate::runtime::common::event_if_present!(
            span.as_ref(),
            || tracing::event!(name: "begin_request", tracing::Level::INFO, {})
        );
        let context = if context.stream_id().is_some() {
            context
        } else {
            context.with_stream_id(new_stream_id())
        };
        let _request_cancellation = RequestCancellationGuard(context.clone());
        let started_at = if self.request_duration.is_enabled() {
            self.active_requests.inc();
            Some(std::time::Instant::now())
        } else {
            None
        };
        let stream_id = context.stream_id().unwrap().to_owned();
        let state = Arc::new(AsyncMutex::new(state));
        let result_context = Arc::new(ResultContext::new(span.clone()));
        let has_result = self.input_stream.result_stream().is_some();
        if has_result {
            if let Err(error) = self.pending.set(
                stream_id.clone(),
                Arc::new(PendingRequest {
                    state: Arc::clone(&state),
                    data: data.clone(),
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
                        context,
                        self.stream_context.clone(),
                        &result,
                        state,
                        data.clone(),
                    ),
                    span,
                );
                result_context.close();
                if let Some(started_at) = started_at {
                    self.active_requests.dec();
                    self.request_duration
                        .observe(started_at.elapsed().as_secs_f64());
                    self.request_errors.inc();
                }
                return data.into_response();
            }
            self.pending_requests.add(&stream_id);
        }

        let mut result = crate::runtime::common::instrument_if_present!(
            self.handler.consume_message(
                context.clone(),
                self.stream_context.clone(),
                Arc::clone(&state),
                data.clone(),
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
                "HTTP source handler failed"
            ),
        });
        let mut result_wait_cancelled = false;
        if result.is_ok() && has_result {
            tokio::select! {
                _ = result_context.done.cancelled() => {
                    crate::runtime::common::event_if_present!(span.as_ref(), || tracing::event!(name: "done_received", tracing::Level::INFO, {}));
                }
                _ = context.cancelled() => {
                    result_wait_cancelled = true;
                    result = Err("HTTP request context cancelled before ResultContext::done".into());
                }
            }
        }
        let removed_pending = if has_result {
            let pending = self.pending.pop(&stream_id);
            self.pending_requests.remove(&stream_id);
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
                "HTTP request context cancelled"
            );
            crate::runtime::common::event_if_present!(span.as_ref(), || {
                tracing::event!(
                    name: "context_cancelled",
                    tracing::Level::WARN,
                    error = "HTTP request context cancelled",
                    "HTTP source context cancelled"
                );
            });
        }
        crate::runtime::common::instrument_if_present!(
            self.handler.end_request(
                context,
                self.stream_context.clone(),
                &result,
                state,
                data.clone(),
            ),
            span.clone(),
        );
        result_context.close();
        if let Some(started_at) = started_at {
            self.active_requests.dec();
            self.request_duration
                .observe(started_at.elapsed().as_secs_f64());
            if result.is_ok() {
                self.messages_total.inc();
            } else {
                self.request_errors.inc();
            }
        }
        if result.is_err() {
            crate::runtime::common::event_if_present!(span.as_ref(), || {
                tracing::error!("HTTP source request failed");
            });
        }
        data.into_response()
    }

    async fn consume_result(&self, context: MessageContext, value: Payload<R>) {
        let Some(stream_id) = context.stream_id().map(str::to_owned) else {
            if self.request_duration.is_enabled() {
                self.missing_stream_id.inc();
            }
            tracing::error!("consumeResult called without streamID");
            return;
        };
        let Some(pending) = self.pending.get(&stream_id) else {
            if self.request_duration.is_enabled() {
                self.late_result.inc();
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
            if self.request_duration.is_enabled() {
                self.late_result.inc();
            }
            crate::runtime::common::event_if_present!(
                pending.span.as_ref(),
                || tracing::event!(name: "late_result", tracing::Level::WARN, {})
            );
            return;
        }
        let message_id = crate::runtime::common::instrument_if_present!(
            self.handler.get_message_id(
                &context,
                &self.stream_context,
                Arc::clone(&pending.state),
                &value,
            ),
            pending.span.clone(),
        );
        let callback = pending
            .result_context
            .callbacks
            .lock()
            .expect("HTTP result callbacks lock poisoned")
            .as_ref()
            .and_then(|callbacks| callbacks.get(&message_id))
            .cloned();
        let Some(callback) = callback else {
            if self.request_duration.is_enabled() {
                self.unknown_message_id.inc();
            }
            crate::runtime::common::event_if_present!(pending.span.as_ref(), || {
                tracing::event!(
                    name: "unknown_message_id",
                    tracing::Level::WARN,
                    message_id,
                    session_id = stream_id
                );
            });
            return;
        };
        if crate::runtime::common::instrument_if_present!(
            callback.call(
                context,
                self.stream_context.clone(),
                Arc::clone(&pending.state),
                value,
                pending.data.clone(),
            ),
            pending.span.clone(),
        ) {
            let removed = pending
                .result_context
                .callbacks
                .lock()
                .expect("HTTP result callbacks lock poisoned")
                .as_mut()
                .and_then(|callbacks| callbacks.remove(&message_id));
            if removed.is_none() {
                if self.request_duration.is_enabled() {
                    self.duplicate_message_id.inc();
                }
                crate::runtime::common::event_if_present!(pending.span.as_ref(), || {
                    tracing::event!(
                        name: "duplicate_message_id",
                        tracing::Level::WARN,
                        message_id,
                        session_id = stream_id
                    );
                });
            }
        }
        if let Some(span) = pending.span.as_ref() {
            crate::runtime::common::event_if_enabled!(
                span,
                || tracing::event!(name: "result_consumed", parent: span, tracing::Level::INFO, message_id)
            );
        }
    }
}

struct ResultConsumer<HandlerState, ReqT, ResR, T, R, E, H>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    endpoint_consumer: std::sync::Weak<EndpointConsumer<HandlerState, ReqT, ResR, T, R, E, H>>,
}

impl<HandlerState, ReqT, ResR, T, R, E, H> Consumer<R>
    for ResultConsumer<HandlerState, ReqT, ResR, T, R, E, H>
where
    HandlerState: Send + 'static,
    ReqT: Send + Sync + 'static,
    ResR: Send + Sync + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, ReqT, ResR, T, R, E> + 'static,
{
    async fn consume(&self, context: MessageContext, value: Payload<R>) {
        if let Some(endpoint_consumer) = self.endpoint_consumer.upgrade() {
            endpoint_consumer.consume_result(context, value).await;
        }
    }
}

#[cfg(test)]
mod handler_data_tests {
    use super::*;

    #[test]
    fn clones_share_request_headers_and_response_headers_are_independent() {
        let data = HandlerData {
            method: Method::GET,
            uri: "/".parse().unwrap(),
            headers: Arc::new(HeaderMap::from_iter([(
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("application/json"),
            )])),
            body: Arc::new(Vec::new()),
            response: Arc::new(Mutex::new(ResponseData {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: Vec::new(),
            })),
        };
        let copy = data.clone();
        assert!(Arc::ptr_eq(&data.headers, &copy.headers));
        copy.set_header(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/plain"),
        );
        let response = copy.into_response();
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/plain"
        );
        assert_eq!(
            data.headers[axum::http::header::CONTENT_TYPE],
            "application/json"
        );
    }
}
