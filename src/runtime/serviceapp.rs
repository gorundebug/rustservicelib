use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    http::{HeaderValue, StatusCode, header},
    middleware,
    response::IntoResponse,
    routing::get,
};
use tokio::{net::TcpListener, sync::Mutex as AsyncMutex, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{
    body::BoxBody,
    codegen::{Service, http},
    server::NamedService,
    service::Routes,
    transport::Server as TonicServer,
};

use crate::runtime::{
    common::MessageContext,
    config::{CallSemantics, RuntimeEndpointConfig, RuntimeStreamConfig, ServiceConfig},
    datasink::DataSink,
    datasource::DataSource,
    environment::metrics::{Labels, Metrics},
    environment::{Lifecycle, RuntimeEnvironment, RuntimeError, RuntimeResult},
    telemetry::{
        GrpcServerMetricsLayer, HTTP_STATUS_CODES, HttpRouteMetricSpec, HttpServerMetrics,
        observe_http_server_request,
    },
};

async fn stop_with_connector_telemetry<T: ?Sized + Lifecycle>(
    resource: Arc<T>,
    name: String,
    kind: &'static str,
    context: MessageContext,
    metrics: Metrics,
) -> RuntimeResult<()> {
    let stop = resource.stop(context.clone());
    tokio::pin!(stop);
    let timed_out = tokio::select! {
        result = &mut stop => return result,
        _ = context.cancelled() => true,
    };
    if timed_out {
        if let Ok(counter) = metrics
            .scope(
                kind,
                [("connector".to_owned(), name.clone())]
                    .into_iter()
                    .collect(),
            )
            .counter(
                "events_total",
                "Total number of events in data connector",
                [("event".to_owned(), "stop_timeout".to_owned())]
                    .into_iter()
                    .collect::<Labels>(),
            )
        {
            counter.inc();
        }
        tracing::warn!(connector = name, kind, "data connector stopped by timeout");
    }
    // Timeout describes the caller's budget, not physical completion. The
    // ServiceApp-owned task retains this operation until it actually finishes.
    stop.await
}

async fn wait_until_shutdown_deadline<F>(
    context: &MessageContext,
    operation: F,
) -> Option<F::Output>
where
    F: Future,
{
    tokio::select! {
        biased;
        result = operation => Some(result),
        () = context.cancelled() => None,
    }
}

fn register_configured_pools(environment: &RuntimeEnvironment) -> RuntimeResult<()> {
    let runtime = environment.runtime_config();
    let service_default = environment
        .service_id()
        .and_then(|id| runtime.service_by_id(id))
        .map(|service| service.default_call_semantics.clone());
    let mut semantics = runtime
        .links()
        .into_iter()
        .map(|link| link.call_semantics.clone())
        .collect::<Vec<_>>();
    semantics.push(service_default.unwrap_or_else(|| runtime.default_call_semantics().clone()));
    for semantics in semantics {
        match semantics {
            CallSemantics::TaskPool { pool_name } => {
                if environment.task_pool(&pool_name).is_err() {
                    let pool = crate::runtime::pool::TaskPool::new(pool_name, environment.clone())?;
                    environment.register_task_pool(pool)?;
                }
            }
            CallSemantics::PriorityTaskPool { pool_name, .. } => {
                if environment.priority_task_pool(&pool_name).is_err() {
                    let pool = crate::runtime::pool::PriorityTaskPool::new(
                        pool_name,
                        environment.clone(),
                    )?;
                    environment.register_priority_task_pool(pool)?;
                }
            }
            CallSemantics::Inherited
            | CallSemantics::FunctionCall
            | CallSemantics::ParallelCall => {}
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum State {
    Created,
    Starting,
    Running,
    Stopping,
    Stopped,
}

type ShutdownFuture = Pin<Box<dyn Future<Output = RuntimeResult<()>> + Send>>;

struct ShutdownJob {
    operation: Box<dyn Fn(MessageContext) -> ShutdownFuture + Send + Sync>,
    task: Option<JoinHandle<RuntimeResult<()>>>,
    completed: bool,
}

impl ShutdownJob {
    fn new<F, Fut>(operation: F) -> Self
    where
        F: Fn(MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = RuntimeResult<()>> + Send + 'static,
    {
        Self {
            operation: Box::new(move |context| Box::pin(operation(context))),
            task: None,
            completed: false,
        }
    }
}

#[derive(Default)]
struct ShutdownProgress {
    phase: usize,
    phases: Option<Vec<Vec<ShutdownJob>>>,
    failure: Option<String>,
}

fn connector_shutdown<T: ?Sized + Lifecycle + 'static>(
    resource: Arc<T>,
    name: String,
    kind: &'static str,
    metrics: Metrics,
) -> ShutdownJob {
    ShutdownJob::new(move |context| {
        let resource = Arc::clone(&resource);
        let name = name.clone();
        let metrics = metrics.clone();
        async move { stop_with_connector_telemetry(resource, name, kind, context, metrics).await }
    })
}

async fn drain_server(
    owner: &AsyncMutex<Option<JoinHandle<Result<(), String>>>>,
    context: &MessageContext,
) -> RuntimeResult<()> {
    let mut task = tokio::select! {
        biased;
        task = owner.lock() => task,
        () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
    };
    let Some(handle) = task.as_mut() else {
        return Ok(());
    };
    let Some(result) = wait_until_shutdown_deadline(context, handle).await else {
        return Err(RuntimeError::ContextCancelled);
    };
    *task = None;
    result
        .map_err(|error| RuntimeError::Transport(error.to_string()))?
        .map_err(RuntimeError::Transport)
}

pub struct ServiceApp {
    service_id: i32,
    environment: RuntimeEnvironment,
    data_sources: HashMap<i32, Arc<dyn DataSource>>,
    data_sinks: HashMap<i32, Arc<dyn DataSink>>,
    components: Vec<Arc<dyn Lifecycle>>,
    managed_data_connectors: Vec<Arc<dyn Lifecycle>>,
    request_drains: Vec<Arc<dyn Lifecycle>>,
    http_router: Router,
    http_shutdown: Mutex<CancellationToken>,
    http_task: AsyncMutex<Option<JoinHandle<Result<(), String>>>>,
    grpc_routes: Option<Routes>,
    grpc_service_names: Vec<String>,
    grpc_shutdown: Mutex<CancellationToken>,
    grpc_task: AsyncMutex<Option<JoinHandle<Result<(), String>>>>,
    state: AsyncMutex<State>,
    shutdown: AsyncMutex<ShutdownProgress>,
}

impl ServiceApp {
    pub fn new(environment: RuntimeEnvironment, config: ServiceConfig) -> RuntimeResult<Self> {
        let environment = environment.for_service(config.id);
        register_configured_pools(&environment)?;
        if let Ok(info) = environment
            .metrics()
            .scope(
                "service",
                [
                    ("service".to_owned(), config.name.clone()),
                    ("environment".to_owned(), config.environment.clone()),
                ]
                .into_iter()
                .collect(),
            )
            .gauge(
                "info",
                "Service information (value is always 1)",
                Default::default(),
            )
        {
            info.set(1);
        }
        Ok(Self {
            service_id: config.id,
            environment,
            data_sources: HashMap::new(),
            data_sinks: HashMap::new(),
            components: Vec::new(),
            managed_data_connectors: Vec::new(),
            request_drains: Vec::new(),
            http_router: Router::new(),
            http_shutdown: Mutex::new(CancellationToken::new()),
            http_task: AsyncMutex::new(None),
            grpc_routes: None,
            grpc_service_names: Vec::new(),
            grpc_shutdown: Mutex::new(CancellationToken::new()),
            grpc_task: AsyncMutex::new(None),
            state: AsyncMutex::new(State::Created),
            shutdown: AsyncMutex::new(ShutdownProgress::default()),
        })
    }

    pub fn config(&self) -> ServiceConfig {
        self.environment
            .service_config(self.service_id)
            .map(|config| config.as_ref().clone())
            .expect("registered service configuration is missing")
    }

    pub fn validate_reload(&self, config: &ServiceConfig) -> RuntimeResult<()> {
        let current = self.config();
        if config.id != current.id || config.name != current.name {
            return Err(RuntimeError::InvalidConfiguration(
                "service id and name cannot change during reload".to_owned(),
            ));
        }
        Ok(())
    }

    pub fn environment(&self) -> &RuntimeEnvironment {
        &self.environment
    }

    fn ensure_created(&self) -> RuntimeResult<()> {
        let config = self.config();
        let state = self
            .state
            .try_lock()
            .map_err(|_| RuntimeError::ResourceAlreadyStarted(config.name.clone()))?;
        if *state != State::Created {
            return Err(if *state == State::Stopped {
                RuntimeError::ResourceStopped(config.name.clone())
            } else {
                RuntimeError::ResourceAlreadyStarted(config.name.clone())
            });
        }
        Ok(())
    }

    pub fn register_data_source<T>(&mut self, data_source: Arc<T>) -> RuntimeResult<()>
    where
        T: DataSource + 'static,
    {
        self.ensure_created()?;
        let id = data_source.id();
        let name = data_source.name().to_owned();
        if self.data_sources.insert(id, data_source).is_some() {
            return Err(RuntimeError::DuplicateResource(name));
        }
        Ok(())
    }

    pub fn data_source(&self, id: i32) -> Option<Arc<dyn DataSource>> {
        self.data_sources.get(&id).cloned()
    }

    pub fn register_data_sink<T>(&mut self, data_sink: Arc<T>) -> RuntimeResult<()>
    where
        T: DataSink + 'static,
    {
        self.ensure_created()?;
        let id = data_sink.id();
        let name = data_sink.name().to_owned();
        if self.data_sinks.insert(id, data_sink).is_some() {
            return Err(RuntimeError::DuplicateResource(name));
        }
        Ok(())
    }

    pub fn data_sink(&self, id: i32) -> Option<Arc<dyn DataSink>> {
        self.data_sinks.get(&id).cloned()
    }

    pub fn add_component<T>(&mut self, component: Arc<T>) -> RuntimeResult<()>
    where
        T: Lifecycle + 'static,
    {
        self.ensure_created()?;
        self.components.push(component);
        Ok(())
    }

    /// Outbound clients remain available until graph work and finalizers finish.
    pub fn add_managed_data_connector<T>(&mut self, connector: Arc<T>) -> RuntimeResult<()>
    where
        T: Lifecycle + 'static,
    {
        self.ensure_created()?;
        self.managed_data_connectors.push(connector);
        Ok(())
    }

    /// Join request finalizers after graph producers drain, before closing clients.
    pub fn add_request_drain<T>(&mut self, drain: Arc<T>) -> RuntimeResult<()>
    where
        T: Lifecycle + 'static,
    {
        self.ensure_created()?;
        self.request_drains.push(drain);
        Ok(())
    }

    pub fn add_http_router(&mut self, router: Router) -> RuntimeResult<()> {
        self.ensure_created()?;
        self.http_router = std::mem::take(&mut self.http_router).merge(router);
        Ok(())
    }

    pub fn add_grpc_service<S>(&mut self, service: S) -> RuntimeResult<()>
    where
        S: Service<
                http::Request<tonic::body::BoxBody>,
                Response = http::Response<BoxBody>,
                Error = Infallible,
            > + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        self.ensure_created()?;
        self.grpc_service_names.push(S::NAME.to_owned());
        self.grpc_routes = Some(match self.grpc_routes.take() {
            Some(routes) => routes.add_service(service),
            None => Routes::new(service),
        });
        Ok(())
    }

    async fn start_grpc_server(&self) -> RuntimeResult<()> {
        let config = self.config();
        let routes = self.grpc_routes.clone();
        let Some(routes) = routes else {
            return Ok(());
        };
        let address = format!("{}:{}", config.grpc_host, config.grpc_port);
        let listener = TcpListener::bind(&address)
            .await
            .map_err(|error| RuntimeError::Transport(error.to_string()))?;
        let shutdown = CancellationToken::new();
        *self
            .grpc_shutdown
            .lock()
            .expect("service gRPC shutdown lock poisoned") = shutdown.clone();
        let routes_metrics = self.environment.metrics().clone();
        let tracing_enabled = self.environment.tracing_enabled();
        let metrics_enabled = !routes_metrics.is_noop();
        let telemetry_layer = (metrics_enabled || tracing_enabled).then(|| {
            GrpcServerMetricsLayer::new(
                // The registry is shared with the Prometheus endpoint.
                // This keeps transport and stream metrics in one scrape.
                // The layer itself must not own transport lifecycle.
                routes_metrics,
                if metrics_enabled {
                    self.grpc_metric_methods()
                } else {
                    Vec::new()
                },
                tracing_enabled,
            )
        });
        *self.grpc_task.lock().await = Some(tokio::spawn(async move {
            tracing::info!(address = %address, "gRPC service listening");
            TonicServer::builder()
                .layer(tower::util::option_layer(telemetry_layer))
                .add_routes(routes)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    shutdown.cancelled_owned(),
                )
                .await
                .map_err(|error| error.to_string())
        }));
        Ok(())
    }

    async fn start_http_server(&self) -> RuntimeResult<()> {
        let config = self.config();
        let mut router = self.http_router.clone();
        if !config.status_handler.is_empty() {
            let path = format!("/{}", config.status_handler.trim_start_matches('/'));
            let environment = self.environment.clone();
            router = router.route(
                &path,
                get(|| async { axum::response::Html(crate::runtime::statusweb::status_html()) }),
            );
            let data_path = format!("{path}/data");
            router = router.route(
                &data_path,
                get(move || {
                    let environment = environment.clone();
                    async move { axum::Json(crate::runtime::statusweb::network_data(&environment)) }
                }),
            );
            let graph_environment = self.environment.clone();
            router = router.route(
                &format!("{path}/graph"),
                get(move || {
                    let environment = graph_environment.clone();
                    async move {
                        match crate::runtime::statusweb::graph_yaml(&environment) {
                            Ok(graph) => {
                                ([(header::CONTENT_TYPE, "text/yaml; charset=utf-8")], graph)
                                    .into_response()
                            }
                            Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
                                .into_response(),
                        }
                    }
                }),
            );
            router = router.route(
                &format!("{path}/vis.min.js"),
                get(|| async {
                    let mut response = crate::runtime::statusweb::vis_js().into_response();
                    response.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("application/javascript"),
                    );
                    response.headers_mut().insert(
                        header::CACHE_CONTROL,
                        HeaderValue::from_static("public, max-age=31536000, immutable"),
                    );
                    response
                }),
            );
            router = router.route(
                &format!("{path}/vis.min.css"),
                get(|| async {
                    let mut response = crate::runtime::statusweb::vis_css().into_response();
                    response
                        .headers_mut()
                        .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/css"));
                    response.headers_mut().insert(
                        header::CACHE_CONTROL,
                        HeaderValue::from_static("public, max-age=31536000, immutable"),
                    );
                    response
                }),
            );
        }
        // Skip mounting the Prometheus scrape endpoint when metrics are being
        // pushed through OTel: Counter/Histogram recording bypasses the local
        // registry in that mode (see Metrics::has_otel), so render_prometheus()
        // would only serve stale zeros for those metric types.
        if !config.metrics_handler.is_empty() && !self.environment.metrics().has_otel() {
            let path = format!("/{}", config.metrics_handler.trim_start_matches('/'));
            let metrics = self.environment.metrics().clone();
            router = router.route(
                &path,
                get(move || {
                    let metrics = metrics.clone();
                    async move { metrics.render_prometheus() }
                }),
            );
        }
        let health_paths = [
            &config.startup_handler,
            &config.readiness_handler,
            &config.liveness_handler,
        ]
        .into_iter()
        .filter(|configured| !configured.is_empty())
        .map(|configured| format!("/{}", configured.trim_start_matches('/')))
        .collect::<HashSet<_>>();
        for path in health_paths {
            router = router.route(
                &path,
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
                        "ok\n",
                    )
                }),
            );
        }

        let address = format!("{}:{}", config.http_host, config.http_port);
        let tracing_enabled = self.environment.tracing_enabled();
        if tracing_enabled || !self.environment.metrics().is_noop() {
            router = router.layer(middleware::from_fn_with_state(
                HttpServerMetrics::new(
                    self.environment.metrics().clone(),
                    config.http_host.clone(),
                    config.http_port,
                    self.http_metric_specs(&config),
                    tracing_enabled,
                ),
                observe_http_server_request,
            ));
        }
        let listener = TcpListener::bind(&address)
            .await
            .map_err(|error| RuntimeError::Transport(error.to_string()))?;
        let shutdown = CancellationToken::new();
        *self
            .http_shutdown
            .lock()
            .expect("service HTTP shutdown lock poisoned") = shutdown.clone();
        *self.http_task.lock().await = Some(tokio::spawn(async move {
            tracing::info!(address = %address, "HTTP service listening");
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .map_err(|error| error.to_string())
        }));
        Ok(())
    }

    fn http_metric_specs(&self, config: &ServiceConfig) -> Vec<HttpRouteMetricSpec> {
        let runtime = self.environment.runtime_config();
        let mut specs = runtime
            .streams()
            .into_iter()
            .filter_map(|stream| match stream.as_ref() {
                RuntimeStreamConfig::Input(input) => runtime.endpoint_by_id(input.endpoint_id),
                _ => None,
            })
            .filter_map(|endpoint| match endpoint.as_ref() {
                RuntimeEndpointConfig::Http(endpoint) => {
                    let method = match endpoint.http_method_type {
                        crate::api::HTTPMethodType::GET => axum::http::Method::GET,
                        crate::api::HTTPMethodType::POST => axum::http::Method::POST,
                        crate::api::HTTPMethodType::PUT => axum::http::Method::PUT,
                        crate::api::HTTPMethodType::PATCH => axum::http::Method::PATCH,
                        crate::api::HTTPMethodType::DELETE => axum::http::Method::DELETE,
                        crate::api::HTTPMethodType::HEAD => axum::http::Method::HEAD,
                        crate::api::HTTPMethodType::OPTIONS => axum::http::Method::OPTIONS,
                        crate::api::HTTPMethodType::TRACE => axum::http::Method::TRACE,
                        crate::api::HTTPMethodType::CONNECT => axum::http::Method::CONNECT,
                        crate::api::HTTPMethodType::Undefined => return None,
                    };
                    Some(HttpRouteMetricSpec {
                        method,
                        route: endpoint.path.clone(),
                        statuses: HTTP_STATUS_CODES.to_vec(),
                    })
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if !config.status_handler.is_empty() {
            let path = format!("/{}", config.status_handler.trim_start_matches('/'));
            for suffix in ["", "/data", "/graph", "/vis.min.js", "/vis.min.css"] {
                specs.push(HttpRouteMetricSpec {
                    method: axum::http::Method::GET,
                    route: format!("{path}{suffix}"),
                    statuses: vec![200, 500],
                });
            }
        }
        if !config.metrics_handler.is_empty() && !self.environment.metrics().has_otel() {
            specs.push(HttpRouteMetricSpec {
                method: axum::http::Method::GET,
                route: format!("/{}", config.metrics_handler.trim_start_matches('/')),
                statuses: vec![200, 500],
            });
        }
        for route in [
            &config.startup_handler,
            &config.readiness_handler,
            &config.liveness_handler,
        ]
        .into_iter()
        .filter(|configured| !configured.is_empty())
        .map(|configured| format!("/{}", configured.trim_start_matches('/')))
        .collect::<HashSet<_>>()
        {
            specs.push(HttpRouteMetricSpec {
                method: axum::http::Method::GET,
                route,
                statuses: vec![200],
            });
        }
        specs
    }

    fn grpc_metric_methods(&self) -> Vec<String> {
        let runtime = self.environment.runtime_config();
        let endpoint_methods = runtime
            .streams()
            .into_iter()
            .filter_map(|stream| match stream.as_ref() {
                RuntimeStreamConfig::Input(input) => runtime.endpoint_by_id(input.endpoint_id),
                _ => None,
            })
            .filter_map(|endpoint| match endpoint.as_ref() {
                RuntimeEndpointConfig::Grpc(endpoint) => Some(
                    endpoint
                        .name
                        .split(|character: char| !character.is_ascii_alphanumeric())
                        .filter(|part| !part.is_empty())
                        .map(|part| {
                            let mut characters = part.chars();
                            characters
                                .next()
                                .map(char::to_uppercase)
                                .into_iter()
                                .flatten()
                                .chain(characters)
                                .collect::<String>()
                        })
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.grpc_service_names
            .iter()
            .flat_map(|service| {
                endpoint_methods
                    .iter()
                    .map(move |method| format!("{service}/{method}"))
            })
            .collect()
    }

    /// Start graph resources and sinks without datasource, gRPC or HTTP admission.
    /// Choose start_graph OR start once per lifecycle; stop releases either mode.
    pub async fn start_graph(&self, context: MessageContext) -> RuntimeResult<()> {
        self.start_with_admission(context, false).await
    }

    pub async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
        self.start_with_admission(context, true).await
    }

    async fn start_with_admission(
        &self,
        context: MessageContext,
        admission: bool,
    ) -> RuntimeResult<()> {
        let config = self.config();
        {
            let mut state = self.state.lock().await;
            if *state != State::Created {
                return Err(RuntimeError::ResourceAlreadyStarted(config.name.clone()));
            }
            *state = State::Starting;
        }

        let data_sources = self.data_sources.values().cloned().collect::<Vec<_>>();
        let data_sinks = self.data_sinks.values().cloned().collect::<Vec<_>>();
        let components = self.components.clone();

        let result = async {
            self.environment.build_runtime_streams()?;
            self.environment.start_runtime_metrics().await?;
            for storage in self.environment.storages() {
                storage.start(context.clone()).await?;
            }
            for pool in self.environment.task_pools() {
                pool.start()?;
            }
            for pool in self.environment.priority_task_pools() {
                pool.start()?;
            }
            for connector in &self.managed_data_connectors {
                connector.start(context.clone()).await?;
            }
            for drain in &self.request_drains {
                drain.start(context.clone()).await?;
            }
            for component in &components {
                component.start(context.clone()).await?;
            }
            for resource in &data_sinks {
                resource.start(context.clone()).await?;
            }
            // Sources may emit from start(), so open graph admission only
            // after every downstream resource is ready.
            if admission {
                for resource in &data_sources {
                    resource.start(context.clone()).await?;
                }
                self.start_grpc_server().await?;
                self.start_http_server().await?;
            }
            RuntimeResult::Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                *self.state.lock().await = State::Running;
                Ok(())
            }
            Err(error) => {
                tracing::error!(error = %error, "service start failed");
                // Move through Running so the normal shutdown path can safely
                // release every resource that may already have started.
                *self.state.lock().await = State::Running;
                let _ = self.stop(context).await;
                Err(error)
            }
        }
    }

    fn shutdown_phases(&self) -> Vec<Vec<ShutdownJob>> {
        let mut admission = Vec::new();
        for resource in self.data_sources.values() {
            admission.push(connector_shutdown(
                Arc::clone(resource),
                resource.name().to_owned(),
                "datasource_connector",
                self.environment.metrics().clone(),
            ));
        }
        for component in &self.components {
            let component = Arc::clone(component);
            admission.push(ShutdownJob::new(move |context| {
                let component = Arc::clone(&component);
                async move { component.stop(context).await }
            }));
        }
        let mut runtime = Vec::new();
        for pool in self.environment.task_pools() {
            runtime.push(ShutdownJob::new(move |context| {
                let pool = Arc::clone(&pool);
                async move {
                    pool.stop(context).await;
                    Ok(())
                }
            }));
        }
        for pool in self.environment.priority_task_pools() {
            runtime.push(ShutdownJob::new(move |context| {
                let pool = Arc::clone(&pool);
                async move {
                    pool.stop(context).await;
                    Ok(())
                }
            }));
        }
        let delay_pool = Arc::clone(self.environment.delay_pool());
        runtime.push(ShutdownJob::new(move |context| {
            let pool = Arc::clone(&delay_pool);
            async move {
                pool.stop(context).await;
                Ok(())
            }
        }));
        for storage in self.environment.storages() {
            runtime.push(ShutdownJob::new(move |context| {
                let storage = Arc::clone(&storage);
                async move {
                    storage.stop(context).await;
                    Ok(())
                }
            }));
        }
        let environment = self.environment.clone();
        let parallel = ShutdownJob::new(move |_context| {
            let environment = environment.clone();
            async move {
                environment.drain_parallel().await;
                Ok(())
            }
        });
        let request_drains = self
            .request_drains
            .iter()
            .map(|drain| {
                let drain = Arc::clone(drain);
                ShutdownJob::new(move |context| {
                    let drain = Arc::clone(&drain);
                    async move { drain.stop(context).await }
                })
            })
            .collect();
        let managed_clients = self
            .managed_data_connectors
            .iter()
            .map(|connector| {
                let connector = Arc::clone(connector);
                ShutdownJob::new(move |context| {
                    let connector = Arc::clone(&connector);
                    async move { connector.stop(context).await }
                })
            })
            .collect();
        let sinks = self
            .data_sinks
            .values()
            .map(|resource| {
                connector_shutdown(
                    Arc::clone(resource),
                    resource.name().to_owned(),
                    "datasink_connector",
                    self.environment.metrics().clone(),
                )
            })
            .collect();
        let environment = self.environment.clone();
        let runtime_metrics = ShutdownJob::new(move |_context| {
            let environment = environment.clone();
            async move { environment.stop_runtime_metrics().await }
        });
        let environment = self.environment.clone();
        let metrics = ShutdownJob::new(move |_context| {
            let environment = environment.clone();
            async move { environment.metrics_engine().shutdown().await }
        });
        let environment = self.environment.clone();
        let tracing = ShutdownJob::new(move |_context| {
            let environment = environment.clone();
            async move { environment.tracing_engine().shutdown().await }
        });
        let environment = self.environment.clone();
        let name = self.config().name;
        let logs = ShutdownJob::new(move |_context| {
            let environment = environment.clone();
            let name = name.clone();
            async move {
                tracing::info!(service = %name, "service resources drained");
                environment.logs_engine().shutdown().await
            }
        });
        vec![
            admission,
            runtime,
            vec![parallel],
            request_drains,
            sinks,
            managed_clients,
            vec![runtime_metrics],
            vec![metrics],
            vec![tracing],
            vec![logs],
        ]
    }

    pub async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        self.environment.close_config_listeners();
        let config = self.config();
        let context = context.with_timeout_limit(Duration::from_millis(
            u64::try_from(config.shutdown_timeout).unwrap_or_default(),
        ));
        // One caller advances the phase cursor. Dropping that caller only drops
        // this guard: server handles and physical cleanup jobs remain owned.
        let mut progress = tokio::select! {
            biased;
            progress = self.shutdown.lock() => progress,
            () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
        };
        {
            let mut state = self.state.lock().await;
            match *state {
                State::Stopped => return Ok(()),
                State::Created => {
                    *state = State::Stopped;
                    return Ok(());
                }
                State::Running => *state = State::Stopping,
                State::Stopping => {}
                State::Starting => {
                    return Err(RuntimeError::ResourceAlreadyStarted(config.name.clone()));
                }
            }
        }
        if let Some(error) = &progress.failure {
            return Err(RuntimeError::Transport(error.clone()));
        }
        self.grpc_shutdown
            .lock()
            .expect("service gRPC shutdown lock poisoned")
            .cancel();
        self.http_shutdown
            .lock()
            .expect("service HTTP shutdown lock poisoned")
            .cancel();
        for server in [&self.grpc_task, &self.http_task] {
            if let Err(error) = drain_server(server, &context).await {
                if !matches!(error, RuntimeError::ContextCancelled) {
                    progress.failure = Some(error.to_string());
                }
                return Err(error);
            }
        }
        if progress.phases.is_none() {
            progress.phases = Some(self.shutdown_phases());
        }
        loop {
            let phase = progress.phase;
            let phases = progress
                .phases
                .as_mut()
                .expect("shutdown phases initialized");
            if phase == phases.len() {
                break;
            }
            if context.is_cancelled() {
                return Err(RuntimeError::ContextCancelled);
            }
            for job in &mut phases[phase] {
                if !job.completed && job.task.is_none() {
                    job.task = Some(tokio::spawn((job.operation)(context.clone())));
                }
            }
            for job in &mut phases[phase] {
                if job.completed {
                    continue;
                }
                let task = job.task.as_mut().expect("shutdown job started");
                let Some(result) = wait_until_shutdown_deadline(&context, task).await else {
                    return Err(RuntimeError::ContextCancelled);
                };
                job.task = None;
                let result = result
                    .map_err(|error| RuntimeError::Transport(error.to_string()))
                    .and_then(|result| result);
                match result {
                    Ok(()) => job.completed = true,
                    Err(error) => {
                        // A cooperative context error permits retry with the new
                        // caller context. Other failures stay visible; retrying a
                        // completed driver close could otherwise silently no-op.
                        if !matches!(error, RuntimeError::ContextCancelled) {
                            progress.failure = Some(error.to_string());
                        }
                        return Err(error);
                    }
                }
            }
            progress.phase += 1;
        }
        self.environment.clear_endpoint_consumers();
        *self.state.lock().await = State::Stopped;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    };

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use super::*;
    use crate::runtime::{config::RuntimeConfig, store::Storage};

    struct RecordingResource {
        id: i32,
        name: &'static str,
        events: Arc<StdMutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl Lifecycle for RecordingResource {
        async fn start(&self, _context: MessageContext) -> RuntimeResult<()> {
            self.events
                .lock()
                .expect("lifecycle event log poisoned")
                .push(self.name);
            Ok(())
        }

        async fn stop(&self, _context: MessageContext) -> RuntimeResult<()> {
            Ok(())
        }
    }

    impl DataSource for RecordingResource {
        fn id(&self) -> i32 {
            self.id
        }

        fn name(&self) -> &str {
            self.name
        }
    }

    struct RecordingSink(RecordingResource);

    #[async_trait]
    impl Lifecycle for RecordingSink {
        async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
            self.0.start(context).await
        }

        async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
            self.0.stop(context).await
        }
    }

    impl DataSink for RecordingSink {
        fn id(&self) -> i32 {
            self.0.id
        }

        fn name(&self) -> &str {
            self.0.name
        }
    }

    struct RecordingStorage {
        events: Arc<StdMutex<Vec<&'static str>>>,
    }

    #[async_trait]
    impl Storage for RecordingStorage {
        async fn start(&self, _context: MessageContext) -> RuntimeResult<()> {
            self.events
                .lock()
                .expect("lifecycle event log poisoned")
                .push("storage");
            Ok(())
        }

        async fn stop(&self, _context: MessageContext) {}
    }

    #[tokio::test]
    async fn sources_start_after_all_downstream_resources() {
        for graph_only in [false, true] {
            let service = ServiceConfig {
                id: 1,
                name: "startup-order".to_owned(),
                http_host: "127.0.0.1".to_owned(),
                http_port: 0,
                grpc_host: "127.0.0.1".to_owned(),
                grpc_port: 0,
                shutdown_timeout: 1_000,
                ..ServiceConfig::default()
            };
            let events = Arc::new(StdMutex::new(Vec::new()));
            let environment = RuntimeEnvironment::default();
            environment
                .publish_runtime_config(Arc::new(
                    RuntimeConfig::from_parts(
                        CallSemantics::FunctionCall,
                        [service.clone()],
                        [],
                        [],
                        [],
                        [],
                        [],
                    )
                    .expect("test runtime config"),
                ))
                .expect("valid test configuration");
            environment.register_storage(Arc::new(RecordingStorage {
                events: Arc::clone(&events),
            }));
            let mut app = ServiceApp::new(environment, service).expect("test service");
            app.add_component(Arc::new(RecordingResource {
                id: 2,
                name: "component",
                events: Arc::clone(&events),
            }))
            .expect("register component");
            app.register_data_sink(Arc::new(RecordingSink(RecordingResource {
                id: 3,
                name: "sink",
                events: Arc::clone(&events),
            })))
            .expect("register sink");
            app.register_data_source(Arc::new(RecordingResource {
                id: 4,
                name: "source",
                events: Arc::clone(&events),
            }))
            .expect("register source");

            if graph_only {
                app.start_graph(MessageContext::new())
                    .await
                    .expect("start graph");
                assert!(app.http_task.lock().await.is_none());
                assert!(app.grpc_task.lock().await.is_none());
            } else {
                app.start(MessageContext::new())
                    .await
                    .expect("start test service");
            }
            let expected = if graph_only {
                vec!["storage", "component", "sink"]
            } else {
                vec!["storage", "component", "sink", "source"]
            };
            assert_eq!(*events.lock().expect("event log"), expected);
            app.stop(MessageContext::new())
                .await
                .expect("stop test service");
        }
    }

    #[tokio::test]
    async fn pools_stop_before_parallel_registry_is_drained() {
        let service = ServiceConfig {
            id: 1,
            name: "shutdown-order".to_owned(),
            http_host: "127.0.0.1".to_owned(),
            http_port: 0,
            grpc_host: "127.0.0.1".to_owned(),
            grpc_port: 0,
            shutdown_timeout: 1_000,
            default_call_semantics: CallSemantics::TaskPool {
                pool_name: "workers".to_owned(),
            },
            ..ServiceConfig::default()
        };
        let environment = RuntimeEnvironment::default();
        environment
            .publish_runtime_config(Arc::new(
                RuntimeConfig::from_parts(
                    CallSemantics::FunctionCall,
                    [service.clone()],
                    [],
                    [],
                    [],
                    [],
                    [],
                )
                .expect("test runtime config"),
            ))
            .expect("valid test configuration");
        let app = Arc::new(ServiceApp::new(environment, service).expect("test service"));
        app.start(MessageContext::new())
            .await
            .expect("start test service");

        let spawned = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let completed = Arc::new(AtomicBool::new(false));
        let graph_environment = app.environment().clone();
        let task_spawned = Arc::clone(&spawned);
        let task_release = Arc::clone(&release);
        let task_completed = Arc::clone(&completed);
        app.environment()
            .task_pool("workers")
            .expect("configured pool")
            .add_task(
                MessageContext::new(),
                Box::pin(async move {
                    graph_environment.spawn_parallel(async move {
                        task_spawned.notify_one();
                        task_release.notified().await;
                        task_completed.store(true, Ordering::Release);
                    });
                }),
            )
            .await
            .expect("enqueue pool task");

        let stopping_app = Arc::clone(&app);
        let stopping = tokio::spawn(async move { stopping_app.stop(MessageContext::new()).await });
        spawned.notified().await;
        assert!(!stopping.is_finished());
        release.notify_one();
        stopping
            .await
            .expect("shutdown task")
            .expect("stop service");
        assert!(completed.load(Ordering::Acquire));
    }
    #[tokio::test]
    async fn managed_clients_close_after_graph_and_request_finalizers() {
        struct ManagedClient(Arc<AtomicBool>);
        #[async_trait]
        impl Lifecycle for ManagedClient {
            async fn start(&self, _: MessageContext) -> RuntimeResult<()> {
                Ok(())
            }
            async fn stop(&self, _: MessageContext) -> RuntimeResult<()> {
                self.0.store(true, Ordering::Release);
                Ok(())
            }
        }
        struct Finalizer {
            client_closed: Arc<AtomicBool>,
            graph_finished: Arc<AtomicBool>,
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }
        #[async_trait]
        impl Lifecycle for Finalizer {
            async fn start(&self, _: MessageContext) -> RuntimeResult<()> {
                Ok(())
            }
            async fn stop(&self, _: MessageContext) -> RuntimeResult<()> {
                assert!(self.graph_finished.load(Ordering::Acquire));
                assert!(!self.client_closed.load(Ordering::Acquire));
                self.entered.notify_one();
                self.release.notified().await;
                assert!(!self.client_closed.load(Ordering::Acquire));
                Ok(())
            }
        }
        let service = ServiceConfig {
            id: 1,
            name: "query-shutdown".into(),
            shutdown_timeout: 5000,
            ..ServiceConfig::default()
        };
        let environment = RuntimeEnvironment::default();
        environment
            .publish_runtime_config(Arc::new(
                RuntimeConfig::from_parts(
                    CallSemantics::FunctionCall,
                    [service.clone()],
                    [],
                    [],
                    [],
                    [],
                    [],
                )
                .unwrap(),
            ))
            .expect("valid test configuration");
        let closed = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mut app = ServiceApp::new(environment, service).unwrap();
        app.add_managed_data_connector(Arc::new(ManagedClient(closed.clone())))
            .unwrap();
        app.add_request_drain(Arc::new(Finalizer {
            client_closed: closed.clone(),
            graph_finished: finished.clone(),
            entered: entered.clone(),
            release: release.clone(),
        }))
        .unwrap();
        let app = Arc::new(app);
        app.start_graph(MessageContext::new()).await.unwrap();
        let graph_release = Arc::new(Notify::new());
        let task_release = graph_release.clone();
        let task_closed = closed.clone();
        app.environment().spawn_parallel(async move {
            task_release.notified().await;
            assert!(!task_closed.load(Ordering::Acquire));
            finished.store(true, Ordering::Release);
        });
        let stopping_app = app.clone();
        let stopping = tokio::spawn(async move { stopping_app.stop(MessageContext::new()).await });
        graph_release.notify_one();
        entered.notified().await;
        assert!(!stopping.is_finished());
        assert!(!closed.load(Ordering::Acquire));
        release.notify_one();
        stopping.await.unwrap().unwrap();
        assert!(closed.load(Ordering::Acquire));
    }
}
