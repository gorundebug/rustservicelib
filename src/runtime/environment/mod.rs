use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicI64, Ordering},
    },
};

use arc_swap::ArcSwap;
pub mod log;
pub mod metrics;
pub mod tracing;

use async_trait::async_trait;
use futures::FutureExt;
use thiserror::Error;

use self::{
    log::{LogsEngine, StdoutLogsEngine},
    metrics::{Metrics, MetricsEngine, PrometheusMetricsEngine, TokioRuntimeMetrics},
    tracing::{NoopTracingEngine, StdoutTracingEngine, TracingEngine},
};

/// Plain call counter for the live status-page graph view, deliberately kept
/// independent of `metrics::Int64Counter` (which is optionally backed by an
/// OTel instrument). The status page needs a value it can always read back
/// synchronously; an OTel-backed counter may not maintain one. Mirrors Go's
/// `consumeStatistics` (runtime/runtime.go), which is likewise a bare
/// `atomic.Int64` kept separate from the OTel `messagesCounter`.
#[derive(Clone, Default)]
pub struct CallStatistics(Arc<AtomicI64>);

impl CallStatistics {
    pub fn inc(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Clone)]
pub struct GraphLink {
    pub from: i32,
    pub to: i32,
    pub call_semantics: CallSemantics,
    pub type_name: String,
    pub calls: CallStatistics,
}
use crate::runtime::{
    common::{ConstructionValue, MessageContext, RuntimeEndpointConsumer},
    config::{CallSemantics, RuntimeConfig, RuntimeStreamConfig, ServiceConfig},
    pool::{DelayPool, PriorityTaskPool, TaskPool},
    serde::{SerdeProvider, SerdeRegistry, StreamSerde, StubSerde, make_stream_serde},
    store::Storage,
    substream_calls::{CallingStream, SubStreamCall, SubStreamCalls, SubStreamEntry},
};

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("task pool {0:?} is not registered")]
    TaskPoolNotFound(String),
    #[error("priority task pool {0:?} is not registered")]
    PriorityTaskPoolNotFound(String),
    #[error("stream {stream:?} already has a downstream consumer")]
    ConsumerAlreadySet { stream: String },
    #[error("stream {stream:?} already has a source")]
    SourceAlreadySet { stream: String },
    #[error("stream {stream:?} has no downstream consumer")]
    ConsumerNotSet { stream: String },
    #[error("runtime resource {0:?} is already registered")]
    DuplicateResource(String),
    #[error("runtime resource {0:?} is already started")]
    ResourceAlreadyStarted(String),
    #[error("runtime resource {0:?} is stopped")]
    ResourceStopped(String),
    #[error("message context is cancelled")]
    ContextCancelled,
    #[error("duplicate key")]
    DuplicateKey,
    #[error("invalid runtime configuration: {0}")]
    InvalidConfiguration(String),
    #[error("join storage error: {0}")]
    JoinStorage(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error(transparent)]
    Metrics(#[from] metrics::MetricsError),
}

pub type RuntimeResult<T> = Result<T, RuntimeError>;

pub(crate) trait RuntimeBuildable: Send + Sync {
    fn build(&self) -> RuntimeResult<()>;
}

/// Capabilities available to business makers. Initial configuration arrives via
/// the typed maker argument; reloads use the verify/apply listener contract.
pub trait ServiceEnvironment: Send + Sync {
    /// Register a synchronous service-lifetime listener; no initial replay.
    /// VerifyConfig is pure: validate without active-state mutation, external resource
    /// creation or retained preparation. All listeners verify before any apply;
    /// any verification error/panic rejects the candidate without application.
    /// ApplyConfig receives the same immutable candidate and may repeat deterministic
    /// parsing. It has no error return and must not fail. The developer owns atomic
    /// publication within the node and resource lifetimes. No cleanup/rollback hooks
    /// or request-wide generation consistency are provided. Never silently ignore an
    /// unexpected apply failure; it is a programming contract violation.
    /// See docs/config-listener-contract.md.
    /// Example (parse_settings is pure; state is an ArcSwap):
    /// ```ignore
    /// env.register_config_listener(Arc::new(ConfigListenerFunctions {
    ///     verify: |cfg: &RuntimeConfig| parse_settings(cfg).map(|_| ()),
    ///     apply: move |cfg: &RuntimeConfig| {
    ///         state.store(Arc::new(parse_settings(cfg).expect("verified config failed parsing")));
    ///     },
    /// }));
    /// ```
    fn register_config_listener(&self, listener: Arc<dyn ConfigListener>);
    /// Declare that the function built by this maker calls a SubStream. Use the
    /// environment that the maker received: it knows the calling stream. Pass
    /// the value returned by the service accessor, next to the place that puts
    /// it into the dependencies of the function. The graph is validated when it
    /// is complete; a mistake stops the startup.
    fn register_substream_call(&self, entry: &dyn SubStreamEntry);
    fn metrics(&self) -> &Metrics;
    fn logs_engine(&self) -> &Arc<dyn LogsEngine>;
    fn tracing_engine(&self) -> &Arc<dyn TracingEngine>;
    fn tracing_enabled(&self) -> bool;
}

/// Mandatory two-phase target: docs/config-listener-contract.md.
/// Verify is pure; apply repeats deterministic parsing and publishes node state.
/// See the registration method for the mandatory contract.
pub trait ConfigListener: Send + Sync {
    fn verify_config(&self, config: &RuntimeConfig) -> RuntimeResult<()>;
    fn apply_config(&self, config: &RuntimeConfig);
}

pub struct ConfigListenerFunctions<V, A> {
    pub verify: V,
    pub apply: A,
}
impl<V, A> ConfigListener for ConfigListenerFunctions<V, A>
where
    V: Fn(&RuntimeConfig) -> RuntimeResult<()> + Send + Sync,
    A: Fn(&RuntimeConfig) + Send + Sync,
{
    fn verify_config(&self, config: &RuntimeConfig) -> RuntimeResult<()> {
        (self.verify)(config)
    }
    fn apply_config(&self, config: &RuntimeConfig) {
        (self.apply)(config)
    }
}

#[derive(Clone)]
struct ConfigListenerOwner {
    kind: String,
    id: i32,
    name: String,
}
struct ConfigListenerRegistration {
    callback: Arc<dyn ConfigListener>,
    owner: ConfigListenerOwner,
    index: usize,
    scope: metrics::MetricsScope,
    observed: Option<metrics::Int64Gauge>,
    applied: Option<metrics::Int64Gauge>,
}
impl ConfigListenerRegistration {
    fn record(&self, phase: &str, event: &str) {
        if let Ok(counter) = self.scope.counter(
            "config_listener_updates_total",
            "Configuration listener outcomes",
            [
                ("phase".to_owned(), phase.to_owned()),
                ("event".to_owned(), event.to_owned()),
            ]
            .into_iter()
            .collect(),
        ) {
            counter.inc();
        }
    }
}

#[derive(Default)]
struct ConfigListeners {
    delivery: Mutex<()>,
    state: Mutex<ConfigListenerState>,
}

#[derive(Default)]
struct ConfigListenerState {
    closed: bool,
    listeners: Vec<Arc<ConfigListenerRegistration>>,
}

#[derive(Clone)]
pub struct RuntimeEnvironment {
    config_listeners: Arc<ConfigListeners>,
    config_listener_owner: Option<ConfigListenerOwner>,
    calling_stream: Option<CallingStream>,
    substream_calls: Arc<SubStreamCalls>,
    serdes: Arc<SerdeRegistry>,
    service_id: Option<i32>,
    runtime_config: Arc<ArcSwap<RuntimeConfig>>,
    graph_links: Arc<RwLock<Vec<GraphLink>>>,
    runtime_streams: Arc<RwLock<HashSet<i32>>>,
    runtime_buildables: Arc<ConstructionValue<Vec<Weak<dyn RuntimeBuildable>>>>,
    endpoint_consumers: Arc<RwLock<HashMap<i32, Arc<dyn RuntimeEndpointConsumer>>>>,
    task_pools: Arc<RwLock<HashMap<String, Arc<TaskPool>>>>,
    priority_task_pools: Arc<RwLock<HashMap<String, Arc<PriorityTaskPool>>>>,
    storages: Arc<RwLock<Vec<Arc<dyn Storage>>>>,
    metrics: Metrics,
    metrics_engine: Arc<dyn MetricsEngine>,
    tokio_runtime_metrics: Arc<TokioRuntimeMetrics>,
    tracing_engine: Arc<dyn TracingEngine>,
    tracing_enabled: bool,
    logs_engine: Arc<dyn LogsEngine>,
    delay_pool: Arc<DelayPool>,
    parallel_tasks: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl Default for RuntimeEnvironment {
    fn default() -> Self {
        let metrics_engine = Arc::new(PrometheusMetricsEngine::new());
        Self {
            config_listeners: Arc::new(ConfigListeners::default()),
            config_listener_owner: None,
            calling_stream: None,
            substream_calls: Arc::default(),
            service_id: None,
            serdes: Arc::new(SerdeRegistry::default()),
            runtime_config: Arc::new(ArcSwap::from_pointee(RuntimeConfig::default())),
            graph_links: Arc::new(RwLock::new(Vec::new())),
            runtime_streams: Arc::new(RwLock::new(HashSet::new())),
            runtime_buildables: Arc::new(ConstructionValue::new(Vec::new())),
            endpoint_consumers: Arc::new(RwLock::new(HashMap::new())),
            task_pools: Arc::new(RwLock::new(HashMap::new())),
            priority_task_pools: Arc::new(RwLock::new(HashMap::new())),
            storages: Arc::new(RwLock::new(Vec::new())),
            metrics: metrics_engine.metrics().clone(),
            metrics_engine,
            tokio_runtime_metrics: Arc::new(TokioRuntimeMetrics::default()),
            tracing_engine: Arc::new(StdoutTracingEngine),
            tracing_enabled: true,
            logs_engine: Arc::new(StdoutLogsEngine),
            delay_pool: Arc::new(DelayPool::default()),
            parallel_tasks: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl RuntimeEnvironment {
    /// Install the service's custom/generated type resolver before building streams.
    pub fn set_serde_provider(&self, provider: SerdeProvider) -> RuntimeResult<()> {
        self.serdes.set_provider(self.service_id, provider)
    }

    pub fn get_serde<T: Send + Sync + 'static>(&self) -> RuntimeResult<Arc<dyn StreamSerde<T>>> {
        self.serdes.get::<T>(self)
    }

    /// Like Go's MakeSerde, unsupported/failed resolutions leave in-memory
    /// processing available and fail only when serialization is attempted.
    pub fn make_serde<T: Send + Sync + 'static>(&self) -> Arc<dyn StreamSerde<T>> {
        match self.get_serde::<T>() {
            Ok(serde) => serde,
            Err(error) => {
                ::tracing::error!(%error, value_type = std::any::type_name::<T>(), "serde resolution failed");
                self.serdes.cache(
                    self.service_id,
                    make_stream_serde(Arc::new(StubSerde::<T>::new())),
                )
            }
        }
    }

    pub(crate) fn spawn_parallel<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.parallel_tasks
            .lock()
            .expect("parallel task registry lock poisoned")
            .push(tokio::spawn(async move {
                if let Err(panic) = std::panic::AssertUnwindSafe(future).catch_unwind().await {
                    let message = if let Some(message) = panic.downcast_ref::<&str>() {
                        *message
                    } else if let Some(message) = panic.downcast_ref::<String>() {
                        message.as_str()
                    } else {
                        "non-string panic payload"
                    };
                    ::tracing::error!(panic = message, "panic in parallel graph callback");
                    // Like an unhandled panic in Go's RunParallel goroutine,
                    // this must terminate the process, not just a Tokio task.
                    std::process::exit(2);
                }
            }));
    }

    pub(crate) async fn drain_parallel(&self) {
        loop {
            let tasks = {
                let mut tasks = self
                    .parallel_tasks
                    .lock()
                    .expect("parallel task registry lock poisoned");
                std::mem::take(&mut *tasks)
            };
            if tasks.is_empty() {
                return;
            }
            for task in tasks {
                let _ = task.await;
            }
        }
    }

    pub fn new(default_call_semantics: CallSemantics) -> Self {
        Self::with_metrics(default_call_semantics, Metrics::default())
    }

    pub fn with_metrics(default_call_semantics: CallSemantics, metrics: Metrics) -> Self {
        let metrics_engine = Arc::new(ProvidedMetricsEngine {
            metrics: metrics.clone(),
        });
        Self {
            metrics,
            metrics_engine,
            runtime_config: Arc::new(ArcSwap::from_pointee(
                RuntimeConfig::with_default_call_semantics(default_call_semantics),
            )),
            ..Self::default()
        }
    }

    /// Disable span construction when no tracing subscriber is installed.
    /// In particular, the generated service uses this for stdout mode with
    /// SERVICELIB_NOOP_TRACING, where there is no OpenTelemetry engine to
    /// report its disabled state.
    pub fn without_tracing(mut self) -> Self {
        self.tracing_engine = Arc::new(NoopTracingEngine);
        self.tracing_enabled = false;
        self
    }

    pub fn with_telemetry(
        default_call_semantics: CallSemantics,
        metrics_engine: Arc<dyn MetricsEngine>,
        tracing_engine: Arc<dyn TracingEngine>,
        logs_engine: Arc<dyn LogsEngine>,
    ) -> Self {
        let tracing_enabled = tracing_engine.enabled();
        Self {
            metrics: metrics_engine.metrics().clone(),
            metrics_engine,
            tracing_engine,
            tracing_enabled,
            logs_engine,
            runtime_config: Arc::new(ArcSwap::from_pointee(
                RuntimeConfig::with_default_call_semantics(default_call_semantics),
            )),
            ..Self::default()
        }
    }

    pub fn for_service(&self, service_id: i32) -> Self {
        let mut environment = self.clone();
        environment.service_id = Some(service_id);
        if let Err(error) = environment.delay_pool.configure_metrics(&environment) {
            ::tracing::error!(error = %error, "failed to configure delay pool metrics");
        }
        environment
    }

    pub fn service_name(&self) -> String {
        let config = self.runtime_config();
        self.service_id
            .and_then(|id| config.service_by_id(id))
            .or_else(|| {
                let services = config.services();
                (services.len() == 1).then(|| services[0].clone())
            })
            .map(|service| service.name.clone())
            .unwrap_or_default()
    }

    pub fn service_id(&self) -> Option<i32> {
        self.service_id
    }

    pub fn service_config(&self, id: i32) -> Option<Arc<ServiceConfig>> {
        self.runtime_config().service_by_id(id)
    }

    /// See [ServiceEnvironment::register_config_listener] for the two-phase contract and example.
    pub fn register_config_listener(&self, listener: Arc<dyn ConfigListener>) {
        let mut state = self
            .config_listeners
            .state
            .lock()
            .expect("config listener lock poisoned");
        assert!(
            !state.closed,
            "config listener registered after service stop"
        );
        let owner = self
            .config_listener_owner
            .clone()
            .unwrap_or(ConfigListenerOwner {
                kind: "service".into(),
                id: self.service_id.unwrap_or(0),
                name: self.service_name(),
            });
        let index = state
            .listeners
            .iter()
            .filter(|e| e.owner.kind == owner.kind && e.owner.id == owner.id)
            .count();
        let scope = self.metrics().scope(
            "service",
            [
                ("service".into(), self.service_name()),
                ("node_kind".into(), owner.kind.clone()),
                ("node".into(), owner.name.clone()),
                ("node_id".into(), owner.id.to_string()),
                ("listener".into(), index.to_string()),
            ]
            .into_iter()
            .collect(),
        );
        let observed = scope
            .gauge(
                "config_listener_observed_generation",
                "Latest verified generation",
                Default::default(),
            )
            .ok();
        let applied = scope
            .gauge(
                "config_listener_applied_generation",
                "Last applied generation",
                Default::default(),
            )
            .ok();
        let generation = self.runtime_config().generation() as i64;
        if let Some(gauge) = &observed {
            gauge.set(generation);
        }
        if let Some(gauge) = &applied {
            gauge.set(generation);
        }
        state.listeners.push(Arc::new(ConfigListenerRegistration {
            callback: listener,
            owner,
            index,
            scope,
            observed,
            applied,
        }));
    }

    pub(crate) fn close_config_listeners(&self) {
        let _delivery = self
            .config_listeners
            .delivery
            .lock()
            .expect("config delivery lock poisoned");
        let mut state = self
            .config_listeners
            .state
            .lock()
            .expect("config listener lock poisoned");
        state.closed = true;
        state.listeners.clear();
    }

    pub fn config_listener_environment(&self, kind: &str, id: i32, name: &str) -> Self {
        let mut scoped = self.clone();
        scoped.config_listener_owner = Some(ConfigListenerOwner {
            kind: kind.into(),
            id,
            name: name.into(),
        });
        if kind == "stream" {
            scoped = scoped.with_calling_stream(id, name);
        }
        scoped
    }

    /// The stream that the maker of an endpoint function serves. Listeners
    /// belong to the endpoint, SubStream calls to the stream: several streams
    /// can share an endpoint.
    pub fn with_calling_stream(mut self, id: i32, name: &str) -> Self {
        self.calling_stream = Some(CallingStream {
            id,
            name: name.to_owned(),
        });
        self
    }

    /// See [ServiceEnvironment::register_substream_call].
    pub fn register_substream_call(&self, entry: &dyn SubStreamEntry) {
        self.substream_calls
            .register(self.calling_stream.as_ref(), entry);
    }

    pub fn substream_calls(&self) -> Vec<SubStreamCall> {
        self.substream_calls.list()
    }

    /// Validates the registered calls. Generated code calls it once, when the
    /// graph is complete.
    pub fn finish_substream_calls(&self) -> RuntimeResult<()> {
        self.substream_calls
            .finish(&self.runtime_config().streams(), &self.runtime_stream_ids())
    }

    pub fn publish_runtime_config(&self, config: Arc<RuntimeConfig>) -> RuntimeResult<()> {
        let _delivery = self
            .config_listeners
            .delivery
            .lock()
            .expect("config delivery lock poisoned");
        let listeners = {
            let state = self
                .config_listeners
                .state
                .lock()
                .expect("config listener lock poisoned");
            if state.closed {
                return Err(RuntimeError::InvalidConfiguration(
                    "reload after service stop".into(),
                ));
            }
            state.listeners.clone()
        };
        let mut rejected = false;
        for entry in &listeners {
            if let Some(gauge) = &entry.observed {
                gauge.set(config.generation() as i64);
            }
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                entry.callback.verify_config(&config)
            }));
            let failure = match result {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(("error", error.to_string())),
                Err(_) => Some(("panic", "VerifyConfig panicked".to_owned())),
            };
            if let Some((event, error)) = failure {
                rejected = true;
                entry.record("verify", event);
                ::tracing::error!(service = %self.service_name(), node = %entry.owner.name, node_id = entry.owner.id,
                    node_kind = %entry.owner.kind, listener = entry.index, generation = config.generation(), %error, "configuration rejected");
            }
        }
        if rejected {
            return Err(RuntimeError::InvalidConfiguration(
                "configuration verification rejected candidate".into(),
            ));
        }
        self.runtime_config.store(Arc::clone(&config));
        for pool in self.task_pools() {
            pool.reload_config();
        }
        for pool in self.priority_task_pools() {
            pool.reload_config();
        }
        for entry in &listeners {
            if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                entry.callback.apply_config(&config)
            })) {
                entry.record("apply", "panic");
                ::tracing::error!(node = %entry.owner.name, node_id = entry.owner.id, listener = entry.index,
                    generation = config.generation(), "ApplyConfig violated its contract");
                std::panic::resume_unwind(panic);
            }
        }
        for entry in &listeners {
            if let Some(gauge) = &entry.applied {
                gauge.set(config.generation() as i64);
            }
            entry.record("apply", "success");
        }
        Ok(())
    }

    pub fn runtime_config(&self) -> Arc<RuntimeConfig> {
        self.runtime_config.load_full()
    }

    pub fn stream_config(&self, id: i32) -> Option<Arc<RuntimeStreamConfig>> {
        self.runtime_config().stream_by_id(id)
    }

    // Definition labels only; virtual error outputs use their owner's config.
    pub(crate) fn stream_grouping(&self, id: i32) -> (String, String) {
        id.checked_abs()
            .and_then(|id| self.stream_config(id))
            .map(|config| {
                let stream = config.stream();
                (stream.pipeline.clone(), stream.component.clone())
            })
            .unwrap_or_default()
    }

    pub fn stream_name(&self, id: i32) -> String {
        self.stream_config(id)
            .map(|config| config.stream().name.clone())
            .unwrap_or_else(|| id.to_string())
    }

    pub fn streams(&self) -> Vec<(i32, String)> {
        let mut streams = self
            .runtime_config()
            .streams()
            .into_iter()
            .map(|config| {
                let stream = config.stream();
                (stream.id, stream.name.clone())
            })
            .collect::<Vec<_>>();
        streams.sort_unstable_by_key(|(id, _)| *id);
        streams
    }

    pub fn register_runtime_stream(&self, id: i32) {
        self.runtime_streams
            .write()
            .expect("runtime streams lock poisoned")
            .insert(id);
    }

    pub fn runtime_stream_ids(&self) -> HashSet<i32> {
        self.runtime_streams
            .read()
            .expect("runtime streams lock poisoned")
            .clone()
    }

    pub(crate) fn register_runtime_buildable(&self, buildable: Weak<dyn RuntimeBuildable>) {
        self.runtime_buildables
            .with_mut(|buildables| buildables.push(buildable));
    }

    pub fn build_runtime_streams(&self) -> RuntimeResult<()> {
        let buildables = self
            .runtime_buildables
            .get()
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>();
        for buildable in buildables {
            buildable.build()?;
        }
        Ok(())
    }

    pub fn register_endpoint_consumer(
        &self,
        consumer: Arc<dyn RuntimeEndpointConsumer>,
    ) -> RuntimeResult<()> {
        let id = consumer.id();
        if self
            .endpoint_consumers
            .write()
            .expect("endpoint consumers lock poisoned")
            .insert(id, consumer)
            .is_some()
        {
            return Err(RuntimeError::DuplicateResource(format!(
                "endpoint consumer {id}"
            )));
        }
        Ok(())
    }

    pub fn endpoint_consumer(&self, id: i32) -> Option<Arc<dyn RuntimeEndpointConsumer>> {
        self.endpoint_consumers
            .read()
            .expect("endpoint consumers lock poisoned")
            .get(&id)
            .cloned()
    }

    pub fn endpoint_consumers(&self) -> Vec<Arc<dyn RuntimeEndpointConsumer>> {
        self.endpoint_consumers
            .read()
            .expect("endpoint consumers lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub(crate) fn clear_endpoint_consumers(&self) {
        self.endpoint_consumers
            .write()
            .expect("endpoint consumers lock poisoned")
            .clear();
    }

    pub fn register_graph_link(
        &self,
        from: i32,
        to: i32,
        call_semantics: CallSemantics,
        type_name: String,
        calls: CallStatistics,
    ) {
        let mut links = self.graph_links.write().expect("graph links lock poisoned");
        if let Some(link) = links
            .iter_mut()
            .find(|link| link.from == from && link.to == to)
        {
            *link = GraphLink {
                from,
                to,
                call_semantics,
                type_name,
                calls,
            };
        } else {
            links.push(GraphLink {
                from,
                to,
                call_semantics,
                type_name,
                calls,
            });
        }
    }

    pub fn graph_links(&self) -> Vec<GraphLink> {
        self.graph_links
            .read()
            .expect("graph links lock poisoned")
            .clone()
    }

    pub fn call_semantics(&self, from: i32, to: i32) -> CallSemantics {
        if let Some(link) = self.runtime_config().link(from, to) {
            if link.call_semantics != CallSemantics::Inherited {
                return link.call_semantics.clone();
            }
        }
        self.service_id
            .and_then(|id| self.runtime_config().service_by_id(id))
            .map(|service| service.default_call_semantics.clone())
            .unwrap_or_else(|| self.runtime_config().default_call_semantics().clone())
    }


    pub fn register_task_pool(&self, pool: Arc<TaskPool>) -> RuntimeResult<()> {
        pool.configure_metrics(self)?;
        let name = pool.name().to_owned();
        let replaced = self
            .task_pools
            .write()
            .expect("task pools lock poisoned")
            .insert(name.clone(), pool);
        if replaced.is_some() {
            return Err(RuntimeError::DuplicateResource(name));
        }
        Ok(())
    }

    pub fn register_priority_task_pool(&self, pool: Arc<PriorityTaskPool>) -> RuntimeResult<()> {
        pool.configure_metrics(self)?;
        let name = pool.name().to_owned();
        let replaced = self
            .priority_task_pools
            .write()
            .expect("priority task pools lock poisoned")
            .insert(name.clone(), pool);
        if replaced.is_some() {
            return Err(RuntimeError::DuplicateResource(name));
        }
        Ok(())
    }

    pub fn task_pool(&self, name: &str) -> RuntimeResult<Arc<TaskPool>> {
        self.task_pools
            .read()
            .expect("task pools lock poisoned")
            .get(name)
            .cloned()
            .ok_or_else(|| RuntimeError::TaskPoolNotFound(name.to_owned()))
    }

    pub fn priority_task_pool(&self, name: &str) -> RuntimeResult<Arc<PriorityTaskPool>> {
        self.priority_task_pools
            .read()
            .expect("priority task pools lock poisoned")
            .get(name)
            .cloned()
            .ok_or_else(|| RuntimeError::PriorityTaskPoolNotFound(name.to_owned()))
    }

    pub fn delay_pool(&self) -> &Arc<DelayPool> {
        &self.delay_pool
    }

    pub fn task_pools(&self) -> Vec<Arc<TaskPool>> {
        self.task_pools
            .read()
            .expect("task pools lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub fn priority_task_pools(&self) -> Vec<Arc<PriorityTaskPool>> {
        self.priority_task_pools
            .read()
            .expect("priority task pools lock poisoned")
            .values()
            .cloned()
            .collect()
    }

    pub fn register_storage(&self, storage: Arc<dyn Storage>) {
        self.storages
            .write()
            .expect("storages lock poisoned")
            .push(storage);
    }

    pub fn storages(&self) -> Vec<Arc<dyn Storage>> {
        self.storages
            .read()
            .expect("storages lock poisoned")
            .clone()
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    pub fn metrics_engine(&self) -> &Arc<dyn MetricsEngine> {
        &self.metrics_engine
    }

    pub(crate) async fn start_runtime_metrics(&self) -> RuntimeResult<()> {
        self.tokio_runtime_metrics.start(&self.metrics).await
    }

    pub(crate) async fn stop_runtime_metrics(&self) -> RuntimeResult<()> {
        self.tokio_runtime_metrics.stop().await
    }

    pub fn tracing_engine(&self) -> &Arc<dyn TracingEngine> {
        &self.tracing_engine
    }

    pub fn tracing_enabled(&self) -> bool {
        self.tracing_enabled
    }

    pub fn logs_engine(&self) -> &Arc<dyn LogsEngine> {
        &self.logs_engine
    }
}

struct ProvidedMetricsEngine {
    metrics: Metrics,
}

#[async_trait]
impl MetricsEngine for ProvidedMetricsEngine {
    fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    async fn shutdown(&self) -> RuntimeResult<()> {
        Ok(())
    }
}

#[async_trait]
pub trait Lifecycle: Send + Sync {
    async fn start(&self, context: MessageContext) -> RuntimeResult<()>;
    async fn stop(&self, context: MessageContext) -> RuntimeResult<()>;
}

#[cfg(test)]
mod parallel_panic_contract_tests;

#[cfg(test)]
mod parallel_lifetime_contract_tests;

#[cfg(test)]
mod operator_schedule_contract_tests;

#[cfg(test)]
mod config_listener_tests;

impl ServiceEnvironment for RuntimeEnvironment {
    fn register_config_listener(&self, listener: Arc<dyn ConfigListener>) {
        RuntimeEnvironment::register_config_listener(self, listener);
    }
    fn register_substream_call(&self, entry: &dyn SubStreamEntry) {
        RuntimeEnvironment::register_substream_call(self, entry);
    }
    fn metrics(&self) -> &Metrics {
        RuntimeEnvironment::metrics(self)
    }
    fn logs_engine(&self) -> &Arc<dyn LogsEngine> {
        RuntimeEnvironment::logs_engine(self)
    }
    fn tracing_engine(&self) -> &Arc<dyn TracingEngine> {
        RuntimeEnvironment::tracing_engine(self)
    }
    fn tracing_enabled(&self) -> bool {
        RuntimeEnvironment::tracing_enabled(self)
    }
}
