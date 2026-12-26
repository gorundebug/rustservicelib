use super::checkpoint::{Assignments, CheckpointContext, Restore};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    error::Error,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use rdkafka::{
    ClientConfig, Message,
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer as KafkaConsumer},
    message::Headers,
    types::RDKafkaErrorCode,
};
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, RwLock, mpsc},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    datasource::pending::WaitingRequests,
    operators::InputStream,
    runtime::{
        common::{
            Consumer, MessageContext, Payload, RuntimeEndpointConsumer, RuntimeStream,
            STREAM_ID_HEADER, new_stream_id,
        },
        config::{
            KafkaDataConnectorConfig, KafkaEndpointConfig, RuntimeDataConnectorConfig,
            RuntimeEndpointConfig,
        },
        datasource::{DataSource, PendingRequests, StreamContext as DataSourceStreamContext},
        environment::{
            Lifecycle, RuntimeEnvironment, RuntimeError, RuntimeResult,
            metrics::{Float64Histogram, Int64Counter, Int64Gauge, Labels},
        },
        telemetry::librdkafka_statistics::LibrdkafkaStatisticsContext,
    },
};

pub const IMPLEMENTATION: &str = "rust/rdkafka";

pub type HandlerError = Box<dyn Error + Send + Sync>;
pub type HandlerResult<T = ()> = Result<T, HandlerError>;
/// Next offsets of already restored durable state, by endpoint-topic partition.
pub type CheckpointOffsets = BTreeMap<i32, i64>;
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
pub type StreamContext<T, R, E> = DataSourceStreamContext<T, R, E>;

type CommitFunction = Arc<dyn Fn() -> BoxFuture<HandlerResult> + Send + Sync>;
type MarkMessageFunction = Arc<dyn Fn(String) + Send + Sync>;

#[derive(Clone)]
pub struct ConsumerMessage {
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    commit: CommitFunction,
    mark_message: MarkMessageFunction,
    transport_metadata: HashMap<String, String>,
}

impl ConsumerMessage {
    pub fn new<F, Fut, M>(
        key: Option<Vec<u8>>,
        value: Vec<u8>,
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
        commit: F,
        mark_message: M,
    ) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
        M: Fn(String) + Send + Sync + 'static,
    {
        Self {
            key,
            value,
            topic: topic.into(),
            partition,
            offset,
            commit: Arc::new(move || Box::pin(commit())),
            mark_message: Arc::new(mark_message),
            transport_metadata: HashMap::new(),
        }
    }

    fn with_transport_metadata(mut self, metadata: HashMap<String, String>) -> Self {
        self.transport_metadata = metadata;
        self
    }

    /// Commit this record's exact next offset, not a monotonic high-water mark.
    /// Concurrent retained handles are not ordered by offset; callers must order
    /// same-partition checkpoints. Cancellation after admission may be unknown.
    /// At most 64 SDK receipt waiters per endpoint; excess fails before admission.
    pub async fn commit(&self) -> HandlerResult {
        (self.commit)().await
    }

    pub fn mark_message(&self, metadata: impl Into<String>) {
        (self.mark_message)(metadata.into());
    }
}

pub type ResultCallback<HandlerState, T, R, E> = Arc<
    dyn Fn(
            MessageContext,
            StreamContext<T, R, E>,
            Arc<AsyncMutex<HandlerState>>,
            Payload<R>,
        ) -> BoxFuture<bool>
        + Send
        + Sync,
>;

pub struct ResultContext<HandlerState, T, R, E>
where
    HandlerState: Send + 'static,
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
    HandlerState: Send + 'static,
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
            .expect("Kafka result callbacks lock poisoned");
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
            .expect("Kafka result callbacks lock poisoned")
            .take();
        // Break self-captures after result handlers retire, outside the mutex.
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
pub trait EndpointHandler<HandlerState, T, R, E>: Send + Sync
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    /// None retains broker positions; Some enables strict checkpoint restoration.
    /// Called before startup and assignments. Read available restored state;
    /// the prefix may be committed, but no later message is acknowledged.
    fn restore_checkpoint(
        &self,
        context: &MessageContext,
        stream: &StreamContext<T, R, E>,
    ) -> HandlerResult<Option<CheckpointOffsets>>;

    fn concurrency(&self, stream: &StreamContext<T, R, E>) -> usize;

    /// Transport errors have no message state. Reporting does not select retry policy.
    async fn on_error(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        error: HandlerError,
    );

    async fn begin_request(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
    ) -> Result<(MessageContext, HandlerState), HandlerError>;

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<T, R, E>,
        handler_state: Arc<AsyncMutex<HandlerState>>,
        message: ConsumerMessage,
        result_context: Arc<ResultContext<HandlerState, T, R, E>>,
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
    );
}

struct KafkaResult<HandlerState, T, R, E>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    handler_state: Arc<AsyncMutex<HandlerState>>,
    result_context: Arc<ResultContext<HandlerState, T, R, E>>,
    lifetime: RwLock<()>,
    started_at: Option<Instant>,
    span: Option<tracing::Span>,
}

struct Concurrency {
    active: AtomicUsize,
    stopped: AtomicBool,
    changed: Notify,
}

struct ActiveRequestGuard<'a>(&'a Concurrency);

impl Drop for ActiveRequestGuard<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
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

pub struct RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    input_stream: InputStream<T, R, E>,
    stream_context: StreamContext<T, R, E>,
    endpoint_name: String,
    tracing_enabled: bool,
    handler: Arc<H>,
    pending: WaitingRequests<KafkaResult<HandlerState, T, R, E>>,
    concurrency: Concurrency,
    metrics: EndpointMetrics,
}

#[async_trait]
trait KafkaInputEndpoint: Lifecycle {
    fn id(&self) -> i32;
}

pub struct RdkafkaKafkaDataSource {
    environment: RuntimeEnvironment,
    id: i32,
    name: String,
    endpoints: Mutex<Vec<Arc<dyn KafkaInputEndpoint>>>,
    state: Mutex<u8>,
    lifecycle: AsyncMutex<()>,
    active_endpoints: Mutex<Vec<Arc<dyn KafkaInputEndpoint>>>,
}

impl RdkafkaKafkaDataSource {
    fn new(environment: RuntimeEnvironment, id: i32, name: String) -> Arc<Self> {
        Arc::new(Self {
            environment,
            id,
            name,
            endpoints: Mutex::new(Vec::new()),
            state: Mutex::new(0),
            lifecycle: AsyncMutex::new(()),
            active_endpoints: Mutex::new(Vec::new()),
        })
    }

    pub fn from_config(
        environment: RuntimeEnvironment,
        config: &KafkaDataConnectorConfig,
    ) -> RuntimeResult<Arc<Self>> {
        Ok(Self::new(environment, config.id, config.name.clone()))
    }

    pub fn from_input<T, R, E>(input_stream: &InputStream<T, R, E>) -> RuntimeResult<Arc<Self>>
    where
        T: Send + Sync + 'static,
        R: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        let (_, connector) = kafka_input_configs(input_stream)?;
        Self::from_config(input_stream.stream().environment().clone(), &connector)
    }

    pub fn add_endpoint<HandlerState, T, R, E, H>(
        self: &Arc<Self>,
        input_stream: InputStream<T, R, E>,
        handler: H,
    ) -> RuntimeResult<Arc<RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>>>
    where
        HandlerState: Send + 'static,
        T: Send + Sync + 'static,
        R: Send + Sync + 'static,
        E: Send + Sync + 'static,
        H: EndpointHandler<HandlerState, T, R, E> + 'static,
    {
        let (endpoint_config, connector_config) = kafka_input_configs(&input_stream)?;
        if endpoint_config.id_data_connector != self.id {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "Kafka endpoint {:?} references connector {}, expected {}",
                endpoint_config.name, endpoint_config.id_data_connector, self.id
            )));
        }
        let state = self
            .state
            .lock()
            .expect("Kafka datasource state lock poisoned");
        if *state != 0 {
            return Err(RuntimeError::ResourceAlreadyStarted(self.name.clone()));
        }
        let mut endpoints = self
            .endpoints
            .lock()
            .expect("Kafka datasource endpoints lock poisoned");
        if endpoints
            .iter()
            .any(|current| current.id() == endpoint_config.id)
        {
            return Err(RuntimeError::DuplicateResource(endpoint_config.name));
        }
        let endpoint_consumer = make_rdkafka_kafka_endpoint_consumer(
            input_stream,
            endpoint_config.clone(),
            connector_config,
            handler,
        )?;
        let endpoint = RdkafkaKafkaEndpoint::new(
            self.environment.clone(),
            endpoint_config,
            Arc::clone(&endpoint_consumer),
        )
        .map_err(|error| RuntimeError::Transport(error.to_string()))?;
        endpoints.push(endpoint);
        drop(state);
        Ok(endpoint_consumer)
    }

    async fn create_topics(&self, endpoints: &[Arc<dyn KafkaInputEndpoint>]) -> HandlerResult {
        let runtime = self.environment.runtime_config();
        let endpoint_configs = endpoints
            .iter()
            .filter_map(|endpoint| runtime.endpoint_by_id(endpoint.id()))
            .filter_map(|endpoint| match endpoint.as_ref() {
                RuntimeEndpointConfig::Kafka(config) => Some(config.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let mut names = HashSet::new();
        let topics = endpoint_configs
            .iter()
            .filter(|config| {
                config.enabled && config.create_topic && names.insert(config.topic.clone())
            })
            .map(|config| {
                NewTopic::new(
                    &config.topic,
                    config.partitions.max(1),
                    TopicReplication::Fixed(config.replication_factor.max(1)),
                )
            })
            .collect::<Vec<_>>();
        if topics.is_empty() {
            return Ok(());
        }
        // Construct the Kafka client only when at least one enabled endpoint
        // needs topic administration. A disabled source therefore starts no
        // librdkafka transport and makes no broker connection attempt.
        let connector = runtime
            .data_connector_by_id(self.id)
            .ok_or_else(|| format!("Kafka data connector {} is not configured", self.id))?;
        let RuntimeDataConnectorConfig::Kafka(connector) = connector.as_ref() else {
            return Err(format!("data connector {:?} is not Kafka", self.name).into());
        };
        if connector.brokers.trim().is_empty() {
            return Err(format!(
                "no brokers specified for Kafka data connector {:?}",
                self.name
            )
            .into());
        }
        let admin = make_client_config(connector)?.create::<AdminClient<DefaultClientContext>>()?;
        for result in admin.create_topics(&topics, &AdminOptions::new()).await? {
            match result {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((topic, error)) => {
                    return Err(format!("create Kafka topic {topic:?} failed: {error}").into());
                }
            }
        }
        Ok(())
    }
}

fn kafka_input_configs<T, R, E>(
    input_stream: &InputStream<T, R, E>,
) -> RuntimeResult<(KafkaEndpointConfig, KafkaDataConnectorConfig)>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    let runtime = input_stream.stream().environment().runtime_config();
    let endpoint = runtime
        .endpoint_by_id(input_stream.endpoint_id())
        .ok_or_else(|| {
            RuntimeError::InvalidConfiguration(format!(
                "endpoint {} referenced by input stream {:?} is not configured",
                input_stream.endpoint_id(),
                input_stream.stream().name()
            ))
        })?;
    let RuntimeEndpointConfig::Kafka(endpoint) = endpoint.as_ref() else {
        return Err(RuntimeError::InvalidConfiguration(format!(
            "endpoint {:?} referenced by input stream {:?} is not a Kafka endpoint",
            endpoint.name(),
            input_stream.stream().name()
        )));
    };
    let connector = runtime
        .data_connector_by_id(endpoint.id_data_connector)
        .ok_or_else(|| {
            RuntimeError::InvalidConfiguration(format!(
                "data connector {} referenced by endpoint {:?} is not configured",
                endpoint.id_data_connector, endpoint.name
            ))
        })?;
    let RuntimeDataConnectorConfig::Kafka(connector) = connector.as_ref() else {
        return Err(RuntimeError::InvalidConfiguration(format!(
            "endpoint {:?} does not reference a Kafka data connector",
            endpoint.name
        )));
    };
    Ok((endpoint.clone(), connector.clone()))
}

impl DataSource for RdkafkaKafkaDataSource {
    fn id(&self) -> i32 {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl RdkafkaKafkaDataSource {
    // The lifecycle gate serializes callers. Ownership is recorded before each
    // start await so even a dropped startup future can be cleaned up by stop.
    async fn stop_active_endpoints(&self, context: &MessageContext) -> RuntimeResult<()> {
        let endpoints = self
            .active_endpoints
            .lock()
            .expect("Kafka active endpoints lock poisoned")
            .clone();
        let mut first_error = None;
        for endpoint in endpoints.iter().rev() {
            match endpoint.stop(context.clone()).await {
                Ok(()) => self
                    .active_endpoints
                    .lock()
                    .expect("Kafka active endpoints lock poisoned")
                    .retain(|active| !Arc::ptr_eq(active, endpoint)),
                Err(error) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[async_trait]
impl Lifecycle for RdkafkaKafkaDataSource {
    async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
        let _lifecycle = tokio::select! {
            biased;
            () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
            gate = self.lifecycle.lock() => gate,
        };
        {
            let mut state = self
                .state
                .lock()
                .expect("Kafka datasource state lock poisoned");
            match *state {
                0 => *state = 1,
                1 => return Err(RuntimeError::ResourceAlreadyStarted(self.name.clone())),
                _ => return Err(RuntimeError::ResourceStopped(self.name.clone())),
            }
        }
        let endpoints = self
            .endpoints
            .lock()
            .expect("Kafka datasource endpoints lock poisoned")
            .clone();
        let topics = tokio::select! {
            biased;
            () = context.cancelled() => Err(RuntimeError::ContextCancelled),
            result = self.create_topics(&endpoints) => {
                result.map_err(|error| RuntimeError::Transport(error.to_string()))
            }
        };
        if let Err(error) = topics {
            *self
                .state
                .lock()
                .expect("Kafka datasource state lock poisoned") = 0;
            return Err(error);
        }
        for endpoint in endpoints {
            self.active_endpoints
                .lock()
                .expect("Kafka active endpoints lock poisoned")
                .push(Arc::clone(&endpoint));
            if let Err(error) = endpoint.start(context.clone()).await {
                *self
                    .state
                    .lock()
                    .expect("Kafka datasource state lock poisoned") = 3;
                match self.stop_active_endpoints(&context).await {
                    Ok(()) => {
                        *self
                            .state
                            .lock()
                            .expect("Kafka datasource state lock poisoned") = 2
                    }
                    Err(cleanup_error) => tracing::warn!(
                        error = %cleanup_error,
                        "Kafka startup rollback incomplete; endpoints remain owned for stop retry"
                    ),
                }
                return Err(error);
            }
        }
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        let _lifecycle = tokio::select! {
            biased;
            gate = self.lifecycle.lock() => gate,
            () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
        };
        {
            let mut state = self
                .state
                .lock()
                .expect("Kafka datasource state lock poisoned");
            if *state == 2 {
                return Ok(());
            }
            *state = 3;
        }
        self.stop_active_endpoints(&context).await?;
        *self
            .state
            .lock()
            .expect("Kafka datasource state lock poisoned") = 2;
        Ok(())
    }
}
fn make_client_config(config: &KafkaDataConnectorConfig) -> RuntimeResult<ClientConfig> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &config.brokers);
    let protocol = match config.security_protocol {
        crate::api::KafkaSecurityProtocol::PLAINTEXT => "PLAINTEXT",
        crate::api::KafkaSecurityProtocol::SASLPLAINTEXT => "SASL_PLAINTEXT",
        crate::api::KafkaSecurityProtocol::SASLSSL => "SASL_SSL",
    };
    client_config.set("security.protocol", protocol);
    if protocol != "PLAINTEXT" {
        if config.username.is_empty() || config.password.is_empty() {
            return Err(RuntimeError::InvalidConfiguration(
                "Kafka SASL username and password must both be configured".to_owned(),
            ));
        }
        let mechanism = match config.sasl_mechanism {
            crate::api::KafkaSaslMechanism::PLAIN => "PLAIN",
            crate::api::KafkaSaslMechanism::SCRAMSHA256 => "SCRAM-SHA-256",
            crate::api::KafkaSaslMechanism::SCRAMSHA512 => "SCRAM-SHA-512",
        };
        client_config
            .set("sasl.mechanism", mechanism)
            .set("sasl.username", &config.username)
            .set("sasl.password", &config.password);
    }
    if !config.version.trim().is_empty() {
        client_config
            .set("broker.version.fallback", &config.version)
            .set("api.version.request", "false");
    }
    if config.dial_timeout > 0.0 {
        client_config.set(
            "socket.timeout.ms",
            (config.dial_timeout.ceil() as u64).to_string(),
        );
    }
    Ok(client_config)
}

struct RdkafkaKafkaEndpoint<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    environment: RuntimeEnvironment,
    endpoint_id: i32,
    connector_id: i32,
    endpoint_name: String,
    topic: String,
    consumer: Arc<AsyncMutex<Option<Arc<BaseConsumer<CheckpointContext>>>>>,
    endpoint_consumer: Arc<RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>>,
    stop: CancellationToken,
    context: AsyncMutex<Option<MessageContext>>,
    task: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<HandlerState, T, R, E, H> RdkafkaKafkaEndpoint<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    fn new(
        environment: RuntimeEnvironment,
        endpoint_config: KafkaEndpointConfig,
        endpoint_consumer: Arc<RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>>,
    ) -> HandlerResult<Arc<Self>> {
        if endpoint_config.topic.trim().is_empty() {
            return Err(format!(
                "no topic specified for Kafka endpoint {:?}",
                endpoint_config.name
            )
            .into());
        }
        Ok(Arc::new(Self {
            environment,
            endpoint_id: endpoint_config.id,
            connector_id: endpoint_config.id_data_connector,
            endpoint_name: endpoint_config.name,
            topic: endpoint_config.topic,
            consumer: Arc::new(AsyncMutex::new(None)),
            endpoint_consumer,
            stop: CancellationToken::new(),
            context: AsyncMutex::new(None),
            task: AsyncMutex::new(None),
        }))
    }
}

#[async_trait]
impl<HandlerState, T, R, E, H> Lifecycle for RdkafkaKafkaEndpoint<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
        let runtime = self.environment.runtime_config();
        let endpoint = runtime.endpoint_by_id(self.endpoint_id).ok_or_else(|| {
            RuntimeError::InvalidConfiguration(format!(
                "Kafka endpoint {} is not configured",
                self.endpoint_id
            ))
        })?;
        let RuntimeEndpointConfig::Kafka(endpoint) = endpoint.as_ref() else {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "endpoint {:?} is not Kafka",
                self.endpoint_name
            )));
        };
        if !endpoint.enabled {
            return Ok(());
        }
        if endpoint.consumer_group.trim().is_empty() {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "consumer group is not set for Kafka endpoint {:?}",
                self.endpoint_name
            )));
        }
        let connector = runtime
            .data_connector_by_id(self.connector_id)
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!(
                    "Kafka data connector {} is not configured",
                    self.connector_id
                ))
            })?;
        let RuntimeDataConnectorConfig::Kafka(connector) = connector.as_ref() else {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "data connector {} is not Kafka",
                self.connector_id
            )));
        };
        if self.stop.is_cancelled() {
            return Err(RuntimeError::ResourceStopped(self.endpoint_name.clone()));
        }
        let mut task = self.task.lock().await;
        if task.is_some() {
            return Err(RuntimeError::ResourceAlreadyStarted(
                self.endpoint_name.clone(),
            ));
        }
        let context = context.child();
        let assignments = Assignments::new();
        let commit_timeout = Duration::from_millis(if connector.dial_timeout > 0.0 {
            connector.dial_timeout.ceil() as u64
        } else {
            60_000
        });
        let checkpoint_handler = Arc::clone(&self.endpoint_consumer.handler);
        let checkpoint_stream = self.endpoint_consumer.stream_context.clone();
        let checkpoint_owner = context.clone();
        let restore: Restore = Arc::new(move || {
            checkpoint_handler.restore_checkpoint(&checkpoint_owner, &checkpoint_stream)
        });
        let mut config = make_client_config(connector)?;
        config
            .set("group.id", &endpoint.consumer_group)
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "true")
            .set("enable.auto.offset.store", "false");
        let statistics = LibrdkafkaStatisticsContext::new(self.environment.metrics(), "consumer")?;
        statistics.configure(&mut config);
        let consumer_slot = Arc::clone(&self.consumer);
        let topic = self.topic.clone();
        self.endpoint_consumer.start();
        *self.context.lock().await = Some(context.clone());
        let endpoint_consumer = Arc::clone(&self.endpoint_consumer);
        let tracing_enabled = self.environment.tracing_enabled();
        let stop = self.stop.clone();
        *task = Some(tokio::spawn(async move {
            // The service Start loop must remain free to start the source that
            // installs recovery state. A synchronous provider may wait on its
            // received cancellation context; it never occupies a Tokio worker.
            let initialize = async {
                let initial_restore = Arc::clone(&restore);
                let initial = tokio::task::spawn_blocking(move || initial_restore())
                    .await
                    .map_err(|e| RuntimeError::Transport(e.to_string()))?
                    .map_err(|e| RuntimeError::Transport(e.to_string()))?;
                if context.is_cancelled() || stop.is_cancelled() {
                    return Err(RuntimeError::ContextCancelled);
                }
                super::checkpoint::validate(&initial)
                    .map_err(|e| RuntimeError::Transport(e.to_string()))?;
                let restoring = initial.is_some();
                config.set(
                    "auto.offset.reset",
                    if restoring { "error" } else { "earliest" },
                );
                let checkpoint_context = CheckpointContext::new(
                    statistics,
                    restore,
                    restoring,
                    topic.clone(),
                    context.clone(),
                    Arc::clone(&assignments),
                );
                let native_topic = topic.clone();
                let consumer = tokio::task::spawn_blocking(move || {
                    let consumer = Arc::new(
                        config
                            .create_with_context::<_, BaseConsumer<_>>(checkpoint_context)
                            .map_err(|e| RuntimeError::Transport(e.to_string()))?,
                    );
                    consumer
                        .subscribe(&[&native_topic])
                        .map_err(|e| RuntimeError::Transport(e.to_string()))?;
                    RuntimeResult::Ok(consumer)
                })
                .await
                .map_err(|e| RuntimeError::Transport(e.to_string()))??;
                *consumer_slot.lock().await = Some(Arc::clone(&consumer));
                RuntimeResult::Ok((consumer, restoring))
            }
            .await;
            let (consumer, restoring) = match initialize {
                Ok(value) => value,
                Err(error) => {
                    if !context.is_cancelled() && !stop.is_cancelled() {
                        endpoint_consumer
                            .handler
                            .on_error(
                                context.clone(),
                                endpoint_consumer.stream_context.clone(),
                                error.to_string().into(),
                            )
                            .await;
                    }
                    context.cancel();
                    return;
                }
            };

            let mut lanes: HashMap<(String, i32, u64), mpsc::Sender<ConsumerMessage>> =
                HashMap::new();
            let mut lane_tasks = JoinSet::new();
            let mut assignment_revision = 0;
            loop {
                let native = Arc::clone(&consumer);
                let mut poll = tokio::task::spawn_blocking(move || {
                    native
                        .poll(Duration::from_millis(100))
                        .map(|value| value.map(|message| message.detach()))
                });
                let message = tokio::select! {
                    biased;
                    _ = stop.cancelled() => { let _ = poll.await; break; },
                    _ = context.cancelled() => { let _ = poll.await; break; },
                    _ = assignments.failed.cancelled() => {
                        let _ = poll.await;
                        if let Some(error) = assignments.take_error() {
                            endpoint_consumer.handler.on_error(context.clone(), endpoint_consumer.stream_context.clone(), error).await;
                        }
                        context.cancel();
                        break;
                    }
                    message = &mut poll => match message {
                        Ok(Some(Ok(message))) => message,
                        Ok(None) => continue,
                        Err(error) => { context.cancel(); tracing::error!(%error,"Kafka native poll task failed"); break; }
                        Ok(Some(Err(error))) => {
                            let checkpoint_lost = restoring && matches!(error.rdkafka_error_code(),
                                Some(RDKafkaErrorCode::OffsetOutOfRange | RDKafkaErrorCode::AutoOffsetReset));
                            tracing::warn!(error = %error, "Kafka consumer receive failed");
                            if !context.is_cancelled() && !stop.is_cancelled() {
                                endpoint_consumer.handler.on_error(
                                    context.clone(),
                                    endpoint_consumer.stream_context.clone(),
                                    Box::new(error),
                                ).await;
                            }
                            if checkpoint_lost {
                                context.cancel();
                                break;
                            }
                            continue;
                        },
                    },
                };
                let topic = message.topic().to_owned();
                let partition = message.partition();
                let offset = message.offset();
                let revision = assignments.revision();
                if revision != assignment_revision {
                    lanes.retain(|(_, partition, generation), _| {
                        assignments.current(*partition, *generation)
                    });
                    while lane_tasks.try_join_next().is_some() {}
                    assignment_revision = revision;
                }
                let Some((generation, partition_context)) = assignments.get(partition) else {
                    continue;
                };
                if partition_context.is_cancelled() {
                    continue;
                }
                let key = message.key().map(ToOwned::to_owned);
                let value = message.payload().unwrap_or_default().to_vec();
                let transport_metadata = message
                    .headers()
                    .map(|headers| {
                        headers
                            .iter()
                            .filter_map(|header| {
                                if !tracing_enabled
                                    && !header.key.eq_ignore_ascii_case("x-stream-id")
                                {
                                    return None;
                                }
                                let key = header.key.to_ascii_lowercase();
                                matches!(
                                    key.as_str(),
                                    "x-stream-id"
                                        | "x-trace"
                                        | "traceparent"
                                        | "tracestate"
                                        | "baggage"
                                )
                                .then(|| {
                                    header
                                        .value
                                        .and_then(|value| std::str::from_utf8(value).ok())
                                        .map(|value| (key, value.to_owned()))
                                })
                                .flatten()
                            })
                            .collect::<HashMap<_, _>>()
                    })
                    .unwrap_or_default();

                let commit_consumer = Arc::downgrade(&consumer);
                let commit_topic = topic.clone();
                let commit_assignments = Arc::clone(&assignments);
                let commit_context = partition_context.clone();
                let commit = move || {
                    let consumer = commit_consumer.clone();
                    let assignments = Arc::clone(&commit_assignments);
                    let topic = commit_topic.clone();
                    let context = commit_context.clone();
                    async move {
                        let consumer = consumer
                            .upgrade()
                            .ok_or("Kafka consumer stopped before commit")?;
                        super::commit::commit(
                            consumer,
                            assignments,
                            topic,
                            partition,
                            generation,
                            offset,
                            context,
                            commit_timeout,
                        )
                        .await
                    }
                };
                let mark_consumer = Arc::downgrade(&consumer);
                let mark_topic = topic.clone();
                let mark_assignments = Arc::clone(&assignments);
                let mark_message = move |_metadata: String| {
                    let Some(consumer) = mark_consumer.upgrade() else {
                        return;
                    };
                    let _ = mark_assignments.acknowledge(partition, generation, || {
                        consumer.store_offset(&mark_topic, partition, offset + 1)?;
                        Ok(())
                    });
                };
                let lane_key = (topic.clone(), partition, generation);
                let sender = lanes.entry(lane_key).or_insert_with(|| {
                    // Sarama invokes ConsumeClaim sequentially for each partition
                    // while different claims run concurrently. A dedicated lane
                    // preserves that same ordering with rdkafka's combined stream.
                    let (sender, mut receiver) = mpsc::channel(256);
                    let endpoint_consumer = Arc::clone(&endpoint_consumer);
                    let context = partition_context.clone();
                    let native = Arc::clone(&consumer);
                    let lane_assignments = Arc::clone(&assignments);
                    let lane_topic = topic.clone();
                    lane_tasks.spawn(async move {
                        loop {
                            let message = tokio::select! {
                                biased;
                                _ = context.cancelled() => break,
                                message = receiver.recv() => match message { Some(message) => message, None => break },
                            };
                            if let Err(error) = endpoint_consumer
                                .endpoint_request_outcome(context.clone(), message)
                                .await
                            {
                                // Never let a later cumulative commit cover failed work.
                                // Pause only this generation; a future assignment owns recovery.
                                let pause = lane_assignments.retire_partition(partition, generation, || {
                                    let mut partitions = rdkafka::TopicPartitionList::new();
                                    partitions.add_partition(&lane_topic, partition);
                                    native.pause(&partitions)?;
                                    Ok(())
                                });
                                tracing::error!(%error, partition, "Kafka partition stopped after request failure");
                                if let Err(error) = pause {
                                    tracing::error!(%error, partition, "Kafka failed partition pause failed; admission remains fenced");
                                }
                                break;
                            }
                        }
                    });
                    sender
                });
                let message = ConsumerMessage::new(
                    key,
                    value,
                    topic,
                    partition,
                    offset,
                    commit,
                    mark_message,
                )
                .with_transport_metadata(transport_metadata);
                tokio::select! {
                    result = sender.send(message) => {
                        if result.is_err() && !partition_context.is_cancelled() {
                            break;
                        }
                    }
                    _ = partition_context.cancelled() => continue,
                    _ = stop.cancelled() => break,
                    _ = context.cancelled() => break,
                }
            }
            context.cancel();
            lanes.clear();
            while lane_tasks.join_next().await.is_some() {}
            // Do not leave admitted native commit waiters or group-close polling
            // behind a successful Stop. The public Stop still bounds its wait
            // and retains this task for a subsequent join on caller cancellation.
            let _commits = assignments
                .commits
                .clone()
                .acquire_many_owned(super::commit::MAX_COMMITS)
                .await;
            let _ = tokio::task::spawn_blocking(move || {
                if !consumer.closed() && consumer.close_queue().is_ok() {
                    while !consumer.closed() {
                        consumer.poll(Duration::from_millis(100));
                    }
                }
            })
            .await;
        }));
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        self.endpoint_consumer.stop();
        self.stop.cancel();
        // Never take the handle before joining: cancelling this wait must not
        // detach an accepted handler or make a subsequent stop report success.
        let mut task = tokio::select! {
            biased;
            task = self.task.lock() => task,
            () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
        };
        if let Some(lifecycle_context) = self.context.lock().await.as_ref() {
            lifecycle_context.cancel();
        }
        if let Some(handle) = task.as_mut() {
            let result = tokio::select! {
                biased;
                result = handle => result,
                () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
            };
            *task = None;
            result.map_err(|error| RuntimeError::Transport(error.to_string()))?;
        }
        *self.context.lock().await = None;
        if let Some(consumer) = self.consumer.lock().await.take() {
            tokio::task::spawn_blocking(move || drop(consumer))
                .await
                .map_err(|e| RuntimeError::Transport(e.to_string()))?;
        }
        Ok(())
    }
}

#[async_trait]
impl<HandlerState, T, R, E, H> KafkaInputEndpoint for RdkafkaKafkaEndpoint<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    fn id(&self) -> i32 {
        self.endpoint_id
    }
}

impl<HandlerState, T, R, E, H> RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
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

    pub fn start(&self) {
        self.concurrency.stopped.store(false, Ordering::Release);
        self.concurrency.changed.notify_waiters();
    }

    pub fn stop(&self) {
        self.concurrency.stopped.store(true, Ordering::Release);
        self.concurrency.changed.notify_waiters();
    }

    pub async fn endpoint_request(&self, context: MessageContext, message: ConsumerMessage) {
        let _ = self.endpoint_request_outcome(context, message).await;
    }

    async fn endpoint_request_outcome(
        &self,
        context: MessageContext,
        message: ConsumerMessage,
    ) -> HandlerResult {
        if !self.acquire_concurrency().await {
            return Err("Kafka source stopped before request admission".into());
        }
        let _active_request = ActiveRequestGuard(&self.concurrency);

        let tracing_enabled = self.tracing_enabled;
        let context = if tracing_enabled {
            let mut metadata = context.metadata().clone();
            metadata.extend(message.transport_metadata.clone());
            context.with_metadata(metadata)
        } else if let Some(stream_id) = message.transport_metadata.get(STREAM_ID_HEADER) {
            context.with_stream_id(stream_id.clone())
        } else {
            context
        };
        let context = crate::runtime::datasource::apply_endpoint_tracing(
            context,
            self.input_stream.stream().environment(),
            self.input_stream.endpoint_id(),
        );
        let span = if tracing_enabled && context.sampling_enabled() {
            let (stream_name, pipeline_name, component_name) =
                self.input_stream.stream().tracing_labels();
            let span = tracing::info_span!(
                "kafka.input",
                stream = stream_name,
                pipeline = pipeline_name,
                component = component_name,
                endpoint = self.endpoint_name.as_str(),
                stream_id = tracing::field::Empty,
                has_result = tracing::field::Empty,
                error = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
                otel.status_message = tracing::field::Empty,
            );
            if !span.is_disabled() {
                let _ = span.set_parent(context.open_telemetry_context().clone());
            }
            (!span.is_disabled()).then_some(span)
        } else {
            None
        };
        let context = if let Some(span) = span.as_ref() {
            context.with_span_context(span)
        } else {
            context
        };
        let (context, handler_state) = match crate::runtime::common::instrument_if_present!(
            self.handler
                .begin_request(context, self.stream_context.clone()),
            span.clone(),
        ) {
            Ok(result) => {
                if let Some(trace_span) = span.as_ref() {
                    crate::runtime::common::event_if_enabled!(
                        trace_span,
                        || tracing::event!(name: "begin_request", parent: trace_span, tracing::Level::INFO, {})
                    );
                }
                result
            }
            Err(error) => {
                crate::runtime::telemetry::record_error_if_present!(span.as_ref(), &error);
                if let Some(trace_span) = span.as_ref() {
                    crate::runtime::common::event_if_enabled!(
                        trace_span,
                        || tracing::event!(name: "begin_request.error", parent: trace_span, tracing::Level::ERROR,
                            error = %error,
                            "Kafka source begin request failed"
                        )
                    );
                }
                if self.metrics.request_duration.is_enabled() {
                    self.metrics.begin_request_failed.inc();
                }
                return Err(error);
            }
        };
        let context = if context.stream_id().is_some() {
            context
        } else {
            context.with_stream_id(new_stream_id())
        };
        let stream_id = context.stream_id().unwrap().to_owned();
        crate::runtime::telemetry::record_if_present!(
            span.as_ref(),
            "stream_id",
            stream_id.as_str()
        );
        let handler_state = Arc::new(AsyncMutex::new(handler_state));
        let has_result = self.input_stream.result_stream().is_some();
        crate::runtime::telemetry::record_if_present!(span.as_ref(), "has_result", has_result);
        let result_context = Arc::new(ResultContext::new(span.clone()));
        let kafka_result = Arc::new(KafkaResult {
            handler_state: Arc::clone(&handler_state),
            result_context: Arc::clone(&result_context),
            lifetime: RwLock::new(()),
            started_at: self
                .metrics
                .request_duration
                .is_enabled()
                .then(Instant::now),
            span: span.clone(),
        });

        if kafka_result.started_at.is_some() {
            self.metrics.active_requests.inc();
        }
        let context = if has_result {
            self.metrics.pending_requests.add(&stream_id);
            self.pending.bind(context, &stream_id, &kafka_result)
        } else {
            context
        };

        let mut result = crate::runtime::common::instrument_if_present!(
            self.handler.consume_message(
                context.clone(),
                self.stream_context.clone(),
                Arc::clone(&handler_state),
                message,
                Arc::clone(&result_context),
            ),
            span.clone(),
        );
        match &result {
            Ok(()) => {
                if let Some(trace_span) = span.as_ref() {
                    crate::runtime::common::event_if_enabled!(
                        trace_span,
                        || tracing::event!(name: "consume_message", parent: trace_span, tracing::Level::INFO, {})
                    );
                }
            }
            Err(error) => {
                crate::runtime::telemetry::record_error_if_present!(span.as_ref(), error);
                if let Some(trace_span) = span.as_ref() {
                    crate::runtime::common::event_if_enabled!(
                        trace_span,
                        || tracing::event!(name: "consume_message.error", parent: trace_span, tracing::Level::ERROR,
                            error = %error,
                            "Kafka source handler failed"
                        )
                    );
                }
            }
        }

        if result.is_ok() && !has_result && context.is_cancelled() {
            result = Err("Kafka message context cancelled".into());
        }
        let mut result_wait_cancelled = false;
        if result.is_ok() && has_result {
            tokio::select! {
                _ = result_context.done.cancelled() => {
                    if let Some(trace_span) = span.as_ref() {
                        crate::runtime::common::event_if_enabled!(
                            trace_span,
                            || tracing::event!(name: "done_received", parent: trace_span, tracing::Level::INFO, {})
                        );
                    }
                }
                _ = context.cancelled() => {
                    result_wait_cancelled = true;
                    result = Err("Kafka message context cancelled".into());
                }
            }
        }

        let _lifetime = if has_result {
            self.metrics.pending_requests.remove(&stream_id);
            self.pending.remove(&stream_id, &kafka_result);
            Some(kafka_result.lifetime.write().await)
        } else {
            None
        };
        if result_wait_cancelled && result_context.done.is_cancelled() {
            result = Ok(());
            if let Some(trace_span) = span.as_ref() {
                crate::runtime::common::event_if_enabled!(
                    trace_span,
                    || tracing::event!(name: "done_received", parent: trace_span, tracing::Level::INFO, {})
                );
            }
        } else if result_wait_cancelled {
            crate::runtime::telemetry::record_error_if_present!(
                span.as_ref(),
                "Kafka message context cancelled"
            );
            if let Some(trace_span) = span.as_ref() {
                crate::runtime::common::event_if_enabled!(
                    trace_span,
                    || tracing::event!(name: "context_cancelled", parent: trace_span, tracing::Level::ERROR,
                        error = "Kafka message context cancelled"
                    )
                );
            }
        }
        result_context.close();
        crate::runtime::common::instrument_if_present!(
            self.handler
                .end_request(context, self.stream_context.clone(), &result, handler_state),
            span.clone(),
        );
        if let Some(started_at) = kafka_result.started_at {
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
        result
    }

    async fn consume_result(&self, context: MessageContext, value: Payload<R>) {
        if context.stream_id().is_none() {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.missing_stream_id.inc();
            }
            return;
        }
        let Some(result) = self.pending.find(&context, &self.endpoint_name) else {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.late_result.inc();
            }
            return;
        };
        let _lifetime = result.lifetime.read().await;
        if !self
            .pending
            .find(&context, &self.endpoint_name)
            .is_some_and(|current| Arc::ptr_eq(&current, &result))
        {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.late_result.inc();
            }
            if let Some(span) = result.span.as_ref() {
                crate::runtime::common::event_if_enabled!(
                    span,
                    || tracing::event!(name: "late_result", parent: span, tracing::Level::WARN, {})
                );
            }
            return;
        }
        let message_id = crate::runtime::common::instrument_if_present!(
            self.handler.get_message_id(
                &context,
                &self.stream_context,
                Arc::clone(&result.handler_state),
                &value,
            ),
            result.span.clone(),
        );
        let callback = result
            .result_context
            .callbacks
            .lock()
            .expect("Kafka result callbacks lock poisoned")
            .as_ref()
            .and_then(|callbacks| callbacks.get(&message_id))
            .cloned();
        let Some(callback) = callback else {
            if self.metrics.request_duration.is_enabled() {
                self.metrics.unknown_message_id.inc();
            }
            if let Some(span) = result.span.as_ref() {
                crate::runtime::common::event_if_enabled!(
                    span,
                    || tracing::event!(name: "unknown_message_id", parent: span, tracing::Level::WARN,
                        message_id
                    )
                );
            }
            return;
        };
        if crate::runtime::common::instrument_if_present!(
            callback(
                context,
                self.stream_context.clone(),
                Arc::clone(&result.handler_state),
                value,
            ),
            result.span.clone(),
        ) {
            let removed = result
                .result_context
                .callbacks
                .lock()
                .expect("Kafka result callbacks lock poisoned")
                .as_mut()
                .and_then(|callbacks| callbacks.remove(&message_id));
            if removed.is_none() {
                if self.metrics.request_duration.is_enabled() {
                    self.metrics.duplicate_message_id.inc();
                }
                if let Some(span) = result.span.as_ref() {
                    crate::runtime::common::event_if_enabled!(
                        span,
                        || tracing::event!(name: "duplicate_message_id", parent: span, tracing::Level::WARN,
                            message_id
                        )
                    );
                }
            }
        }
        if let Some(span) = result.span.as_ref() {
            crate::runtime::common::event_if_enabled!(
                span,
                || tracing::event!(name: "result_consumed", parent: span, tracing::Level::INFO,
                    message_id
                )
            );
        }
    }
}

pub fn make_rdkafka_kafka_endpoint_consumer<HandlerState, T, R, E, H>(
    input_stream: InputStream<T, R, E>,
    endpoint_config: KafkaEndpointConfig,
    data_connector_config: KafkaDataConnectorConfig,
    handler: H,
) -> RuntimeResult<Arc<RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>>>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    let labels = [
        ("connector".to_owned(), data_connector_config.name),
        ("endpoint".to_owned(), endpoint_config.name.clone()),
        ("protocol".to_owned(), String::new()),
    ]
    .into_iter()
    .collect::<BTreeMap<_, _>>();
    let scope = input_stream
        .stream()
        .environment()
        .metrics()
        .scope("datasource_endpoint", labels);
    let endpoint_consumer = Arc::new(RdkafkaKafkaTypedEndpointConsumer {
        stream_context: StreamContext::new(input_stream.clone()),
        input_stream: input_stream.clone(),
        endpoint_name: endpoint_config.name,
        tracing_enabled: input_stream.stream().environment().tracing_enabled(),
        handler: Arc::new(handler),
        pending: WaitingRequests::new(),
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
    if input_stream.result_stream().is_some() {
        input_stream.set_result_consumer(Arc::new(ResultConsumer {
            endpoint_consumer: Arc::downgrade(&endpoint_consumer),
        }));
    }
    input_stream
        .stream()
        .environment()
        .register_endpoint_consumer(endpoint_consumer.clone())?;
    Ok(endpoint_consumer)
}

impl<HandlerState, T, R, E, H> RuntimeEndpointConsumer
    for RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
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

struct ResultConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    endpoint_consumer: Weak<RdkafkaKafkaTypedEndpointConsumer<HandlerState, T, R, E, H>>,
}

impl<HandlerState, T, R, E, H> Consumer<R> for ResultConsumer<HandlerState, T, R, E, H>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, T, R, E> + 'static,
{
    async fn consume(&self, context: MessageContext, value: Payload<R>) {
        if let Some(endpoint_consumer) = self.endpoint_consumer.upgrade() {
            endpoint_consumer.consume_result(context, value).await;
        }
    }
}

#[cfg(test)]
#[path = "rdkafka_lifecycle_tests.rs"]
mod lifecycle_tests;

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
