pub mod properties;
pub use properties::{Properties, PropertyError, PropertyValue};

use serde::{Deserialize, Serialize};

use crate::api;
pub use crate::api::JoinType;

mod query;
pub use query::{
    PostgreSQLQueryOperation, PostgreSQLSQLxDataConnectorConfig, QueryEndpointConfig,
    S3AWSDataConnectorConfig, S3QueryEndpointConfig, S3QueryOperation, StatementOperation,
    TransactionIsolationLevel,
};

mod loader;
pub(crate) mod nats;
pub use nats::{NatsDataConnectorConfig, NatsEndpointConfig};
mod join_storage;
mod runtime;
pub use join_storage::{
    AerospikeJoinStorageConfig, HashMapJoinStorageConfig, JoinStorageGroup,
    RocksDBJoinStorageConfig,
};

pub use loader::{Config, ConfigLoader};
pub use runtime::RuntimeConfig;

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer, ser::Error as _};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let millis = u64::try_from(duration.as_millis())
            .map_err(|_| S::Error::custom("duration exceeds the millisecond config range"))?;
        serializer.serialize_u64(millis)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(millis))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceConfig {
    pub id: i32,
    pub name: String,
    pub programming_language: api::ProgrammingLanguage,
    pub module_path: String,
    pub default_call_semantics: CallSemantics,
    pub http_host: String,
    pub http_port: u16,
    pub metrics_handler: String,
    pub status_handler: String,
    pub startup_handler: String,
    pub readiness_handler: String,
    pub liveness_handler: String,
    pub kubernetes_workload_type: api::KubernetesWorkloadType,
    pub grpc_host: String,
    pub grpc_port: u16,
    pub default_grpc_timeout: i64,
    pub color: String,
    pub log_level: api::LogLevel,
    pub environment: String,
    pub shutdown_timeout: i64,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolConfig {
    pub name: String,
    pub executors_count: usize,
    #[serde(default)]
    pub queue_capacity: usize,
    #[serde(default, flatten)]
    pub properties: Properties,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            id: 0,
            name: String::new(),
            programming_language: api::ProgrammingLanguage::Rust,
            module_path: String::new(),
            default_call_semantics: CallSemantics::FunctionCall,
            http_host: "0.0.0.0".to_owned(),
            http_port: 8080,
            metrics_handler: "metrics".to_owned(),
            status_handler: "status".to_owned(),
            startup_handler: "health/startup".to_owned(),
            readiness_handler: "health/ready".to_owned(),
            liveness_handler: "health/live".to_owned(),
            kubernetes_workload_type: api::KubernetesWorkloadType::Deployment,
            grpc_host: "0.0.0.0".to_owned(),
            grpc_port: 9090,
            default_grpc_timeout: 5_000,
            color: String::new(),
            log_level: api::LogLevel::Undefined,
            environment: String::new(),
            shutdown_timeout: 30_000,
            properties: Properties::default(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModuleConfig {
    pub name: String,
    pub path: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TypeConfig {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: api::DataType,
    #[serde(default)]
    pub type_definition: String,
    #[serde(default)]
    pub type_import: String,
    #[serde(default)]
    pub value_type: String,
    #[serde(default)]
    pub key_type: String,
    #[serde(default)]
    pub package: String,
    #[serde(default)]
    pub module: String,
    pub definition_format: api::TypeDefinitionFormat,
    #[serde(default)]
    pub public_type: bool,
    #[serde(default)]
    pub transfer_by_value: bool,
    #[serde(default)]
    pub use_alias: bool,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HttpDataConnectorConfig {
    pub id: i32,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub address: String,
    pub use_dedicated_listener: bool,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HttpEndpointConfig {
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    pub http_method_type: api::HTTPMethodType,
    pub path: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GrpcDataConnectorConfig {
    pub id: i32,
    pub name: String,
    pub address: String,
    #[serde(default = "default_connections_count")]
    pub connections_count: usize,
    #[serde(default, flatten)]
    pub properties: Properties,
}

fn default_connections_count() -> usize {
    1
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GrpcEndpointConfig {
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    pub grpc_method_type: api::GrpcMethodType,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaDataConnectorConfig {
    pub id: i32,
    pub name: String,
    pub brokers: String,
    pub version: String,
    pub dial_timeout: f32,
    pub use_partitioner: bool,
    pub r#async: bool,
    #[serde(default = "default_kafka_security_protocol")]
    pub security_protocol: api::KafkaSecurityProtocol,
    #[serde(default = "default_kafka_sasl_mechanism")]
    pub sasl_mechanism: api::KafkaSaslMechanism,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

fn default_kafka_security_protocol() -> api::KafkaSecurityProtocol {
    api::KafkaSecurityProtocol::PLAINTEXT
}

fn default_kafka_sasl_mechanism() -> api::KafkaSaslMechanism {
    api::KafkaSaslMechanism::PLAIN
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KafkaEndpointConfig {
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    #[serde(default)]
    pub enabled: bool,
    pub create_topic: bool,
    pub topic: String,
    pub partitions: i32,
    pub consumer_group: String,
    pub replication_factor: i32,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CronDataConnectorConfig {
    pub id: i32,
    pub name: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemporalDataConnectorConfig {
    pub id: i32,
    pub name: String,
    pub address: String,
    pub namespace: String,
    #[serde(default)]
    pub identity: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CronEndpointConfig {
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    #[serde(default)]
    pub enabled: bool,
    pub schedule: String,
    #[serde(default = "default_schedule_timezone")]
    pub timezone: String,
    #[serde(default = "default_overlap_policy")]
    pub overlap_policy: api::ScheduleOverlapPolicy,
    #[serde(default = "default_missed_run_policy")]
    pub missed_run_policy: api::ScheduleMissedRunPolicy,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemporalEndpointConfig {
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    #[serde(default)]
    pub enabled: bool,
    pub task_queue: String,
    #[serde(default)]
    pub schedule: String,
    #[serde(default)]
    pub schedule_id: String,
    #[serde(default = "default_schedule_timezone")]
    pub timezone: String,
    #[serde(default = "default_overlap_policy")]
    pub overlap_policy: api::ScheduleOverlapPolicy,
    #[serde(default = "default_missed_run_policy")]
    pub missed_run_policy: api::ScheduleMissedRunPolicy,
    #[serde(default)]
    pub workflow_execution_timeout: i64,
    pub activity_start_to_close_timeout: i64,
    #[serde(default)]
    pub activity_heartbeat_timeout: i64,
    pub maximum_attempts: i32,
    #[serde(default)]
    pub max_concurrent_activities: usize,
    #[serde(default)]
    pub max_concurrent_workflow_tasks: usize,
    #[serde(default, flatten)]
    pub properties: Properties,
}

fn default_schedule_timezone() -> String {
    "UTC".to_owned()
}

fn default_overlap_policy() -> api::ScheduleOverlapPolicy {
    api::ScheduleOverlapPolicy::Skip
}

fn default_missed_run_policy() -> api::ScheduleMissedRunPolicy {
    api::ScheduleMissedRunPolicy::Skip
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CustomDataConnectorConfig {
    pub id: i32,
    pub name: String,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CustomEndpointConfig {
    #[serde(default)]
    pub enabled: bool,
    pub id: i32,
    pub name: String,
    pub id_data_connector: i32,
    #[serde(default)]
    pub tracing_enabled: bool,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RuntimeDataConnectorConfig {
    Http(HttpDataConnectorConfig),
    Grpc(GrpcDataConnectorConfig),
    Kafka(KafkaDataConnectorConfig),
    Nats(NatsDataConnectorConfig),
    Cron(CronDataConnectorConfig),
    Temporal(TemporalDataConnectorConfig),
    Custom(CustomDataConnectorConfig),
    PostgreSQLSQLx(PostgreSQLSQLxDataConnectorConfig),
    S3AWS(S3AWSDataConnectorConfig),
}

impl RuntimeDataConnectorConfig {
    pub fn properties(&self) -> &Properties {
        match self {
            Self::Http(config) => &config.properties,
            Self::Grpc(config) => &config.properties,
            Self::Kafka(config) => &config.properties,
            Self::Nats(config) => &config.properties,
            Self::Cron(config) => &config.properties,
            Self::Temporal(config) => &config.properties,
            Self::Custom(config) => &config.properties,
            Self::PostgreSQLSQLx(config) => &config.properties,
            Self::S3AWS(config) => &config.properties,
        }
    }
    pub fn set_properties_from(&mut self, values: &Properties) {
        match self {
            Self::Http(config) => config.set_properties_from(values),
            Self::Grpc(config) => config.set_properties_from(values),
            Self::Kafka(config) => config.set_properties_from(values),
            Self::Nats(config) => config.set_properties_from(values),
            Self::Cron(config) => config.set_properties_from(values),
            Self::Temporal(config) => config.set_properties_from(values),
            Self::Custom(config) => config.set_properties_from(values),
            Self::PostgreSQLSQLx(config) => config.set_properties_from(values),
            Self::S3AWS(config) => config.set_properties_from(values),
        }
    }

    pub fn id(&self) -> i32 {
        match self {
            Self::Http(config) => config.id,
            Self::Grpc(config) => config.id,
            Self::Kafka(config) => config.id,
            Self::Nats(config) => config.id,
            Self::Cron(config) => config.id,
            Self::Temporal(config) => config.id,
            Self::Custom(config) => config.id,
            Self::PostgreSQLSQLx(config) => config.id,
            Self::S3AWS(config) => config.id,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Http(config) => &config.name,
            Self::Grpc(config) => &config.name,
            Self::Kafka(config) => &config.name,
            Self::Nats(config) => &config.name,
            Self::Cron(config) => &config.name,
            Self::Temporal(config) => &config.name,
            Self::Custom(config) => &config.name,
            Self::PostgreSQLSQLx(config) => &config.name,
            Self::S3AWS(config) => &config.name,
        }
    }

    pub fn connector_type(&self) -> api::DataConnectorType {
        match self {
            Self::Http(_) => api::DataConnectorType::HTTP,
            Self::Grpc(_) => api::DataConnectorType::GRPC,
            Self::Kafka(_) => api::DataConnectorType::Kafka,
            Self::Nats(config) => config.kind,
            Self::Cron(_) => api::DataConnectorType::Cron,
            Self::Temporal(_) => api::DataConnectorType::Temporal,
            Self::Custom(_) => api::DataConnectorType::Custom,
            Self::PostgreSQLSQLx(_) => api::DataConnectorType::PostgreSQLSQLx,
            Self::S3AWS(_) => api::DataConnectorType::S3AWS,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RuntimeEndpointConfig {
    Http(HttpEndpointConfig),
    Grpc(GrpcEndpointConfig),
    Kafka(KafkaEndpointConfig),
    Nats(NatsEndpointConfig),
    Cron(CronEndpointConfig),
    Temporal(TemporalEndpointConfig),
    Custom(CustomEndpointConfig),
    Query(QueryEndpointConfig),
    S3Query(S3QueryEndpointConfig),
}

impl RuntimeEndpointConfig {
    pub fn properties(&self) -> &Properties {
        match self {
            Self::Http(config) => &config.properties,
            Self::Grpc(config) => &config.properties,
            Self::Kafka(config) => &config.properties,
            Self::Nats(config) => &config.properties,
            Self::Cron(config) => &config.properties,
            Self::Temporal(config) => &config.properties,
            Self::Custom(config) => &config.properties,
            Self::Query(config) => &config.properties,
            Self::S3Query(config) => &config.properties,
        }
    }
    pub fn set_properties_from(&mut self, values: &Properties) {
        match self {
            Self::Http(config) => config.set_properties_from(values),
            Self::Grpc(config) => config.set_properties_from(values),
            Self::Kafka(config) => config.set_properties_from(values),
            Self::Nats(config) => config.set_properties_from(values),
            Self::Cron(config) => config.set_properties_from(values),
            Self::Temporal(config) => config.set_properties_from(values),
            Self::Custom(config) => config.set_properties_from(values),
            Self::Query(config) => config.set_properties_from(values),
            Self::S3Query(config) => config.set_properties_from(values),
        }
    }

    pub fn id(&self) -> i32 {
        match self {
            Self::Http(config) => config.id,
            Self::Grpc(config) => config.id,
            Self::Kafka(config) => config.id,
            Self::Nats(config) => config.id,
            Self::Cron(config) => config.id,
            Self::Temporal(config) => config.id,
            Self::Custom(config) => config.id,
            Self::Query(config) => config.id,
            Self::S3Query(config) => config.id,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Http(config) => &config.name,
            Self::Grpc(config) => &config.name,
            Self::Kafka(config) => &config.name,
            Self::Nats(config) => &config.name,
            Self::Cron(config) => &config.name,
            Self::Temporal(config) => &config.name,
            Self::Custom(config) => &config.name,
            Self::Query(config) => &config.name,
            Self::S3Query(config) => &config.name,
        }
    }

    pub fn data_connector_id(&self) -> i32 {
        match self {
            Self::Http(config) => config.id_data_connector,
            Self::Grpc(config) => config.id_data_connector,
            Self::Kafka(config) => config.id_data_connector,
            Self::Nats(config) => config.id_data_connector,
            Self::Cron(config) => config.id_data_connector,
            Self::Temporal(config) => config.id_data_connector,
            Self::Custom(config) => config.id_data_connector,
            Self::Query(config) => config.id_data_connector,
            Self::S3Query(config) => config.id_data_connector,
        }
    }

    pub fn connector_type(&self) -> api::DataConnectorType {
        match self {
            Self::Http(_) => api::DataConnectorType::HTTP,
            Self::Grpc(_) => api::DataConnectorType::GRPC,
            Self::Kafka(_) => api::DataConnectorType::Kafka,
            Self::Nats(config) => config.kind,
            Self::Cron(_) => api::DataConnectorType::Cron,
            Self::Temporal(_) => api::DataConnectorType::Temporal,
            Self::Custom(_) => api::DataConnectorType::Custom,
            Self::Query(_) => api::DataConnectorType::PostgreSQLSQLx,
            Self::S3Query(_) => api::DataConnectorType::S3AWS,
        }
    }

    pub fn tracing_enabled(&self) -> bool {
        match self {
            Self::Http(config) => config.tracing_enabled,
            Self::Grpc(config) => config.tracing_enabled,
            Self::Kafka(config) => config.tracing_enabled,
            Self::Nats(config) => config.tracing_enabled,
            Self::Cron(config) => config.tracing_enabled,
            Self::Temporal(config) => config.tracing_enabled,
            Self::Custom(config) => config.tracing_enabled,
            Self::Query(config) => config.tracing_enabled,
            Self::S3Query(config) => config.tracing_enabled,
        }
    }
}

impl From<HttpDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: HttpDataConnectorConfig) -> Self {
        Self::Http(config)
    }
}

impl From<GrpcDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: GrpcDataConnectorConfig) -> Self {
        Self::Grpc(config)
    }
}

impl From<KafkaDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: KafkaDataConnectorConfig) -> Self {
        Self::Kafka(config)
    }
}

impl From<CronDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: CronDataConnectorConfig) -> Self {
        Self::Cron(config)
    }
}

impl From<TemporalDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: TemporalDataConnectorConfig) -> Self {
        Self::Temporal(config)
    }
}

impl From<CustomDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: CustomDataConnectorConfig) -> Self {
        Self::Custom(config)
    }
}

impl From<HttpEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: HttpEndpointConfig) -> Self {
        Self::Http(config)
    }
}

impl From<GrpcEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: GrpcEndpointConfig) -> Self {
        Self::Grpc(config)
    }
}

impl From<KafkaEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: KafkaEndpointConfig) -> Self {
        Self::Kafka(config)
    }
}

impl From<CronEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: CronEndpointConfig) -> Self {
        Self::Cron(config)
    }
}

impl From<TemporalEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: TemporalEndpointConfig) -> Self {
        Self::Temporal(config)
    }
}

impl From<CustomEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: CustomEndpointConfig) -> Self {
        Self::Custom(config)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum CallSemantics {
    Inherited,
    #[default]
    FunctionCall,
    ParallelCall,
    TaskPool {
        pool_name: String,
    },
    PriorityTaskPool {
        pool_name: String,
        priority: i32,
    },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LinkConfig {
    pub from: i32,
    pub to: i32,
    pub call_semantics: CallSemantics,
    #[serde(default)]
    pub order: i32,
    #[serde(default, flatten)]
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StreamConfig {
    pub id: i32,
    pub name: String,
    #[serde(default)]
    pub pipeline: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub component: String,
    #[serde(default)]
    pub id_source: i32,
    #[serde(default)]
    pub id_sources: Vec<i32>,
    #[serde(default)]
    pub id_service: i32,
    #[serde(default)]
    pub value_type: Option<String>,
    #[serde(default)]
    pub key_type: Option<String>,
    #[serde(default)]
    pub x_pos: f64,
    #[serde(default)]
    pub y_pos: f64,
    #[serde(default, flatten)]
    pub properties: Properties,
}

impl StreamConfig {
    pub fn new(id: i32, name: impl Into<String>) -> Self {
        Self {
            id,
            name: name.into(),
            pipeline: String::new(),
            component: String::new(),
            id_source: 0,
            id_sources: Vec::new(),
            id_service: 0,
            value_type: None,
            key_type: None,
            x_pos: 0.0,
            y_pos: 0.0,
            properties: Properties::default(),
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "arguments map one-to-one to the generated graph configuration"
    )]
    pub fn with_graph(
        mut self,
        id_service: i32,
        id_source: i32,
        id_sources: impl IntoIterator<Item = i32>,
        value_type: Option<impl Into<String>>,
        key_type: Option<impl Into<String>>,
        x_pos: f64,
        y_pos: f64,
    ) -> Self {
        self.id_service = id_service;
        self.id_source = id_source;
        self.id_sources = id_sources.into_iter().collect();
        self.value_type = value_type.map(Into::into);
        self.key_type = key_type.map(Into::into);
        self.x_pos = x_pos;
        self.y_pos = y_pos;
        self
    }

    pub fn with_component(mut self, component: impl Into<String>) -> Self {
        self.component = component.into();
        self
    }

    pub fn with_pipeline(mut self, pipeline: impl Into<String>) -> Self {
        self.pipeline = pipeline.into();
        self
    }
}

macro_rules! stream_config {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct $name {
            #[serde(flatten)]
            pub stream: StreamConfig,
        }

        impl From<$name> for StreamConfig {
            fn from(config: $name) -> Self {
                config.stream
            }
        }

        impl From<StreamConfig> for $name {
            fn from(stream: StreamConfig) -> Self {
                Self { stream }
            }
        }
    };
}

stream_config!(MapStreamConfig);
stream_config!(ConvertStreamConfig);
stream_config!(SubStreamConfig);
stream_config!(FilterStreamConfig);
stream_config!(FlatMapStreamConfig);
stream_config!(FlatMapIterableStreamConfig);
stream_config!(KeyByStreamConfig);
stream_config!(MergeStreamConfig);
stream_config!(SplitStreamConfig);
stream_config!(CaseStreamConfig);
stream_config!(WhenStreamConfig);
stream_config!(CycleLinkStreamConfig);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InputStreamConfig {
    pub stream: StreamConfig,
    pub endpoint_id: i32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProcessStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    #[serde(
        rename = "visualStyle",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub visual_style: Option<api::VisualStyle>,
}

impl From<StreamConfig> for ProcessStreamConfig {
    fn from(stream: StreamConfig) -> Self {
        Self {
            stream,
            visual_style: None,
        }
    }
}

impl From<ProcessStreamConfig> for StreamConfig {
    fn from(config: ProcessStreamConfig) -> Self {
        config.stream
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DelayStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    #[serde(with = "duration_millis")]
    pub duration: std::time::Duration,
}

impl From<StreamConfig> for DelayStreamConfig {
    fn from(stream: StreamConfig) -> Self {
        Self {
            stream,
            duration: std::time::Duration::ZERO,
        }
    }
}

impl From<DelayStreamConfig> for StreamConfig {
    fn from(config: DelayStreamConfig) -> Self {
        config.stream
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SinkStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    pub endpoint_id: i32,
}

impl From<SinkStreamConfig> for StreamConfig {
    fn from(config: SinkStreamConfig) -> Self {
        config.stream
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueryStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    pub endpoint_id: i32,
}

impl From<QueryStreamConfig> for StreamConfig {
    fn from(config: QueryStreamConfig) -> Self {
        config.stream
    }
}

/// A callable entry whose body runs inside a transaction of its endpoint.
/// The source is the producer of its result, as for a SubStream.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TransactionStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    pub endpoint_id: i32,
}

impl From<TransactionStreamConfig> for StreamConfig {
    fn from(config: TransactionStreamConfig) -> Self {
        config.stream
    }
}

/// One operation on the connection of the current transaction, without an endpoint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StatementStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    pub query_operation: StatementOperation,
}

impl From<StatementStreamConfig> for StreamConfig {
    fn from(config: StatementStreamConfig) -> Self {
        config.stream
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CallMode { Parallel, Sequential }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallGroupStreamConfig {
    #[serde(flatten)]
    pub stream: StreamConfig,
    pub call_mode: CallMode,
    #[serde(with = "duration_millis")]
    pub timeout: std::time::Duration,
    #[serde(default)]
    pub stop_early: bool,
}

impl From<CallGroupStreamConfig> for StreamConfig {
    fn from(config: CallGroupStreamConfig) -> Self { config.stream }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JoinStreamConfig {
    pub stream: StreamConfig,
    pub join_type: JoinType,
    #[serde(rename = "joinStorage")]
    pub join_storage: JoinStorageGroup,
    #[serde(with = "duration_millis")]
    pub ttl: std::time::Duration,
    pub renew_ttl: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MultiJoinStreamConfig {
    pub stream: StreamConfig,
    #[serde(rename = "joinStorage")]
    pub join_storage: JoinStorageGroup,
    #[serde(with = "duration_millis")]
    pub ttl: std::time::Duration,
    pub renew_ttl: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RuntimeStreamConfig {
    Plain(StreamConfig),
    Error(StreamConfig),
    Map(MapStreamConfig),
    Convert(ConvertStreamConfig),
    Filter(FilterStreamConfig),
    FlatMap(FlatMapStreamConfig),
    FlatMapIterable(FlatMapIterableStreamConfig),
    KeyBy(KeyByStreamConfig),
    Merge(MergeStreamConfig),
    Split(SplitStreamConfig),
    Case(CaseStreamConfig),
    When(WhenStreamConfig),
    CycleLink(CycleLinkStreamConfig),
    Input(InputStreamConfig),
    SubStream(SubStreamConfig),
    Process(ProcessStreamConfig),
    Delay(DelayStreamConfig),
    Sink(SinkStreamConfig),
    Query(QueryStreamConfig),
    Transaction(TransactionStreamConfig),
    Statement(StatementStreamConfig),
    CallGroup(CallGroupStreamConfig),
    Join(JoinStreamConfig),
    MultiJoin(MultiJoinStreamConfig),
}

impl RuntimeStreamConfig {
    pub fn stream(&self) -> &StreamConfig {
        match self {
            Self::Plain(config) | Self::Error(config) => config,
            Self::Map(config) => &config.stream,
            Self::Convert(config) => &config.stream,
            Self::Filter(config) => &config.stream,
            Self::FlatMap(config) => &config.stream,
            Self::FlatMapIterable(config) => &config.stream,
            Self::KeyBy(config) => &config.stream,
            Self::Merge(config) => &config.stream,
            Self::Split(config) => &config.stream,
            Self::Case(config) => &config.stream,
            Self::When(config) => &config.stream,
            Self::CycleLink(config) => &config.stream,
            Self::Input(config) => &config.stream,
            Self::SubStream(config) => &config.stream,
            Self::Process(config) => &config.stream,
            Self::Delay(config) => &config.stream,
            Self::Sink(config) => &config.stream,
            Self::Query(config) => &config.stream,
            Self::Transaction(config) => &config.stream,
            Self::Statement(config) => &config.stream,
            Self::CallGroup(config) => &config.stream,
            Self::Join(config) => &config.stream,
            Self::MultiJoin(config) => &config.stream,
        }
    }

    pub fn delay(&self) -> Option<&DelayStreamConfig> {
        match self {
            Self::Delay(config) => Some(config),
            _ => None,
        }
    }

    pub fn transformation_type(&self) -> api::TransformationType {
        match self {
            Self::Plain(_) => api::TransformationType::Undefined,
            Self::Error(_) => api::TransformationType::Error,
            Self::Map(_) => api::TransformationType::Map,
            Self::Convert(_) => api::TransformationType::Convert,
            Self::Filter(_) => api::TransformationType::Filter,
            Self::FlatMap(_) => api::TransformationType::FlatMap,
            Self::FlatMapIterable(_) => api::TransformationType::FlatMapIterable,
            Self::KeyBy(_) => api::TransformationType::KeyBy,
            Self::Merge(_) => api::TransformationType::Merge,
            Self::Split(_) => api::TransformationType::Split,
            Self::Case(_) => api::TransformationType::Case,
            Self::When(_) => api::TransformationType::When,
            Self::CycleLink(_) => api::TransformationType::CycleLink,
            Self::Input(_) => api::TransformationType::Input,
            Self::SubStream(_) => api::TransformationType::SubStream,
            Self::Process(_) => api::TransformationType::Process,
            Self::Delay(_) => api::TransformationType::Delay,
            Self::Sink(_) => api::TransformationType::Sink,
            Self::Query(_) => api::TransformationType::Query,
            Self::Transaction(_) => api::TransformationType::Transaction,
            Self::Statement(_) => api::TransformationType::Statement,
            Self::CallGroup(_) => api::TransformationType::CallGroup,
            Self::Join(_) => api::TransformationType::Join,
            Self::MultiJoin(_) => api::TransformationType::MultiJoin,
        }
    }

    pub fn endpoint_id(&self) -> Option<i32> {
        match self {
            Self::Input(config) => Some(config.endpoint_id),
            Self::Sink(config) => Some(config.endpoint_id),
            Self::Query(config) => Some(config.endpoint_id),
            Self::Transaction(config) => Some(config.endpoint_id),
            _ => None,
        }
    }
}

macro_rules! runtime_stream_from {
    ($variant:ident, $type:ty) => {
        impl From<$type> for RuntimeStreamConfig {
            fn from(config: $type) -> Self {
                Self::$variant(config)
            }
        }
    };
}

runtime_stream_from!(Map, MapStreamConfig);
runtime_stream_from!(Convert, ConvertStreamConfig);
runtime_stream_from!(Filter, FilterStreamConfig);
runtime_stream_from!(FlatMap, FlatMapStreamConfig);
runtime_stream_from!(FlatMapIterable, FlatMapIterableStreamConfig);
runtime_stream_from!(KeyBy, KeyByStreamConfig);
runtime_stream_from!(Merge, MergeStreamConfig);
runtime_stream_from!(Split, SplitStreamConfig);
runtime_stream_from!(Case, CaseStreamConfig);
runtime_stream_from!(When, WhenStreamConfig);
runtime_stream_from!(CycleLink, CycleLinkStreamConfig);
runtime_stream_from!(Input, InputStreamConfig);
runtime_stream_from!(SubStream, SubStreamConfig);
runtime_stream_from!(Process, ProcessStreamConfig);
runtime_stream_from!(Delay, DelayStreamConfig);
runtime_stream_from!(Sink, SinkStreamConfig);
runtime_stream_from!(Query, QueryStreamConfig);
runtime_stream_from!(Transaction, TransactionStreamConfig);
runtime_stream_from!(Statement, StatementStreamConfig);
runtime_stream_from!(CallGroup, CallGroupStreamConfig);
runtime_stream_from!(Join, JoinStreamConfig);
runtime_stream_from!(MultiJoin, MultiJoinStreamConfig);

impl From<StreamConfig> for RuntimeStreamConfig {
    fn from(config: StreamConfig) -> Self {
        Self::Plain(config)
    }
}

impl From<NatsDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: NatsDataConnectorConfig) -> Self {
        Self::Nats(config)
    }
}
impl From<NatsEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: NatsEndpointConfig) -> Self {
        Self::Nats(config)
    }
}

impl From<PostgreSQLSQLxDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: PostgreSQLSQLxDataConnectorConfig) -> Self {
        Self::PostgreSQLSQLx(config)
    }
}
impl From<QueryEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: QueryEndpointConfig) -> Self {
        Self::Query(config)
    }
}

impl From<S3AWSDataConnectorConfig> for RuntimeDataConnectorConfig {
    fn from(config: S3AWSDataConnectorConfig) -> Self {
        Self::S3AWS(config)
    }
}
impl From<S3QueryEndpointConfig> for RuntimeEndpointConfig {
    fn from(config: S3QueryEndpointConfig) -> Self {
        Self::S3Query(config)
    }
}

impl ServiceConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "color",
            "defaultCallSemantics",
            "defaultGrpcTimeout",
            "default_call_semantics",
            "default_grpc_timeout",
            "environment",
            "grpcHost",
            "grpcPort",
            "grpc_host",
            "grpc_port",
            "httpHost",
            "httpPort",
            "http_host",
            "http_port",
            "id",
            "kubernetesWorkloadType",
            "kubernetes_workload_type",
            "livenessHandler",
            "liveness_handler",
            "logLevel",
            "log_level",
            "metricsHandler",
            "metrics_handler",
            "modulePath",
            "module_path",
            "name",
            "programmingLanguage",
            "programming_language",
            "readinessHandler",
            "readiness_handler",
            "shutdownTimeout",
            "shutdown_timeout",
            "startupHandler",
            "startup_handler",
            "statusHandler",
            "status_handler",
        ]);
    }
}

impl PoolConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "executorsCount",
            "executors_count",
            "name",
            "queueCapacity",
            "queue_capacity",
        ]);
    }
}

impl ModuleConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&["name", "path"]);
    }
}

impl TypeConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "dataType",
            "data_type",
            "definitionFormat",
            "definition_format",
            "keyType",
            "key_type",
            "module",
            "name",
            "package",
            "publicType",
            "public_type",
            "transferByValue",
            "transfer_by_value",
            "type",
            "typeDefinition",
            "typeImport",
            "type_definition",
            "type_import",
            "useAlias",
            "use_alias",
            "valueType",
            "value_type",
        ]);
    }
}

impl HttpDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "address",
            "host",
            "id",
            "name",
            "port",
            "useDedicatedListener",
            "use_dedicated_listener",
        ]);
    }
}

impl HttpEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "httpMethodType",
            "http_method_type",
            "id",
            "idDataConnector",
            "id_data_connector",
            "name",
            "path",
            "tracingEnabled",
            "tracing_enabled",
        ]);
    }
}

impl GrpcDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "address",
            "connectionsCount",
            "connections_count",
            "id",
            "name",
        ]);
    }
}

impl GrpcEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "grpcMethodType",
            "grpc_method_type",
            "id",
            "idDataConnector",
            "id_data_connector",
            "name",
            "tracingEnabled",
            "tracing_enabled",
        ]);
    }
}

impl KafkaDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "async",
            "brokers",
            "dialTimeout",
            "dial_timeout",
            "id",
            "name",
            "password",
            "saslMechanism",
            "sasl_mechanism",
            "securityProtocol",
            "security_protocol",
            "usePartitioner",
            "use_partitioner",
            "username",
            "version",
        ]);
    }
}

impl KafkaEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "consumerGroup",
            "consumer_group",
            "createTopic",
            "create_topic",
            "enabled",
            "id",
            "idDataConnector",
            "id_data_connector",
            "name",
            "partitions",
            "replicationFactor",
            "replication_factor",
            "topic",
            "tracingEnabled",
            "tracing_enabled",
        ]);
    }
}

impl CronDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&["id", "name"]);
    }
}

impl TemporalDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&["address", "id", "identity", "name", "namespace"]);
    }
}

impl CronEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "enabled",
            "id",
            "idDataConnector",
            "id_data_connector",
            "missedRunPolicy",
            "missed_run_policy",
            "name",
            "overlapPolicy",
            "overlap_policy",
            "schedule",
            "timezone",
            "tracingEnabled",
            "tracing_enabled",
        ]);
    }
}

impl TemporalEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "activityHeartbeatTimeout",
            "activityStartToCloseTimeout",
            "activity_heartbeat_timeout",
            "activity_start_to_close_timeout",
            "enabled",
            "id",
            "idDataConnector",
            "id_data_connector",
            "maxConcurrentActivities",
            "maxConcurrentWorkflowTasks",
            "max_concurrent_activities",
            "max_concurrent_workflow_tasks",
            "maximumAttempts",
            "maximum_attempts",
            "missedRunPolicy",
            "missed_run_policy",
            "name",
            "overlapPolicy",
            "overlap_policy",
            "schedule",
            "scheduleId",
            "schedule_id",
            "taskQueue",
            "task_queue",
            "timezone",
            "tracingEnabled",
            "tracing_enabled",
            "workflowExecutionTimeout",
            "workflow_execution_timeout",
        ]);
    }
}

impl CustomDataConnectorConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&["id", "name"]);
    }
}

impl CustomEndpointConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "enabled",
            "id",
            "idDataConnector",
            "id_data_connector",
            "name",
            "tracingEnabled",
            "tracing_enabled",
        ]);
    }
}

impl LinkConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties =
            values.excluding(&["order", "callSemantics", "call_semantics", "from", "to"]);
    }
}

impl StreamConfig {
    pub fn set_properties_from(&mut self, values: &Properties) {
        self.properties = values.excluding(&[
            "component",
            "id",
            "idService",
            "idSource",
            "idSources",
            "id_service",
            "id_source",
            "id_sources",
            "keyType",
            "key_type",
            "name",
            "pipeline",
            "valueType",
            "value_type",
            "xPos",
            "x_pos",
            "yPos",
            "y_pos",
        ]);
    }
}
