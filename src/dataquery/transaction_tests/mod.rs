//! One graph for the transactions of any store. The body of a transaction is
//! one function that runs operations by itself.

use std::{
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;

use super::{
    BeginRequest, EndpointHandler, HandlerError, HandlerResult, StreamContext, TransactionContext,
    TransactionHandler,
};
use crate::{
    operators::{QueryStream, StatementStream, TransactionStream},
    runtime::{
        common::{Consumer, MessageContext, Payload},
        config::{
            CallSemantics, PostgreSQLQueryOperation, PostgreSQLSQLxDataConnectorConfig,
            QueryEndpointConfig, QueryStreamConfig, RuntimeConfig, RuntimeStreamConfig,
            StatementOperation, StatementStreamConfig, StreamConfig, TransactionIsolationLevel,
            TransactionStreamConfig,
        },
        environment::{RuntimeEnvironment, metrics::Metrics},
        stream::Stream,
        transaction::{
            TransactionCollector, TransactionDecision, TransactionError, TransactionOutcome,
        },
    },
};

mod fake;
mod postgresql;

pub(super) type Work = Pin<Box<dyn Future<Output = ()> + Send>>;
type Then = Arc<dyn Fn(MessageContext, i32) -> Work + Send + Sync>;
type Body = Box<dyn Fn(MessageContext, i32, Out) -> Work + Send + Sync>;

/// The variant of a transaction error, or `other`.
pub(super) fn kind(error: &(dyn std::error::Error + 'static)) -> &'static str {
    match error.downcast_ref::<TransactionError>() {
        Some(TransactionError::NotStarted { .. }) => "not started",
        Some(TransactionError::Aborted { .. }) => "aborted",
        Some(TransactionError::Conflict { .. }) => "conflict",
        Some(TransactionError::CommitFailed { .. }) => "commit failed",
        Some(TransactionError::OutcomeUnknown { .. }) => "unknown",
        Some(TransactionError::NoDecision { .. }) => "no decision",
        Some(TransactionError::Closed { .. }) => "closed",
        Some(TransactionError::Required { .. }) => "required",
        None => "other",
    }
}

#[derive(Clone, Debug)]
pub(super) struct Reported {
    pub kind: &'static str,
    pub text: String,
}

/// The result output of a transaction body.
#[derive(Clone)]
pub(super) struct Out(Stream<i32>);

impl Out {
    pub async fn out(&self, context: MessageContext, value: i32) {
        self.0.emit(context, Payload::new(value)).await;
    }
}

struct BodyConsumer {
    body: Body,
    out: Out,
}

impl Consumer<i32> for BodyConsumer {
    async fn consume(&self, context: MessageContext, payload: Payload<i32>) {
        (self.body)(context, *payload, self.out.clone()).await;
    }
}

struct Record<T> {
    values: Arc<Mutex<Vec<T>>>,
    then: Option<Then>,
}

impl Consumer<i32> for Record<i32> {
    async fn consume(&self, context: MessageContext, payload: Payload<i32>) {
        self.values.lock().unwrap().push(*payload);
        if let Some(then) = &self.then {
            then(context, *payload).await;
        }
    }
}

impl Consumer<Reported> for Record<Reported> {
    async fn consume(&self, _: MessageContext, payload: Payload<Reported>) {
        self.values.lock().unwrap().push((*payload).clone());
    }
}

type Operations = dyn Fn(MessageContext, i32) -> Work + Send + Sync;

/// A connected Statement or Query with everything it has emitted.
#[derive(Clone)]
pub(super) struct Step {
    run: Arc<Operations>,
    values: Arc<Mutex<Vec<i32>>>,
    errors: Arc<Mutex<Vec<Reported>>>,
}

impl Step {
    pub async fn run(&self, context: &MessageContext, value: i32) {
        (self.run)(context.clone(), value).await;
    }
    pub fn values(&self) -> Vec<i32> {
        self.values.lock().unwrap().clone()
    }
    pub fn errors(&self) -> Vec<Reported> {
        self.errors.lock().unwrap().clone()
    }
    pub fn kinds(&self) -> Vec<&'static str> {
        self.errors().iter().map(|error| error.kind).collect()
    }
}

/// Reports a failed operation through the error output.
#[derive(Default)]
pub(super) struct Plain {
    /// `begin_request` returns a context without the values of the invocation.
    pub detached: bool,
}

#[async_trait]
impl EndpointHandler<(), i32, Reported> for Plain {
    async fn begin_request(
        &self,
        context: MessageContext,
        _: &StreamContext<'_, i32, Reported>,
    ) -> Result<BeginRequest<()>, HandlerError> {
        Ok(BeginRequest {
            context: if self.detached {
                MessageContext::new()
            } else {
                context
            },
            state: (),
            error: None,
        })
    }

    async fn end_request(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
        result: &HandlerResult,
        _: Option<()>,
    ) {
        if let Err(error) = result {
            let reported = Reported {
                kind: kind(error.as_ref()),
                text: error.to_string(),
            };
            sc.error_collect(context, reported).await;
        }
    }
}

pub(super) type Ended = Arc<Mutex<Vec<(TransactionOutcome, Option<&'static str>)>>>;

/// The endpoint function: records how every call ended.
#[derive(Clone, Default)]
pub(super) struct Endpoint<Options> {
    pub ended: Ended,
    pub refuse: bool,
    pub timeout: Option<Duration>,
    pub change: Option<fn(&mut Options)>,
}

#[async_trait]
impl<Options: Send + Sync + 'static> TransactionHandler<&'static str, i32, Options>
    for Endpoint<Options>
{
    async fn begin_request(
        &self,
        mut context: MessageContext,
        _: &TransactionContext<'_>,
        _: &i32,
        options: &mut Options,
    ) -> Result<BeginRequest<&'static str>, HandlerError> {
        if self.refuse {
            return Err("refused".into());
        }
        if let Some(timeout) = self.timeout {
            context = context.with_timeout_limit(timeout);
        }
        if let Some(change) = self.change {
            change(options);
        }
        Ok(BeginRequest {
            context,
            state: "state",
            error: None,
        })
    }

    async fn end_request(
        &self,
        _: MessageContext,
        tc: &TransactionContext<'_>,
        outcome: TransactionOutcome,
        error: Option<&TransactionError>,
        state: &'static str,
    ) {
        assert_eq!((state, tc.stream.name().is_empty()), ("state", false));
        self.ended
            .lock()
            .unwrap()
            .push((outcome, error.map(|error| kind(error))));
    }
}

/// Options of the transaction endpoint in the configuration.
#[derive(Clone, Copy)]
pub(super) struct Definition {
    pub name: &'static str,
    pub level: Option<TransactionIsolationLevel>,
    pub read_only: bool,
    pub enabled: bool,
}

pub(super) const fn define(name: &'static str) -> Definition {
    Definition {
        name,
        level: None,
        read_only: false,
        enabled: true,
    }
}

/// Transactions, statements and queries by name in one environment.
pub(super) struct Graph {
    pub environment: RuntimeEnvironment,
    definitions: Vec<Definition>,
    next: AtomicUsize,
}

const NAMES: [&str; 6] = ["Write", "Second", "Third", "Read", "Slow", "Other"];

impl Graph {
    pub fn new(definitions: &[Definition]) -> Self {
        Self::with_metrics(definitions, Metrics::noop())
    }

    pub fn with_metrics(definitions: &[Definition], metrics: Metrics) -> Self {
        let mut streams = Vec::<RuntimeStreamConfig>::new();
        let mut endpoints = Vec::new();
        for (index, definition) in definitions.iter().enumerate() {
            let id = index as i32 * 2 + 1;
            streams.push(Self::entry(definition.name, id).into());
            let mut result = StreamConfig::new(id + 1, format!("{} result", definition.name));
            result.id_source = id;
            streams.push(result.into());
            endpoints.push(
                QueryEndpointConfig {
                    id,
                    name: format!("{} options", definition.name),
                    id_data_connector: 1,
                    enabled: definition.enabled,
                    tracing_enabled: false,
                    query_operation: PostgreSQLQueryOperation::Transaction,
                    sql_file: None,
                    isolation_level: definition.level,
                    read_only: definition.read_only,
                    properties: Default::default(),
                }
                .into(),
            );
        }
        for (index, name) in NAMES.iter().enumerate() {
            streams.push(Self::step(index).into());
            assert_eq!(Self::step(index).stream.name, *name);
        }
        let connector = PostgreSQLSQLxDataConnectorConfig {
            id: 1,
            name: "database".into(),
            connection_string: "postgres://localhost/test".into(),
            connections_count: 1,
            connect_timeout_ms: 0,
            operation_timeout_ms: 0,
            properties: Default::default(),
        };
        let environment = RuntimeEnvironment::with_metrics(CallSemantics::FunctionCall, metrics);
        environment
            .publish_runtime_config(Arc::new(
                RuntimeConfig::from_parts(
                    CallSemantics::FunctionCall,
                    [],
                    streams,
                    [],
                    [connector.into()],
                    endpoints,
                    [],
                )
                .unwrap(),
            ))
            .unwrap();
        Self {
            environment,
            definitions: definitions.to_vec(),
            next: AtomicUsize::new(0),
        }
    }

    fn entry(name: &str, id: i32) -> TransactionStreamConfig {
        let mut stream = StreamConfig::new(id, name);
        stream.id_source = id + 1;
        TransactionStreamConfig {
            stream,
            endpoint_id: id,
        }
    }

    fn step(index: usize) -> StatementStreamConfig {
        StatementStreamConfig {
            stream: StreamConfig::new(100 + index as i32, NAMES[index]),
            query_operation: StatementOperation::Execute,
        }
    }

    /// Builds everything except the endpoint.
    pub fn transaction<F, Fut>(&self, name: &str, body: F) -> TransactionStream<i32, i32>
    where
        F: Fn(MessageContext, i32, Out) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let index = self
            .definitions
            .iter()
            .position(|definition| definition.name == name)
            .unwrap();
        let config = Self::entry(name, index as i32 * 2 + 1);
        let entry = TransactionStream::new(&config, self.environment.clone());
        let result = Stream::new(
            &StreamConfig::new(config.stream.id + 1, name),
            self.environment.clone(),
        );
        entry.set_source(&result).unwrap();
        entry.stream().set_consumer(
            Arc::new(BodyConsumer {
                body: Box::new(move |context, value, out| Box::pin(body(context, value, out))),
                out: Out(result),
            }),
            config.stream.id + 1,
        );
        entry
    }

    fn connect(
        &self,
        results: &Stream<i32>,
        errors: &Stream<Reported>,
        then: Option<Then>,
        run: Arc<Operations>,
    ) -> Step {
        let step = Step {
            run,
            values: Arc::default(),
            errors: Arc::default(),
        };
        let target = 200 + results.id();
        results.set_consumer(
            Arc::new(Record {
                values: Arc::clone(&step.values),
                then,
            }),
            target,
        );
        errors.set_consumer(
            Arc::new(Record {
                values: Arc::clone(&step.errors),
                then: None,
            }),
            target,
        );
        step
    }

    /// `bind` connects the store. The statements are named Write, Second, ...
    pub fn statement(
        &self,
        then: Option<Then>,
        bind: impl FnOnce(&Arc<StatementStream<i32, i32, Reported>>),
    ) -> Step {
        let config = Self::step(self.next.fetch_add(1, Ordering::SeqCst));
        let stream = StatementStream::new(&config, self.environment.clone());
        bind(&stream);
        let (results, errors) = (stream.stream().clone(), stream.error_stream().clone());
        self.connect(
            &results,
            &errors,
            then,
            Arc::new(move |context, value| {
                let stream = Arc::clone(&stream);
                Box::pin(async move { stream.consume(context, Payload::new(value)).await })
            }),
        )
    }

    pub fn query(&self, bind: impl FnOnce(&Arc<QueryStream<i32, i32, Reported>>)) -> Step {
        let config = Self::step(self.next.fetch_add(1, Ordering::SeqCst));
        let stream = QueryStream::new(
            &QueryStreamConfig {
                stream: config.stream,
                endpoint_id: 1,
            },
            self.environment.clone(),
        )
        .unwrap();
        bind(&stream);
        let (results, errors) = (stream.stream().clone(), stream.error_stream().clone());
        self.connect(
            &results,
            &errors,
            None,
            Arc::new(move |context, value| {
                let stream = Arc::clone(&stream);
                Box::pin(async move { stream.consume(context, Payload::new(value)).await })
            }),
        )
    }
}

pub(super) fn then<F, Fut>(function: F) -> Option<Then>
where
    F: Fn(MessageContext, i32) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    Some(Arc::new(move |context, value| {
        Box::pin(function(context, value))
    }))
}

/// Answers results in order; the last decision repeats.
pub(super) struct Decide {
    decisions: Vec<TransactionDecision>,
    seen: Mutex<Vec<i32>>,
}

pub(super) fn decide(decisions: &[TransactionDecision]) -> Arc<Decide> {
    Arc::new(Decide {
        decisions: decisions.to_vec(),
        seen: Mutex::default(),
    })
}

impl Decide {
    pub fn seen(&self) -> Vec<i32> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl TransactionCollector<i32> for Decide {
    async fn out(&self, _: MessageContext, payload: Payload<i32>) -> TransactionDecision {
        let mut seen = self.seen.lock().unwrap();
        seen.push(*payload);
        self.decisions[seen.len().min(self.decisions.len()) - 1]
    }
}
