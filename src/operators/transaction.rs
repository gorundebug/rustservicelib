use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::runtime::{
    collector::{Collect, Collector},
    common::{ConstructionCell, Consumer, ContextKey, MessageContext, Payload},
    config::TransactionStreamConfig,
    environment::{RuntimeBuildable, RuntimeEnvironment, RuntimeError, RuntimeResult},
    stream::Stream,
    transaction::{
        CallableTransaction, TransactionBody, TransactionCollector, TransactionDecision,
        TransactionEndpoint, TransactionError,
    },
};

struct Results<R: Send + Sync + 'static> {
    /// Absent while it runs and after the end.
    collector: Option<Arc<dyn TransactionCollector<R>>>,
    decision: TransactionDecision,
}

struct Call<R: Send + Sync + 'static> {
    context: MessageContext,
    /// Serializes the collector.
    results: Mutex<Results<R>>,
    /// Cancelled when no further result is wanted.
    decided: CancellationToken,
}

impl<R: Send + Sync + 'static> Call<R> {
    /// Calls the collector even after the deadline: the application decides.
    async fn deliver(&self, payload: Payload<R>) {
        let mut results = self.results.lock().await;
        if self.decided.is_cancelled() {
            return;
        }
        let Some(collector) = results.collector.take() else {
            return;
        };
        // Ends the call also when the collector panics or its task is dropped.
        let unfinished = self.decided.clone().drop_guard();
        results.decision = collector.out(self.context.clone(), payload).await;
        if results.decision == TransactionDecision::Continue {
            results.collector = Some(collector);
            unfinished.disarm();
        }
    }
}

/// Delivers results as a SubStream does; the endpoint owns the native
/// transaction. No work is started here: links alone decide where the body runs.
pub struct TransactionStream<T: Send + Sync + 'static, R: Send + Sync + 'static> {
    inner: Arc<TransactionStreamInner<T, R>>,
}

struct TransactionStreamInner<T: Send + Sync + 'static, R: Send + Sync + 'static> {
    stream: Stream<T>,
    source: ConstructionCell<Stream<R>>,
    endpoint: ConstructionCell<Arc<dyn TransactionEndpoint<T>>>,
    key: ContextKey<Call<R>>,
    service_id: i32,
    endpoint_id: i32,
}

impl<T: Send + Sync + 'static, R: Send + Sync + 'static> Clone for TransactionStream<T, R> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Send + Sync + 'static, R: Send + Sync + 'static> TransactionStream<T, R> {
    pub fn new(config: &TransactionStreamConfig, environment: RuntimeEnvironment) -> Self {
        let inner = Arc::new(TransactionStreamInner {
            stream: Stream::new(&config.stream, environment.clone()),
            source: ConstructionCell::empty(),
            endpoint: ConstructionCell::empty(),
            key: ContextKey::new(),
            service_id: config.stream.id_service,
            endpoint_id: config.endpoint_id,
        });
        let buildable: Arc<dyn RuntimeBuildable> = inner.clone();
        environment.register_runtime_buildable(Arc::downgrade(&buildable));
        Self { inner }
    }

    pub fn stream(&self) -> &Stream<T> {
        &self.inner.stream
    }

    pub fn endpoint_id(&self) -> i32 {
        self.inner.endpoint_id
    }

    pub fn set_source(&self, source: &Stream<R>) -> RuntimeResult<()> {
        self.set_source_typed(source).map(|_| ())
    }

    pub fn set_source_typed(
        &self,
        source: &Stream<R>,
    ) -> RuntimeResult<Collector<R, impl Collect<R> + Clone + use<T, R>>> {
        let already_set = || RuntimeError::SourceAlreadySet {
            stream: self.stream().name(),
        };
        if self.inner.source.get().is_some() {
            return Err(already_set());
        }
        if source.id() == self.stream().id()
            || source.config().stream().id_service != self.inner.service_id
        {
            return Err(RuntimeError::InvalidConfiguration(
                "Transaction result source must be a different stream in the same service"
                    .to_owned(),
            ));
        }
        let collector = source.try_set_typed_consumer(
            Arc::new(ResultLink {
                key: self.inner.key.clone(),
            }),
            self.stream().id(),
        )?;
        self.inner
            .source
            .set(source.clone())
            .map_err(|_| already_set())?;
        Ok(collector)
    }

    pub fn set_transaction_endpoint(
        &self,
        endpoint: Arc<dyn TransactionEndpoint<T>>,
    ) -> RuntimeResult<()> {
        self.inner.endpoint.set(endpoint).map_err(|_| {
            RuntimeError::InvalidConfiguration(format!(
                "Transaction {:?} already has an endpoint",
                self.stream().name()
            ))
        })
    }

    pub async fn consume(
        &self,
        context: MessageContext,
        value: T,
        collector: Arc<dyn TransactionCollector<R>>,
    ) -> Result<(), TransactionError> {
        let endpoint =
            self.inner
                .require_endpoint()
                .map_err(|error| TransactionError::NotStarted {
                    transaction: self.stream().name(),
                    source: Arc::new(error),
                })?;
        let body = Body {
            stream: &self.inner,
            collector,
        };
        let (context, span) = self.stream().start_span(context, "stream.transaction");
        crate::runtime::common::instrument_if_present!(
            endpoint.run_transaction(context, value, &body),
            span,
        )
    }
}

impl<T: Send + Sync + 'static, R: Send + Sync + 'static> TransactionStreamInner<T, R> {
    fn require_endpoint(&self) -> RuntimeResult<&Arc<dyn TransactionEndpoint<T>>> {
        if self.stream.link_collector().is_none() {
            return Err(RuntimeError::ConsumerNotSet {
                stream: self.stream.name(),
            });
        }
        if self
            .stream
            .environment()
            .service_id()
            .is_some_and(|id| id != self.service_id)
        {
            return Err(RuntimeError::InvalidConfiguration(
                "Transaction belongs to a different service".to_owned(),
            ));
        }
        match (self.source.get(), self.endpoint.get()) {
            (Some(_), Some(endpoint)) => Ok(endpoint),
            _ => Err(RuntimeError::InvalidConfiguration(format!(
                "Transaction {:?} requires a result source and an endpoint",
                self.stream.name()
            ))),
        }
    }
}

impl<T: Send + Sync + 'static, R: Send + Sync + 'static> RuntimeBuildable
    for TransactionStreamInner<T, R>
{
    fn build(&self) -> RuntimeResult<()> {
        self.require_endpoint().map(|_| ())
    }
}

struct Body<'a, T: Send + Sync + 'static, R: Send + Sync + 'static> {
    stream: &'a TransactionStreamInner<T, R>,
    collector: Arc<dyn TransactionCollector<R>>,
}

#[async_trait]
impl<T: Send + Sync + 'static, R: Send + Sync + 'static> TransactionBody<T> for Body<'_, T, R> {
    async fn run(
        &self,
        context: MessageContext,
        caller_context: MessageContext,
        value: T,
        decided: CancellationToken,
    ) -> TransactionDecision {
        let call = Arc::new(Call {
            context: caller_context.clone(),
            results: Mutex::new(Results {
                collector: Some(Arc::clone(&self.collector)),
                decision: TransactionDecision::Continue,
            }),
            decided: decided.clone(),
        });
        self.stream
            .stream
            .emit(
                context.with_local_value(&self.stream.key, Arc::clone(&call)),
                Payload::new(value),
            )
            .await;
        tokio::select! {
            _ = caller_context.cancelled() => {},
            _ = decided.cancelled() => {},
        }
        // A collector that has already started still decides.
        let mut results = call.results.lock().await;
        decided.cancel();
        results.collector = None;
        results.decision
    }
}

#[async_trait]
impl<T: Send + Sync + 'static, R: Send + Sync + 'static> CallableTransaction<T, R>
    for TransactionStream<T, R>
{
    async fn consume(
        &self,
        context: MessageContext,
        value: T,
        collector: Arc<dyn TransactionCollector<R>>,
    ) -> Result<(), TransactionError> {
        TransactionStream::consume(self, context, value, collector).await
    }
}

struct ResultLink<R: Send + Sync + 'static> {
    key: ContextKey<Call<R>>,
}

impl<R: Send + Sync + 'static> Consumer<R> for ResultLink<R> {
    async fn consume(&self, context: MessageContext, payload: Payload<R>) {
        if let Some(call) = context.local_value(&self.key) {
            call.deliver(payload).await;
        }
    }
}

/// Create a callable transaction before connecting its body, result source and
/// endpoint.
pub fn create<T, R>(
    config: &TransactionStreamConfig,
    environment: RuntimeEnvironment,
) -> Arc<TransactionStream<T, R>>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    Arc::new(TransactionStream::new(config, environment))
}
