use std::sync::Arc;

use super::query::QueryStream;
use crate::runtime::{
    common::{Consumer, MessageContext, Payload},
    config::{StatementOperation, StatementStreamConfig},
    environment::{RuntimeEnvironment, RuntimeResult},
    stream::Stream,
};

/// A Query without an endpoint: the transaction of the invocation selects the
/// store.
pub struct StatementStream<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    query: Arc<QueryStream<T, R, E>>,
    operation: StatementOperation,
}

impl<T, R, E> StatementStream<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn make(config: &StatementStreamConfig, source: &Stream<T>) -> RuntimeResult<Arc<Self>> {
        let statement = Self::new(config, source.environment().clone());
        source.try_set_consumer(Arc::clone(&statement), config.stream.id)?;
        Ok(statement)
    }

    pub fn new(config: &StatementStreamConfig, environment: RuntimeEnvironment) -> Arc<Self> {
        Arc::new(Self {
            query: QueryStream::for_statement(&config.stream, environment),
            operation: config.query_operation,
        })
    }

    pub fn stream(&self) -> &Stream<R> {
        self.query.stream()
    }

    pub fn error_stream(&self) -> &Stream<E> {
        self.query.error_stream()
    }

    pub(crate) fn query(&self) -> &Arc<QueryStream<T, R, E>> {
        &self.query
    }

    pub(crate) fn operation(&self) -> StatementOperation {
        self.operation
    }
}

impl<T, R, E> Consumer<T> for StatementStream<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        self.query.consume(context, payload).await;
    }
}

impl<T: Send + Sync + 'static> Stream<T> {
    pub fn statement<R, E>(
        &self,
        config: &StatementStreamConfig,
    ) -> RuntimeResult<Arc<StatementStream<T, R, E>>>
    where
        R: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        StatementStream::make(config, self)
    }
}

pub fn create<T, R, E>(
    config: &StatementStreamConfig,
    environment: RuntimeEnvironment,
) -> Arc<StatementStream<T, R, E>>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    StatementStream::new(config, environment)
}
