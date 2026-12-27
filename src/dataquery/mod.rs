//! Request-driven Query lifecycle, independent from DataSink.
//!
//! Native operations own and release their cursor/body before returning. They
//! observe the supplied context and never replay an operation after partial output.
use std::{
    error::Error,
    marker::PhantomData,
    sync::{Arc, Weak},
};

use crate::{
    operators::{QueryStream, StatementStream},
    runtime::{
        common::{CompleteOnDrop, Consumer, MessageContext, Payload, RuntimeStream},
        environment::RuntimeResult,
    },
};
use async_trait::async_trait;

mod collector;
mod metrics;
mod transaction;
pub use collector::Collector;
pub use transaction::{TransactionContext, TransactionHandler};

#[cfg(test)]
mod transaction_tests;

pub mod postgresqlsqlx;
pub mod s3aws;

pub type HandlerError = Box<dyn Error + Send + Sync>;
pub type HandlerResult = Result<(), HandlerError>;

pub struct BeginRequest<HandlerState> {
    pub context: MessageContext,
    pub state: HandlerState,
    pub error: Option<HandlerError>,
}

/// SDK-owned framework access for one Query invocation. Every callback borrows
/// this context; application request state holds only business/native state.
/// The stream exposes identity and business environment, without configuration getters.
pub struct StreamContext<'a, R, E>
where
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub stream: &'a dyn crate::runtime::common::Stream,
    collect: &'a Collector<R>,
    errors: &'a Collector<E>,
}

impl<R, E> StreamContext<'_, R, E>
where
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub async fn collect(&self, context: MessageContext, value: R) {
        self.collect.collect(context, value).await;
    }
    pub async fn emit(&self, context: MessageContext, value: Payload<R>) {
        self.collect.emit(context, value).await;
    }
    pub async fn error_collect(&self, context: MessageContext, value: E) {
        self.errors.collect(context, value).await;
    }

    /// The context of the graph. It carries the transaction even when
    /// `begin_request` returned another context.
    pub(crate) fn invocation(&self) -> &MessageContext {
        self.collect.invocation()
    }
}

#[async_trait]
pub trait EndpointHandler<HandlerState, R, E>: Send + Sync
where
    HandlerState: Send + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    async fn begin_request(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, R, E>,
    ) -> Result<BeginRequest<HandlerState>, HandlerError>;

    /// Called once after successful begin; failed begin owns partial cleanup.
    /// The user may emit completion through sc; the SDK emits no completion event.
    async fn end_request(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, R, E>,
        result: &HandlerResult,
        state: Option<HandlerState>,
    );
}

#[async_trait]
pub trait Operation<HandlerState, T, R, E, H>: Send + Sync
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: Send + Sync,
{
    /// Execute on the caller's task. Return only after native resources are released.
    /// Cancellation must be handled by the native adapter, including cleanup.
    async fn execute(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, R, E>,
        state: &mut HandlerState,
        value: Payload<T>,
        handler: &H,
    ) -> HandlerResult;
}

pub struct EndpointConsumer<HandlerState, T, R, E, H, O>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    stream: Weak<QueryStream<T, R, E>>,
    handler: Arc<H>,
    operation: Arc<O>,
    requests: Arc<QueryRequests>,
    metrics: Option<Arc<metrics::EndpointMetrics>>,
    state: PhantomData<fn(HandlerState)>,
}

pub fn make_endpoint_consumer<HandlerState, T, R, E, H, O>(
    stream: &Arc<QueryStream<T, R, E>>,
    handler: H,
    operation: O,
) -> RuntimeResult<Arc<EndpointConsumer<HandlerState, T, R, E, H, O>>>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, R, E> + 'static,
    O: Operation<HandlerState, T, R, E, H> + 'static,
{
    let consumer = Arc::new(EndpointConsumer {
        stream: Arc::downgrade(stream),
        handler: Arc::new(handler),
        operation: Arc::new(operation),
        requests: Arc::new(QueryRequests::default()),
        state: PhantomData,
        metrics: metrics::EndpointMetrics::bind(
            stream.runtime_environment(),
            stream.endpoint_id(),
        )?,
    });
    stream.set_query_consumer(consumer.clone())?;
    Ok(consumer)
}

/// Connects a store operation to a Statement. The operation takes the connection
/// of the current transaction.
pub(crate) fn make_statement_consumer<HandlerState, T, R, E, H, O>(
    stream: &Arc<StatementStream<T, R, E>>,
    handler: Arc<H>,
    operation: O,
) -> RuntimeResult<()>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, R, E> + 'static,
    O: Operation<HandlerState, T, R, E, H> + 'static,
{
    let metrics = metrics::EndpointMetrics::bind_statement(
        stream.stream().environment(),
        stream.stream().name(),
        stream.operation(),
    )?;
    stream
        .query()
        .set_query_consumer(Arc::new(StatementConsumer {
            stream: Arc::downgrade(stream.query()),
            handler,
            operation,
            metrics,
            state: PhantomData,
        }))
}

struct StatementConsumer<HandlerState, T, R, E, H, O>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    stream: Weak<QueryStream<T, R, E>>,
    handler: Arc<H>,
    operation: O,
    metrics: Option<Arc<metrics::EndpointMetrics>>,
    state: PhantomData<fn(HandlerState)>,
}

impl<HandlerState, T, R, E, H, O> Consumer<T> for StatementConsumer<HandlerState, T, R, E, H, O>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, R, E> + 'static,
    O: Operation<HandlerState, T, R, E, H> + 'static,
{
    /// Runs on the task of the caller only: an abandoned Statement does not
    /// outlive its transaction.
    async fn consume(&self, context: MessageContext, value: Payload<T>) {
        if let Some(stream) = self.stream.upgrade() {
            process(
                &stream,
                self.handler.as_ref(),
                &self.operation,
                self.metrics.as_ref(),
                context.clone(),
                context.child(),
                value,
            )
            .await;
        }
    }
}

impl<HandlerState, T, R, E, H, O> Consumer<T> for EndpointConsumer<HandlerState, T, R, E, H, O>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, R, E> + 'static,
    O: Operation<HandlerState, T, R, E, H> + 'static,
{
    async fn consume(&self, context: MessageContext, value: Payload<T>) {
        let Some(stream) = self.stream.upgrade() else {
            return;
        };
        if self.requests.tasks.is_closed() {
            return;
        }
        // Cancellation belongs to this invocation, never to sibling graph work.
        let invocation = context.clone();
        let context = context.child();
        let cancellation = context.clone();
        let handler = Arc::clone(&self.handler);
        let operation = Arc::clone(&self.operation);
        let metrics = self.metrics.clone();
        let request = self.requests.tasks.track_future(async move {
            process(
                &stream,
                handler.as_ref(),
                operation.as_ref(),
                metrics.as_ref(),
                invocation,
                context,
                value,
            )
            .await;
        });
        CompleteOnDrop::new(cancellation, request).await;
    }
}

async fn process<HandlerState, T, R, E, H, O>(
    stream: &QueryStream<T, R, E>,
    handler: &H,
    operation: &O,
    metrics: Option<&Arc<metrics::EndpointMetrics>>,
    invocation: MessageContext,
    context: MessageContext,
    value: Payload<T>,
) where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: EndpointHandler<HandlerState, R, E>,
    O: Operation<HandlerState, T, R, E, H>,
{
    let _observation = metrics::Request::begin(metrics.cloned());
    let out = Collector::new(
        stream.stream().clone(),
        metrics.map(|m| m.results.clone()),
        invocation.clone(),
    );
    let errors = Collector::new(stream.error_stream().clone(), None, invocation.clone());
    let sc = StreamContext {
        stream: stream.stream(),
        collect: &out,
        errors: &errors,
    };
    let mut begun = match handler.begin_request(context.clone(), &sc).await {
        Err(error) => {
            if let Some(metrics) = metrics {
                metrics.outcome(&Err(error), context.is_cancelled());
            }
            return;
        }
        Ok(begun) => begun,
    };
    if let Some(error) = begun.error {
        if let Some(metrics) = metrics {
            metrics.outcome(&Err(error), begun.context.is_cancelled());
        }
        return;
    }
    let context = begun.context;
    let result = if context.is_cancelled() {
        Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "Query cancelled").into())
    } else {
        operation
            .execute(context.clone(), &sc, &mut begun.state, value, handler)
            .await
    };
    if let Some(metrics) = metrics {
        metrics.outcome(&result, context.is_cancelled());
    }
    handler
        .end_request(context, &sc, &result, Some(begun.state))
        .await;
    if let Err(error) = result {
        transaction::TransactionScope::retain(&invocation, error);
    }
}

/// Tracks Query finalizers as a service lifecycle component.
#[derive(Default)]
pub struct QueryRequests {
    tasks: tokio_util::task::TaskTracker,
}

impl<HandlerState, T, R, E, H, O> EndpointConsumer<HandlerState, T, R, E, H, O>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn requests(&self) -> Arc<QueryRequests> {
        Arc::clone(&self.requests)
    }
}

#[async_trait]
impl crate::runtime::environment::Lifecycle for QueryRequests {
    async fn start(&self, _context: MessageContext) -> RuntimeResult<()> {
        self.tasks.reopen();
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        self.tasks.close();
        tokio::select! {
            biased;
            _ = self.tasks.wait() => Ok(()),
            _ = context.cancelled() => Err(crate::runtime::environment::RuntimeError::Transport(
                "Query finalization deadline exceeded".into())),
        }
    }
}
