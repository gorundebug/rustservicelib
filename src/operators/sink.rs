use crate::runtime::common::Stream as _;
use std::sync::Arc;

use super::error::ErrorStream;
use crate::runtime::{
    common::{ConstructionCell, Consumer, MessageContext, Payload, RuntimeStream},
    config::SinkStreamConfig,
    environment::{RuntimeEnvironment, RuntimeResult},
    stream::Stream,
};

pub struct SinkStream<T, E>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    id: i32,
    name: String,
    pipeline: String,
    component: String,
    endpoint_id: i32,
    sink_consumer: ConstructionCell<Arc<dyn crate::runtime::common::ErasedConsumer<T>>>,
    error_stream: Stream<E>,
}

impl<T, E> SinkStream<T, E>
where
    T: Send + Sync + 'static,
    // Go: SinkStream[T,E].errorConsumer — MakeErrorStream[E](id, env), fresh.
    E: Send + Sync + 'static,
{
    pub fn make(config: &SinkStreamConfig, source: &Stream<T>) -> RuntimeResult<Arc<Self>> {
        let sink = Self::new(config, source.environment().clone())?;
        source.try_set_consumer(Arc::clone(&sink), sink.id())?;
        Ok(sink)
    }

    pub fn new(
        config: &SinkStreamConfig,
        environment: RuntimeEnvironment,
    ) -> RuntimeResult<Arc<Self>> {
        environment.register_runtime_stream(config.stream.id);
        let error_stream = ErrorStream::new(&config.stream, environment)
            .stream()
            .clone();
        let id = config.stream.id;
        let sink_stream = Arc::new(Self {
            id,
            name: config.stream.name.clone(),
            pipeline: config.stream.pipeline.clone(),
            component: config.stream.component.clone(),
            endpoint_id: config.endpoint_id,
            sink_consumer: ConstructionCell::empty(),
            error_stream,
        });
        Ok(sink_stream)
    }
}

impl<T, E> SinkStream<T, E>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn endpoint_id(&self) -> i32 {
        self.endpoint_id
    }

    pub fn error_stream(&self) -> &Stream<E> {
        &self.error_stream
    }

    pub fn set_sink_consumer<C: Consumer<T> + 'static>(
        &self,
        consumer: Arc<C>,
    ) -> RuntimeResult<()> {
        self.sink_consumer.replace(consumer);
        Ok(())
    }
}

impl<T, E> crate::runtime::common::Stream for SinkStream<T, E>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn id(&self) -> i32 {
        self.id
    }

    fn name(&self) -> String {
        self.name.clone()
    }

    fn environment(&self) -> &dyn crate::runtime::environment::ServiceEnvironment {
        self.error_stream.runtime_environment()
    }
}

impl<T, E> RuntimeStream for SinkStream<T, E>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn runtime_environment(&self) -> &RuntimeEnvironment {
        self.error_stream.runtime_environment()
    }






    fn tracing_labels(&self) -> (&str, &str, &str) {
        (&self.name, &self.pipeline, &self.component)
    }
}

impl<T, E> Consumer<T> for SinkStream<T, E>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        let (context, span) = RuntimeStream::start_span(self, context, "stream.sink");
        if let Some(consumer) = self.sink_consumer.get() {
            crate::runtime::common::instrument_if_present!(
                consumer.consume(context, payload),
                span
            );
        }
    }
}

pub struct SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    result_stream: Stream<R>,
    endpoint_id: i32,
    sink_consumer: ConstructionCell<Arc<dyn crate::runtime::common::ErasedConsumer<T>>>,
    error_stream: Stream<E>,
}

impl<T, R, E> SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    // Go: SinkStreamWithResult[T,R,E] embeds ConsumedStream[R] via
    // MakeSerde[R](env); errorConsumer via MakeErrorStream[E](id, env). Both
    // R and E are fresh — neither is the sink's consumed input type T.
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn make(config: &SinkStreamConfig, source: &Stream<T>) -> RuntimeResult<Arc<Self>> {
        let sink = Self::new(config, source.environment().clone())?;
        source.try_set_consumer(Arc::clone(&sink), sink.result_stream.id())?;
        Ok(sink)
    }

    pub fn new(
        config: &SinkStreamConfig,
        environment: RuntimeEnvironment,
    ) -> RuntimeResult<Arc<Self>> {
        let result_stream = Stream::new(&config.stream, environment.clone());
        let error_stream = ErrorStream::new(&config.stream, environment)
            .stream()
            .clone();
        let sink_stream = Arc::new(Self {
            result_stream,
            endpoint_id: config.endpoint_id,
            sink_consumer: ConstructionCell::empty(),
            error_stream,
        });
        Ok(sink_stream)
    }
}

impl<T, R, E> SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn stream(&self) -> &Stream<R> {
        &self.result_stream
    }

    pub fn endpoint_id(&self) -> i32 {
        self.endpoint_id
    }

    pub fn error_stream(&self) -> &Stream<E> {
        &self.error_stream
    }

    pub fn set_sink_consumer<C: Consumer<T> + 'static>(
        &self,
        consumer: Arc<C>,
    ) -> RuntimeResult<()> {
        self.sink_consumer.replace(consumer);
        Ok(())
    }

    pub async fn consume_result(&self, context: MessageContext, payload: Payload<R>) {
        self.result_stream.emit(context, payload).await;
    }
}

impl<T, R, E> Consumer<T> for SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        let (context, span) = RuntimeStream::start_span(self, context, "stream.sink");
        if let Some(consumer) = self.sink_consumer.get() {
            crate::runtime::common::instrument_if_present!(
                consumer.consume(context, payload),
                span
            );
        }
    }
}

impl<T, R, E> crate::runtime::common::Stream for SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn id(&self) -> i32 {
        self.result_stream.id()
    }

    fn name(&self) -> String {
        self.result_stream.name()
    }

    fn environment(&self) -> &dyn crate::runtime::environment::ServiceEnvironment {
        self.result_stream.runtime_environment()
    }
}

impl<T, R, E> RuntimeStream for SinkStreamWithResult<T, R, E>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    fn runtime_environment(&self) -> &RuntimeEnvironment {
        self.result_stream.runtime_environment()
    }






    fn tracing_labels(&self) -> (&str, &str, &str) {
        self.result_stream.tracing_labels()
    }
}

impl<T> Stream<T>
where
    T: Send + Sync + 'static,
{
    pub fn sink<E>(&self, config: &SinkStreamConfig) -> RuntimeResult<Arc<SinkStream<T, E>>>
    where
        E: Send + Sync + 'static,
    {
        SinkStream::make(config, self)
    }

    pub fn sink_with_result<R, E>(
        &self,
        config: &SinkStreamConfig,
    ) -> RuntimeResult<Arc<SinkStreamWithResult<T, R, E>>>
    where
        R: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        SinkStreamWithResult::make(config, self)
    }
}

/// Create a sink before connecting its typed input and endpoint consumer.
pub fn create<T, E>(
    config: &SinkStreamConfig,
    environment: RuntimeEnvironment,
) -> RuntimeResult<Arc<SinkStream<T, E>>>
where
    T: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    SinkStream::new(config, environment)
}

/// Create a sink with a result output before attaching its consumers.
pub fn create_with_result<T, R, E>(
    config: &SinkStreamConfig,
    environment: RuntimeEnvironment,
) -> RuntimeResult<Arc<SinkStreamWithResult<T, R, E>>>
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    SinkStreamWithResult::new(config, environment)
}
