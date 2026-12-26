use std::{marker::PhantomData, sync::Arc};

use crate::runtime::{
    collector::{Collect, Collector},
    common::{Consumer, MessageContext, Payload},
    config::ConvertStreamConfig,
    environment::{RuntimeEnvironment, RuntimeResult},
    stream::Stream,
};

pub fn create<R: Send + Sync + 'static>(
    config: &ConvertStreamConfig,
    environment: RuntimeEnvironment,
) -> Stream<R> {
    Stream::new(&config.stream, environment)
}

/// The From bound validates the conversion at compile time. Shared input
/// payloads use the standard Payload ownership semantics.
pub struct ConvertStream<T, R: Send + Sync + 'static, C = Collector<R>> {
    output: Stream<R>,
    collector: C,
    input: PhantomData<fn(T)>,
}

impl<T, R> ConvertStream<T, R>
where
    T: Clone + Send + Sync + 'static,
    R: From<T> + Send + Sync + 'static,
{
    pub fn make(config: &ConvertStreamConfig, source: &Stream<T>) -> RuntimeResult<Stream<R>> {
        let output = create(config, source.environment().clone());
        let operator = Arc::new(Self::from_collector(output.collector()));
        source.try_set_consumer(operator, output.id())?;
        Ok(output)
    }

    pub fn from_collector<C: Collect<R>>(
        collector: Collector<R, C>,
    ) -> ConvertStream<T, R, Collector<R, C>> {
        ConvertStream {
            output: collector.stream().clone(),
            collector,
            input: PhantomData,
        }
    }
}

impl<T, R, C> Consumer<T> for ConvertStream<T, R, C>
where
    T: Clone + Send + Sync + 'static,
    R: From<T> + Send + Sync + 'static,
    C: Collect<R>,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        let (context, span) = self.output.start_span(context, "stream.convert");
        crate::runtime::common::instrument_if_present!(
            self.collector.out(context, R::from(payload.into_value())),
            span,
        );
    }
}

impl<T: Clone + Send + Sync + 'static> Stream<T> {
    pub fn convert<R: From<T> + Send + Sync + 'static>(
        &self,
        config: &ConvertStreamConfig,
    ) -> RuntimeResult<Stream<R>> {
        ConvertStream::make(config, self)
    }
}
