use crate::runtime::{
    common::{MessageContext, Payload},
    environment::metrics::Int64Counter,
    stream::Stream,
};

/// Query-local collector. Delegates to the ordinary graph collector, without
/// adding instrumentation to non-Query streams or changing link scheduling.
/// Delivery inherits the original invocation context, not a native operation's
/// child context that the adapter/handler releases before queued work runs.
pub struct Collector<T: Send + Sync + 'static> {
    inner: crate::runtime::collector::Collector<T>,
    results: Option<Int64Counter>,
    invocation: MessageContext,
}
impl<T: Send + Sync + 'static> Collector<T> {
    pub(crate) fn new(
        stream: Stream<T>,
        results: Option<Int64Counter>,
        invocation: MessageContext,
    ) -> Self {
        Self {
            inner: crate::runtime::collector::Collector::from_stream(stream),
            results,
            invocation,
        }
    }
    pub fn stream(&self) -> &Stream<T> {
        self.inner.stream()
    }
    pub async fn collect(&self, _context: MessageContext, value: T) {
        if let Some(counter) = &self.results {
            counter.inc();
        }
        self.inner.collect(self.invocation.clone(), value).await;
    }
    pub async fn emit(&self, _context: MessageContext, value: Payload<T>) {
        if let Some(counter) = &self.results {
            counter.inc();
        }
        self.inner.emit(self.invocation.clone(), value).await;
    }
}
