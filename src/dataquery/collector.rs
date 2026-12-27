use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;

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
    emissions: Option<Emissions>,
}

/// Keeps results while the connection of a transaction is busy. Links are
/// synchronous by default, so the next operation may start inside an emission.
#[derive(Clone, Default)]
pub(crate) struct Emissions(Arc<Mutex<Vec<BoxFuture<'static, ()>>>>);

impl Emissions {
    pub(crate) async fn deliver(self) {
        let pending =
            std::mem::take(&mut *self.0.lock().expect("transaction emissions lock poisoned"));
        for emission in pending {
            emission.await;
        }
    }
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
            emissions: None,
        }
    }
    /// The same output, but every result waits in `emissions`.
    pub(crate) fn buffered(&self, emissions: &Emissions) -> Self {
        Self {
            inner: crate::runtime::collector::Collector::from_stream(self.stream().clone()),
            results: self.results.clone(),
            invocation: self.invocation.clone(),
            emissions: Some(emissions.clone()),
        }
    }
    pub(crate) fn invocation(&self) -> &MessageContext {
        &self.invocation
    }
    pub fn stream(&self) -> &Stream<T> {
        self.inner.stream()
    }
    pub async fn collect(&self, context: MessageContext, value: T) {
        self.emit(context, Payload::new(value)).await;
    }
    pub async fn emit(&self, _context: MessageContext, value: Payload<T>) {
        if let Some(counter) = &self.results {
            counter.inc();
        }
        let invocation = self.invocation.clone();
        let Some(emissions) = &self.emissions else {
            self.inner.emit(invocation, value).await;
            return;
        };
        let stream = self.stream().clone();
        emissions
            .0
            .lock()
            .expect("transaction emissions lock poisoned")
            .push(Box::pin(async move {
                crate::runtime::collector::Collector::from_stream(stream)
                    .emit(invocation, value)
                    .await;
            }));
    }
}
