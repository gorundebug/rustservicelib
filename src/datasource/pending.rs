//! Finds the request that waits for a pipeline result.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::runtime::common::{ContextKey, MessageContext};

/// The messages of one source endpoint that wait for a result.
///
/// Several messages of one upstream request carry the same stream ID, so the ID
/// alone does not identify a request. `bind` stores the identity of the request
/// in the context, and a result finds exactly the request it belongs to. A reply
/// which comes back through another transport has a new context: it is matched by
/// the stream ID, provided that only one request waits with this ID.
pub(crate) struct WaitingRequests<Q> {
    key: ContextKey<u64>,
    next: AtomicU64,
    by_stream: Mutex<HashMap<String, Vec<(u64, Arc<Q>)>>>,
}

impl<Q> WaitingRequests<Q> {
    pub(crate) fn new() -> Self {
        Self {
            key: ContextKey::new(),
            next: AtomicU64::new(0),
            by_stream: Mutex::new(HashMap::new()),
        }
    }

    /// Registers the request and returns the context its messages must use.
    pub(crate) fn bind(
        &self,
        context: MessageContext,
        stream_id: &str,
        request: &Arc<Q>,
    ) -> MessageContext {
        let identity = self.next.fetch_add(1, Ordering::Relaxed);
        self.by_stream
            .lock()
            .expect("waiting requests lock poisoned")
            .entry(stream_id.to_owned())
            .or_default()
            .push((identity, Arc::clone(request)));
        context.with_local_value(&self.key, Arc::new(identity))
    }

    /// Forgets a finished request. Late results no longer find it.
    pub(crate) fn remove(&self, stream_id: &str, request: &Arc<Q>) {
        let mut by_stream = self
            .by_stream
            .lock()
            .expect("waiting requests lock poisoned");
        if let Some(waiting) = by_stream.get_mut(stream_id) {
            waiting.retain(|(_, current)| !Arc::ptr_eq(current, request));
            if waiting.is_empty() {
                by_stream.remove(stream_id);
            }
        }
    }

    /// Returns the waiting request for a result, or `None` when there is none.
    pub(crate) fn find(&self, context: &MessageContext, endpoint: &str) -> Option<Arc<Q>> {
        let stream_id = context.stream_id()?;
        let by_stream = self
            .by_stream
            .lock()
            .expect("waiting requests lock poisoned");
        let waiting = by_stream.get(stream_id)?;
        if let Some(bound) = context.local_value(&self.key) {
            return waiting
                .iter()
                .find(|(identity, _)| *identity == *bound)
                .map(|(_, request)| Arc::clone(request));
        }
        if let [(_, only)] = waiting.as_slice() {
            return Some(Arc::clone(only));
        }
        tracing::error!(
            endpoint,
            stream_id,
            "result cannot be matched: {} requests wait with the same stream ID",
            waiting.len()
        );
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn results_find_their_own_request() {
        let waiting = WaitingRequests::new();
        let (first, second) = (Arc::new("first"), Arc::new("second"));
        let reply = MessageContext::new().with_stream_id("shared");
        let find = |context: &MessageContext| waiting.find(context, "input").map(|found| *found);

        let first_context = waiting.bind(reply.clone(), "shared", &first);
        assert_eq!(find(&reply), Some("first"));
        let second_context = waiting.bind(reply.clone(), "shared", &second);
        assert_eq!(find(&first_context), Some("first"));
        assert_eq!(find(&second_context), Some("second"));
        assert_eq!(find(&reply), None, "an ambiguous reply must not be guessed");

        waiting.remove("shared", &first);
        assert_eq!(find(&first_context), None, "a late result must be dropped");
        assert_eq!(find(&reply), Some("second"));
        waiting.remove("shared", &second);
        assert!(waiting.by_stream.lock().unwrap().is_empty());
    }
}
