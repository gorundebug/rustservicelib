// The public API deliberately carries the full stream, handler, payload, result,
// and error types so generated services retain compile-time type safety.
#![allow(
    clippy::type_complexity,
    reason = "strongly typed generated service APIs require these generic signatures"
)]

pub mod api;
pub mod dataquery;
pub mod datasink;
pub mod datasource;
pub mod operators;
pub mod runtime;
pub mod transformation;

pub use operators::SubStream;
pub use runtime::collector::{Collect, Collector};
pub use runtime::call_group::{CallError, CallResult};
pub use runtime::common::{
    CallableSubStream, SubStreamCollector, SubStreamCollectorFunc, SubStreamHandle,
};
pub use runtime::common::{Consumer, MessageContext, Payload, RuntimeStream};
pub use runtime::config::{
    CallGroupStreamConfig, CallMode, CallSemantics, InputStreamConfig, JoinStreamConfig, LinkConfig, MultiJoinStreamConfig,
    StatementStreamConfig, StreamConfig, SubStreamConfig, TransactionStreamConfig,
};
pub use runtime::schedule::{
    ScheduleBackend, ScheduleEndpointFunction, ScheduleTrigger, normalize_temporal_priority,
};
pub use runtime::stream::Stream;
pub use runtime::substream_calls::SubStreamEntry;
pub use runtime::transaction::{
    CallableTransaction, TransactionCollector, TransactionCollectorFunc, TransactionDecision,
    TransactionError, TransactionHandle, TransactionOutcome,
};
