//! Business-facing contract of Transaction streams. It knows no store.

use std::{error::Error, fmt, future::Future, sync::Arc};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::runtime::{
    common::{MessageContext, Payload},
    substream_calls::SubStreamEntry,
};

/// The answer of a [TransactionCollector] to one result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionDecision {
    /// Wait for the next result.
    Continue,
    Commit,
    /// The call then returns `Ok`: a rollback is a decision, not a failure.
    Rollback,
}

/// How a call ended, for `end_request` of the transaction endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionOutcome {
    Committed,
    RolledBack,
    /// The call ran inside an enclosing transaction, which has not committed yet.
    Joined,
    /// Nothing was written.
    Failed,
    /// The commit was sent but not confirmed.
    Unknown,
}

/// Shared, because an enclosing call reports the same reason.
pub type TransactionErrorSource = Arc<dyn Error + Send + Sync>;

/// A failure of the transaction itself; the original error is the source.
/// The SDK never repeats a transaction: its body may act outside the store.
#[derive(Debug)]
#[non_exhaustive]
pub enum TransactionError {
    /// `begin_request` refused, or the store gave no transaction.
    NotStarted {
        transaction: String,
        source: TransactionErrorSource,
    },
    /// Commit was decided, but the transaction could no longer be committed.
    /// Nothing was written.
    Aborted {
        transaction: String,
        source: TransactionErrorSource,
    },
    /// Rejected because of another transaction. Nothing was written; the caller
    /// can repeat the call.
    Conflict {
        transaction: String,
        source: TransactionErrorSource,
    },
    /// The store rejected the commit. Nothing was written.
    CommitFailed {
        transaction: String,
        source: TransactionErrorSource,
    },
    /// The commit was sent but not confirmed: check the data before repeating
    /// the call.
    OutcomeUnknown {
        transaction: String,
        source: TransactionErrorSource,
    },
    /// The context ended, or the collector panicked, before a decision. The
    /// transaction was rolled back.
    NoDecision { transaction: String },
    /// An operation started after the transaction had ended.
    Closed { transaction: String },
    /// A Statement ran outside a transaction.
    Required { statement: String },
}

impl fmt::Display for TransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (transaction, kind, source) = match self {
            Self::NotStarted {
                transaction,
                source,
            } => (transaction, "transaction not started", Some(source)),
            Self::Aborted {
                transaction,
                source,
            } => (transaction, "transaction aborted", Some(source)),
            Self::Conflict {
                transaction,
                source,
            } => (transaction, "transaction conflict", Some(source)),
            Self::CommitFailed {
                transaction,
                source,
            } => (transaction, "transaction commit failed", Some(source)),
            Self::OutcomeUnknown {
                transaction,
                source,
            } => (transaction, "transaction outcome unknown", Some(source)),
            Self::NoDecision { transaction } => {
                (transaction, "transaction ended without a decision", None)
            }
            Self::Closed { transaction } => (transaction, "transaction closed", None),
            Self::Required { statement } => {
                return write!(
                    formatter,
                    "Statement {statement:?} runs only inside a Transaction"
                );
            }
        };
        write!(formatter, "Transaction {transaction:?}: {kind}")?;
        source.map_or(Ok(()), |source| write!(formatter, ": {source}"))
    }
}

impl Error for TransactionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NotStarted { source, .. }
            | Self::Aborted { source, .. }
            | Self::Conflict { source, .. }
            | Self::CommitFailed { source, .. }
            | Self::OutcomeUnknown { source, .. } => Some(source.as_ref()),
            Self::NoDecision { .. } | Self::Closed { .. } | Self::Required { .. } => None,
        }
    }
}

/// Receives the results of one Transaction call and decides how it ends.
///
/// It only decides: the SDK commits or rolls back after `out` has returned and
/// before `consume` returns, so reply to a client after `consume`. `out`
/// receives the context of the caller, outside the transaction, and must not use
/// the store. After the deadline it is still called, sees the ended context and
/// decides.
#[async_trait]
pub trait TransactionCollector<R>: Send + Sync
where
    R: Send + Sync + 'static,
{
    async fn out(&self, context: MessageContext, payload: Payload<R>) -> TransactionDecision;
}

pub struct TransactionCollectorFunc<F>(pub F);

#[async_trait]
impl<R, F, Fut> TransactionCollector<R> for TransactionCollectorFunc<F>
where
    R: Send + Sync + 'static,
    F: Fn(MessageContext, Payload<R>) -> Fut + Send + Sync,
    Fut: Future<Output = TransactionDecision> + Send,
{
    async fn out(&self, context: MessageContext, payload: Payload<R>) -> TransactionDecision {
        (self.0)(context, payload).await
    }
}

/// A service-local graph that runs inside a transaction, callable from business
/// code.
///
/// The caller leads it to an end: every path of the body brings a result, and
/// the collector decides. When the context ends without a decision, the
/// transaction is rolled back. A call inside another transaction of the same
/// store joins it: Commit then commits nothing by itself, and Rollback forbids
/// the outer commit.
///
/// Dropping the future of the call closes the connection, so nothing is
/// committed unless the commit had already been sent; `end_request` is then not
/// called. To limit a call use the deadline of its context, not a dropped future.
#[async_trait]
pub trait CallableTransaction<T, R>: Send + Sync
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
    async fn consume(
        &self,
        context: MessageContext,
        value: T,
        collector: Arc<dyn TransactionCollector<R>>,
    ) -> Result<(), TransactionError>;
}

/// A callable Transaction that knows its configuration. Business functions need
/// only [CallableTransaction].
pub trait TransactionHandle<T, R>: CallableTransaction<T, R> + SubStreamEntry
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
{
}

impl<T, R, H> TransactionHandle<T, R> for H
where
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    H: CallableTransaction<T, R> + SubStreamEntry,
{
}

/// The graph of one call, given to a [TransactionEndpoint].
#[async_trait]
pub trait TransactionBody<T>: Send + Sync
where
    T: Send + Sync + 'static,
{
    /// Returns `Continue` when nothing has decided. `context` carries the
    /// transaction, `caller_context` does not. `decided` is cancelled as soon as
    /// the decision is taken, which refuses operations that start later.
    async fn run(
        &self,
        context: MessageContext,
        caller_context: MessageContext,
        value: T,
        decided: CancellationToken,
    ) -> TransactionDecision;
}

/// Opens a transaction around a body and ends it. Implemented by the SDK for
/// each store.
#[async_trait]
pub trait TransactionEndpoint<T>: Send + Sync
where
    T: Send + Sync + 'static,
{
    async fn run_transaction(
        &self,
        context: MessageContext,
        value: T,
        body: &dyn TransactionBody<T>,
    ) -> Result<(), TransactionError>;
}
