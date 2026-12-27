//! Transactions of storage adapters. This part does not know any store.

use std::{
    any::Any,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard};
use tokio_util::sync::CancellationToken;

use super::{BeginRequest, HandlerError, metrics};
use crate::{
    operators::TransactionStream,
    runtime::{
        common::{ContextKey, MessageContext},
        config::{PostgreSQLQueryOperation, QueryEndpointConfig, RuntimeEndpointConfig},
        environment::RuntimeResult,
        stream::Stream,
        transaction::{
            TransactionBody, TransactionDecision, TransactionEndpoint, TransactionError,
            TransactionErrorSource, TransactionOutcome,
        },
    },
};

/// Bounds COMMIT and ROLLBACK. They do not inherit the deadline of the call: a
/// decision taken after it is still executed.
const END_TIMEOUT: Duration = Duration::from_secs(5);

/// One open transaction on one connection; the scope calls it sequentially.
///
/// Dropping it must close the connection instead of returning it to the pool:
/// that happens when an operation or the end was interrupted.
#[async_trait]
pub(crate) trait NativeTransaction: Any + Send {
    /// The limit of one operation, zero for no limit.
    fn operation_timeout(&self) -> Duration;

    /// Fails with Aborted, Conflict, CommitFailed or OutcomeUnknown. The
    /// connection may return to the pool only when the store confirmed the end.
    async fn commit(self: Box<Self>) -> Result<(), TransactionError>;

    async fn rollback(self: Box<Self>) -> Result<(), HandlerError>;

    /// Translates the failure of one operation and tells whether the
    /// transaction can still be committed. Stores differ in this.
    async fn operation_error(&mut self, error: HandlerError) -> (HandlerError, bool);
}

/// What a storage adapter implements.
#[async_trait]
pub(crate) trait TransactionStore: Send + Sync + 'static {
    type Native: NativeTransaction;
    type Options: Send + Sync + 'static;

    /// The same value for all endpoints sharing one pool, such as its address.
    fn identity(&self) -> usize;

    /// Read for every call, so a changed configuration applies to the next one.
    fn options(&self, config: &QueryEndpointConfig) -> Self::Options;

    /// Refuses a nested call that needs more than the outer one gives.
    fn check_join(&self, outer: &Self::Options, inner: &Self::Options) -> Result<(), HandlerError>;

    /// `transaction` is the name for errors. The future is dropped when the
    /// context of the call ends.
    async fn begin(
        &self,
        transaction: &str,
        options: &Self::Options,
    ) -> Result<Self::Native, HandlerError>;
}

/// Framework access for one Transaction call.
pub struct TransactionContext<'a> {
    pub stream: &'a dyn crate::runtime::common::Stream,
}

/// The endpoint function of a Transaction.
#[async_trait]
pub trait TransactionHandler<HandlerState, T, Options>: Send + Sync
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    Options: Send + Sync + 'static,
{
    /// Runs before the transaction opens. It may change the options, return a
    /// context with a deadline, or refuse by an error; then nothing is started
    /// and `end_request` is not called.
    async fn begin_request(
        &self,
        context: MessageContext,
        tc: &TransactionContext<'_>,
        value: &T,
        options: &mut Options,
    ) -> Result<BeginRequest<HandlerState>, HandlerError>;

    /// Runs after the end, before the call returns.
    async fn end_request(
        &self,
        context: MessageContext,
        tc: &TransactionContext<'_>,
        outcome: TransactionOutcome,
        error: Option<&TransactionError>,
        state: HandlerState,
    );
}

/// The failure that forbids the commit. The original error first belongs to the
/// operation; `retain` stores it here after the application has seen it.
struct Failure {
    error: TransactionErrorSource,
    /// Where the original error lives until then.
    original: Option<usize>,
}

#[derive(Default)]
struct RootState {
    failure: Option<Failure>,
    /// The call was dropped: nobody will end the transaction.
    abandoned: bool,
}

/// One native transaction. The lock queues its operations.
struct Root {
    store: usize,
    name: String,
    options: Box<dyn Any + Send + Sync>,
    /// Absent after the end or after an interrupted operation.
    native: AsyncMutex<Option<Box<dyn NativeTransaction>>>,
    state: Mutex<RootState>,
}

fn reason(error: impl Into<HandlerError>) -> TransactionErrorSource {
    error.into().into()
}

fn address(error: &HandlerError) -> usize {
    std::ptr::from_ref(error.as_ref()).cast::<()>() as usize
}

impl Root {
    fn state(&self) -> std::sync::MutexGuard<'_, RootState> {
        self.state.lock().expect("transaction state lock poisoned")
    }

    /// The first failure is the reason; later ones only follow from it.
    fn fail(&self, error: impl Into<HandlerError>, original: Option<usize>) {
        self.state().failure.get_or_insert_with(|| Failure {
            error: reason(error),
            original,
        });
    }

    fn failed(&self) -> bool {
        self.state().failure.is_some()
    }

    /// Closes the connection of a dropped call, or leaves it to the operation
    /// that is still using it.
    fn reap(&self) {
        if self.state().abandoned
            && let Ok(mut native) = self.native.try_lock()
        {
            native.take();
        }
    }
}

static CURRENT: LazyLock<ContextKey<TransactionScope>> = LazyLock::new(ContextKey::new);
static EXECUTING: LazyLock<ContextKey<Executing>> = LazyLock::new(ContextKey::new);

/// The operations whose functions are running in an invocation.
struct Executing {
    root: Arc<Root>,
    outer: Option<Arc<Executing>>,
}

/// The part of a transaction owned by one call. A nested call on the same store
/// has its own scope over the same root.
pub(crate) struct TransactionScope {
    root: Arc<Root>,
    /// Cancelled when the call of this scope has decided.
    decided: CancellationToken,
    outer: Option<Arc<TransactionScope>>,
}

impl TransactionScope {
    fn of(context: &MessageContext) -> Option<Arc<Self>> {
        context.local_value(&CURRENT)
    }

    fn enclosing(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |scope| scope.outer.as_deref())
    }

    /// The open transaction of a store in this invocation.
    pub(crate) fn find(context: &MessageContext, store: usize) -> Option<Arc<Self>> {
        let mut scope = Self::of(context);
        while let Some(current) = scope {
            if current.root.store == store {
                return Some(current);
            }
            scope = current.outer.clone();
        }
        None
    }

    /// The innermost transaction, which selects the connection of a Statement.
    pub(crate) fn require(
        context: &MessageContext,
        statement: String,
    ) -> Result<Arc<Self>, TransactionError> {
        Self::of(context).ok_or(TransactionError::Required { statement })
    }

    /// Keeps the original error of the operation that forbade the commit.
    pub(crate) fn retain(context: &MessageContext, error: HandlerError) {
        let Some(scope) = Self::of(context) else {
            return;
        };
        let original = Some(address(&error));
        for scope in scope.enclosing() {
            if let Some(failure) = &mut scope.root.state().failure
                && failure.original == original
            {
                failure.error = error.into();
                failure.original = None;
                return;
            }
        }
    }

    fn check_open(&self) -> Result<(), TransactionError> {
        let closed = self
            .enclosing()
            .any(|scope| Arc::ptr_eq(&scope.root, &self.root) && scope.decided.is_cancelled());
        if closed {
            return Err(TransactionError::Closed {
                transaction: self.root.name.clone(),
            });
        }
        Ok(())
    }

    /// Turns a certain deadlock into an error: a function that holds the
    /// connection waits for work that needs the same connection.
    fn check_not_inside_operation(&self, context: &MessageContext) -> Result<(), HandlerError> {
        let executing = context.local_value(&EXECUTING);
        if std::iter::successors(executing.as_deref(), |entry| entry.outer.as_deref())
            .any(|entry| Arc::ptr_eq(&entry.root, &self.root))
        {
            return Err(format!(
                "operation of Transaction {:?} calls the same transaction before it has finished",
                self.root.name
            )
            .into());
        }
        Ok(())
    }

    /// Takes the connection for one operation. `caller` is the context of the
    /// invocation, `context` of the request.
    pub(crate) async fn operation(
        &self,
        caller: &MessageContext,
        context: MessageContext,
    ) -> Result<ScopedOperation<'_>, HandlerError> {
        self.check_not_inside_operation(caller)?;
        self.check_open()?;
        let native = tokio::select! {
            biased;
            _ = context.cancelled() => return Err(ended()),
            native = self.root.native.lock() => native,
        };
        // Built first: from here the drop of the operation closes the connection
        // of a dropped call.
        let mut operation = ScopedOperation {
            root: &self.root,
            native: Some(native),
            context,
            settled: true,
        };
        self.check_open()?;
        let Some(native) = operation.native.as_deref().and_then(Option::as_ref) else {
            return Err(TransactionError::Aborted {
                transaction: self.root.name.clone(),
                source: reason("an interrupted operation closed the connection"),
            }
            .into());
        };
        let timeout = native.operation_timeout();
        let executing = Executing {
            root: Arc::clone(&self.root),
            outer: caller.local_value(&EXECUTING),
        };
        let mut context = operation
            .context
            .clone()
            .with_local_value(&EXECUTING, Arc::new(executing));
        if !timeout.is_zero() {
            context = context.with_timeout_limit(timeout);
        }
        operation.context = context;
        operation.settled = false;
        Ok(operation)
    }
}

fn ended() -> HandlerError {
    std::io::Error::new(std::io::ErrorKind::Interrupted, "the context has ended").into()
}

/// One operation that holds the connection. Dropping it before `finish` closes
/// the connection, because its state is not known.
pub(crate) struct ScopedOperation<'a> {
    root: &'a Root,
    native: Option<MutexGuard<'a, Option<Box<dyn NativeTransaction>>>>,
    context: MessageContext,
    settled: bool,
}

impl ScopedOperation<'_> {
    /// Bounded by the operation timeout of the store.
    pub(crate) fn context(&self) -> MessageContext {
        self.context.clone()
    }

    pub(crate) fn native<Native: NativeTransaction>(
        &mut self,
    ) -> Result<&mut Native, HandlerError> {
        let native: Option<&mut dyn Any> = self
            .native
            .as_deref_mut()
            .and_then(Option::as_mut)
            .map(|native| native.as_mut() as &mut dyn Any);
        native
            .and_then(|native| native.downcast_mut())
            .ok_or_else(|| {
                format!(
                    "the operation does not belong to the store of Transaction {:?}",
                    self.root.name
                )
                .into()
            })
    }

    /// Releases the connection for the next operation.
    pub(crate) async fn finish(
        mut self,
        result: Result<(), HandlerError>,
    ) -> Result<(), HandlerError> {
        let result = match (result, self.native.as_deref_mut().and_then(Option::as_mut)) {
            (Err(error), Some(native)) => {
                let (error, usable) = native.operation_error(error).await;
                if !usable {
                    self.root.fail(error.to_string(), Some(address(&error)));
                }
                Err(error)
            }
            (result, _) => result,
        };
        self.settled = true;
        result
    }
}

impl Drop for ScopedOperation<'_> {
    fn drop(&mut self) {
        if !self.settled {
            if let Some(native) = self.native.as_deref_mut() {
                native.take();
            }
            self.root.fail("an operation was interrupted", None);
        }
        // Unlock before looking at the flag: the dropped call sets it first and
        // tries the lock then, so one of the two closes the connection.
        self.native = None;
        self.root.reap();
    }
}

/// Ends a call whose future was dropped or panicked.
struct OpenCall {
    scope: Arc<TransactionScope>,
    joined: bool,
    finished: bool,
}

impl Drop for OpenCall {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.scope.decided.cancel();
        let root = &self.scope.root;
        if self.joined {
            root.fail("a nested Transaction was interrupted", None);
        } else {
            root.state().abandoned = true;
            root.reap();
        }
    }
}

type Ending = (TransactionOutcome, Option<TransactionError>);

struct Endpoint<T: Send + Sync + 'static, S, H, HandlerState> {
    stream: Stream<T>,
    endpoint_id: i32,
    store: S,
    handler: H,
    metrics: Option<Arc<metrics::EndpointMetrics>>,
    state: std::marker::PhantomData<fn(HandlerState)>,
}

#[async_trait]
impl<T, S, H, HandlerState> TransactionEndpoint<T> for Endpoint<T, S, H, HandlerState>
where
    T: Send + Sync + 'static,
    S: TransactionStore,
    H: TransactionHandler<HandlerState, T, S::Options>,
    HandlerState: Send + 'static,
{
    async fn run_transaction(
        &self,
        context: MessageContext,
        value: T,
        body: &dyn TransactionBody<T>,
    ) -> Result<(), TransactionError> {
        let _observation = metrics::Request::begin(self.metrics.clone());
        let result = self.run(context.clone(), value, body).await;
        if let (Err(_), Some(metrics)) = (&result, &self.metrics) {
            metrics.failed(context.is_cancelled());
        }
        result
    }
}

impl<T, S, H, HandlerState> Endpoint<T, S, H, HandlerState>
where
    T: Send + Sync + 'static,
    S: TransactionStore,
    H: TransactionHandler<HandlerState, T, S::Options>,
    HandlerState: Send + 'static,
{
    fn not_started(&self, source: HandlerError) -> TransactionError {
        TransactionError::NotStarted {
            transaction: self.stream.name(),
            source: source.into(),
        }
    }

    async fn run(
        &self,
        invocation: MessageContext,
        value: T,
        body: &dyn TransactionBody<T>,
    ) -> Result<(), TransactionError> {
        let tc = TransactionContext {
            stream: &self.stream,
        };
        let mut options = self.options().map_err(|error| self.not_started(error))?;
        let begun = self
            .handler
            .begin_request(invocation.clone(), &tc, &value, &mut options)
            .await
            .and_then(|mut begun| match begun.error.take() {
                Some(error) => Err(error),
                None => Ok(begun),
            })
            .map_err(|error| self.not_started(error))?;
        let (outcome, error) = self
            .call(invocation, begun.context.clone(), options, value, body)
            .await;
        self.handler
            .end_request(begun.context, &tc, outcome, error.as_ref(), begun.state)
            .await;
        error.map_or(Ok(()), Err)
    }

    fn options(&self) -> Result<S::Options, HandlerError> {
        let config = self
            .stream
            .environment()
            .runtime_config()
            .endpoint_by_id(self.endpoint_id);
        match config.as_deref() {
            Some(RuntimeEndpointConfig::Query(config))
                if config.query_operation == PostgreSQLQueryOperation::Transaction =>
            {
                if !config.enabled {
                    return Err(format!("endpoint {:?} is disabled", config.name).into());
                }
                Ok(self.store.options(config))
            }
            _ => Err("the transaction endpoint is not configured".into()),
        }
    }

    /// `invocation` carries the enclosing transactions; a handler may return
    /// another context.
    async fn open(
        &self,
        invocation: &MessageContext,
        context: &MessageContext,
        options: S::Options,
    ) -> Result<OpenCall, HandlerError> {
        let outer = TransactionScope::find(invocation, self.store.identity());
        let joined = outer.is_some();
        let root = match outer {
            Some(outer) => {
                outer.check_not_inside_operation(invocation)?;
                outer.check_open()?;
                let current = outer
                    .root
                    .options
                    .downcast_ref::<S::Options>()
                    .ok_or("the enclosing transaction has other options")?;
                self.store.check_join(current, &options)?;
                Arc::clone(&outer.root)
            }
            None => {
                let name = self.stream.name();
                let native = tokio::select! {
                    biased;
                    _ = context.cancelled() => return Err(ended()),
                    native = self.store.begin(&name, &options) => native?,
                };
                Arc::new(Root {
                    store: self.store.identity(),
                    name,
                    options: Box::new(options),
                    native: AsyncMutex::new(Some(Box::new(native))),
                    state: Mutex::default(),
                })
            }
        };
        Ok(OpenCall {
            scope: Arc::new(TransactionScope {
                root,
                decided: CancellationToken::new(),
                outer: TransactionScope::of(invocation),
            }),
            joined,
            finished: false,
        })
    }

    async fn call(
        &self,
        invocation: MessageContext,
        context: MessageContext,
        options: S::Options,
        value: T,
        body: &dyn TransactionBody<T>,
    ) -> Ending {
        let mut call = match self.open(&invocation, &context, options).await {
            Ok(call) => call,
            Err(error) => {
                return (TransactionOutcome::Failed, Some(self.not_started(error)));
            }
        };
        let scope = Arc::clone(&call.scope);
        let decision = body
            .run(
                context
                    .clone()
                    .with_local_value(&CURRENT, Arc::clone(&scope)),
                context.clone(),
                value,
                scope.decided.clone(),
            )
            .await;
        // Waits for the operation that is executing; later ones are refused.
        scope.decided.cancel();
        let mut native = scope.root.native.lock().await;
        let (outcome, error) = if call.joined {
            self.finish_joined(&scope.root, decision)
        } else {
            self.finish_root(&context, &scope.root, native.take(), decision)
                .await
        };
        drop(native);
        call.finished = true;
        if decision == TransactionDecision::Continue && error.is_none() {
            return (
                outcome,
                Some(TransactionError::NoDecision {
                    transaction: self.stream.name(),
                }),
            );
        }
        (outcome, error)
    }

    fn aborted(&self, root: &Root) -> Ending {
        let source = match &root.state().failure {
            Some(failure) => Arc::clone(&failure.error),
            None => reason("the transaction has no connection"),
        };
        (
            TransactionOutcome::Failed,
            Some(TransactionError::Aborted {
                transaction: self.stream.name(),
                source,
            }),
        )
    }

    fn finish_joined(&self, root: &Root, decision: TransactionDecision) -> Ending {
        if decision != TransactionDecision::Commit {
            root.fail(
                format!(
                    "nested Transaction {:?} was rolled back",
                    self.stream.name()
                ),
                None,
            );
            return (TransactionOutcome::RolledBack, None);
        }
        if root.failed() {
            return self.aborted(root);
        }
        (TransactionOutcome::Joined, None)
    }

    async fn finish_root(
        &self,
        context: &MessageContext,
        root: &Root,
        native: Option<Box<dyn NativeTransaction>>,
        decision: TransactionDecision,
    ) -> Ending {
        let commit = decision == TransactionDecision::Commit;
        let Some(native) = native else {
            return if commit {
                self.aborted(root)
            } else {
                (TransactionOutcome::RolledBack, None)
            };
        };
        if commit && !root.failed() {
            return self.commit(native).await;
        }
        self.rollback(context, native).await;
        if commit {
            self.aborted(root)
        } else {
            (TransactionOutcome::RolledBack, None)
        }
    }

    async fn commit(&self, native: Box<dyn NativeTransaction>) -> Ending {
        let result = tokio::time::timeout(END_TIMEOUT, native.commit())
            .await
            .unwrap_or_else(|elapsed| {
                Err(TransactionError::OutcomeUnknown {
                    transaction: self.stream.name(),
                    source: Arc::new(elapsed),
                })
            });
        match result {
            Ok(()) => (TransactionOutcome::Committed, None),
            Err(error) => (
                match error {
                    TransactionError::OutcomeUnknown { .. } => TransactionOutcome::Unknown,
                    _ => TransactionOutcome::Failed,
                },
                Some(error),
            ),
        }
    }

    async fn rollback(&self, context: &MessageContext, native: Box<dyn NativeTransaction>) {
        let result = tokio::time::timeout(END_TIMEOUT, native.rollback())
            .await
            .unwrap_or_else(|elapsed| Err(elapsed.into()));
        if let Err(error) = result {
            // The connection is closed, so the store rolls back by itself.
            tracing::warn!(
                transaction = self.stream.name(),
                stream_id = context.stream_id(),
                %error,
                "Transaction rollback was not confirmed, the connection is closed"
            );
        }
    }
}

/// Connects a store to a Transaction.
pub(crate) fn make_transaction_endpoint<HandlerState, T, R, S, H>(
    stream: &TransactionStream<T, R>,
    store: S,
    handler: H,
) -> RuntimeResult<()>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    S: TransactionStore,
    H: TransactionHandler<HandlerState, T, S::Options> + 'static,
{
    let metrics =
        metrics::EndpointMetrics::bind(stream.stream().environment(), stream.endpoint_id())?;
    stream.set_transaction_endpoint(Arc::new(Endpoint {
        stream: stream.stream().clone(),
        endpoint_id: stream.endpoint_id(),
        store,
        handler,
        metrics,
        state: std::marker::PhantomData,
    }))
}
