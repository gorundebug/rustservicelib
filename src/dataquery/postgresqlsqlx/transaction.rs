//! Transactions of one PostgreSQL pool.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use sqlx::{Executor, PgConnection, PgPool, Postgres, pool::PoolConnection};

use super::{
    super::{
        HandlerError, HandlerResult, Operation, StreamContext, TransactionHandler,
        collector::Emissions,
        transaction::{NativeTransaction, ScopedOperation, TransactionScope, TransactionStore},
    },
    Connector, ExecuteHandler, RowsHandler, cancelled, execute_query, fetch_rows, handle_execute,
};
use crate::{
    operators::{StatementStream, TransactionStream},
    runtime::{
        common::{MessageContext, Payload},
        config::{QueryEndpointConfig, TransactionIsolationLevel},
        environment::RuntimeResult,
        transaction::TransactionError,
    },
};

/// How long the check after a failed operation may take. It also reads the rest
/// of an unfinished result.
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Read from the endpoint for every call; `begin_request` may change them.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TransactionOptions {
    /// No level keeps the default of the database.
    pub isolation_level: Option<TransactionIsolationLevel>,
    pub read_only: bool,
}

impl TransactionOptions {
    fn begin_sql(&self) -> String {
        let level = match self.isolation_level {
            None => "",
            Some(TransactionIsolationLevel::ReadCommitted) => " ISOLATION LEVEL READ COMMITTED",
            Some(TransactionIsolationLevel::RepeatableRead) => " ISOLATION LEVEL REPEATABLE READ",
            Some(TransactionIsolationLevel::Serializable) => " ISOLATION LEVEL SERIALIZABLE",
        };
        let access = if self.read_only { " READ ONLY" } else { "" };
        format!("BEGIN{level}{access}")
    }
}

/// The state of an answer of the server; none when it gave no answer.
fn sql_state(error: &sqlx::Error) -> Option<String> {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned())
}

/// No answer, a connection failure or a server that is shutting down.
fn is_connection_lost(state: Option<&str>) -> bool {
    state.is_none_or(|state| state.starts_with("08") || state.starts_with("57P"))
}

fn is_conflict(state: Option<&str>) -> bool {
    matches!(state, Some("40001" | "40P01")) // serialization failure, deadlock
}

/// The connection of one open transaction. Its drop closes the connection, and
/// the server then rolls back.
struct PostgreSQLTransaction {
    name: String,
    connection: Option<PoolConnection<Postgres>>,
    operation_timeout: Duration,
    /// A statement was sent and its end was not read.
    interrupted: bool,
}

impl PostgreSQLTransaction {
    fn connection(&mut self) -> &mut PgConnection {
        self.connection
            .as_mut()
            .expect("an open transaction has a connection")
    }

    fn release(mut self) {
        drop(self.connection.take());
    }

    fn commit_error(&self, error: sqlx::Error) -> TransactionError {
        let state = sql_state(&error);
        let state = state.as_deref();
        let transaction = self.name.clone();
        let source = match state {
            Some("25P01") => {
                HandlerError::from("an operation ended the transaction with its own SQL").into()
            }
            _ => Arc::new(error) as _,
        };
        match state {
            // The transaction had failed before the commit.
            Some("25P02") => TransactionError::Aborted {
                transaction,
                source,
            },
            state if is_conflict(state) => TransactionError::Conflict {
                transaction,
                source,
            },
            // 40003: the server itself does not know the completion.
            Some("25P01" | "40003") => TransactionError::OutcomeUnknown {
                transaction,
                source,
            },
            state if is_connection_lost(state) => TransactionError::OutcomeUnknown {
                transaction,
                source,
            },
            _ => TransactionError::CommitFailed {
                transaction,
                source,
            },
        }
    }
}

impl Drop for PostgreSQLTransaction {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            drop(connection.detach());
        }
    }
}

#[async_trait]
impl NativeTransaction for PostgreSQLTransaction {
    fn operation_timeout(&self) -> Duration {
        self.operation_timeout
    }

    async fn commit(mut self: Box<Self>) -> Result<(), TransactionError> {
        // PostgreSQL answers COMMIT of a failed or an already ended transaction
        // without an error, and SQLx hides the answer. A savepoint is refused in
        // both cases, and COMMIT is then not executed.
        let result = self
            .connection()
            .execute("SAVEPOINT sa_commit; COMMIT")
            .await;
        match result {
            Ok(_) => {
                self.release();
                Ok(())
            }
            Err(error) => {
                let error = self.commit_error(error);
                // Only these answers prove that the connection can be reused.
                if matches!(
                    error,
                    TransactionError::Conflict { .. } | TransactionError::CommitFailed { .. }
                ) {
                    self.release();
                }
                Err(error)
            }
        }
    }

    async fn rollback(mut self: Box<Self>) -> HandlerResult {
        if !self.interrupted {
            self.connection().execute("ROLLBACK").await?;
            self.release();
        }
        Ok(())
    }

    async fn operation_error(&mut self, error: HandlerError) -> (HandlerError, bool) {
        let conflict = error
            .downcast_ref::<sqlx::Error>()
            .is_some_and(|error| is_conflict(sql_state(error).as_deref()));
        let error = if conflict {
            TransactionError::Conflict {
                transaction: self.name.clone(),
                source: error.into(),
            }
            .into()
        } else {
            error
        };
        if self.interrupted {
            return (error, false);
        }
        // The server refuses this in a failed transaction.
        self.interrupted = true;
        let check = tokio::time::timeout(CHECK_TIMEOUT, self.connection().execute("SELECT 1"));
        let answer = check.await;
        let usable = matches!(answer, Ok(Ok(_)));
        self.interrupted = match answer {
            Ok(Ok(_)) => false,
            Ok(Err(error)) => is_connection_lost(sql_state(&error).as_deref()),
            Err(_) => true,
        };
        (error, usable)
    }
}

/// The address of the pool: the options live inside it.
fn identity(pool: &PgPool) -> usize {
    std::ptr::from_ref(pool.options()) as usize
}

/// The open transaction that a Query of this pool joins.
pub(super) fn joined<R, E>(
    sc: &StreamContext<'_, R, E>,
    pool: &PgPool,
) -> Option<Arc<TransactionScope>>
where
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    TransactionScope::find(sc.invocation(), identity(pool))
}

/// Runs one operation on the connection of a transaction. The results leave
/// after the connection is free, so the next operation may start inside them.
macro_rules! run {
    ($scope:expr, $context:expr, $sc:expr, |$native:ident, $bounded:ident, $buffered:ident| $body:expr) => {{
        let mut operation = $scope.operation($sc.invocation(), $context).await?;
        let emissions = Emissions::default();
        let (collect, errors) = (
            $sc.collect.buffered(&emissions),
            $sc.errors.buffered(&emissions),
        );
        let $buffered = &StreamContext {
            stream: $sc.stream,
            collect: &collect,
            errors: &errors,
        };
        let $bounded = &operation.context();
        let result = async {
            let $native = native(&mut operation)?;
            $body
        }
        .await;
        let result = operation.finish(result).await;
        emissions.deliver().await;
        result
    }};
}

fn native<'a>(
    operation: &'a mut ScopedOperation<'_>,
) -> Result<&'a mut PostgreSQLTransaction, HandlerError> {
    operation.native::<PostgreSQLTransaction>()
}

pub(super) async fn rows<HandlerState, T, R, E, H>(
    scope: &TransactionScope,
    context: MessageContext,
    sc: &StreamContext<'_, R, E>,
    state: &mut HandlerState,
    value: Payload<T>,
    handler: &H,
) -> HandlerResult
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: RowsHandler<HandlerState, T, R, E>,
{
    run!(scope, context, sc, |native, context, sc| {
        let query = handler
            .build_query(context.clone(), sc, state, value)
            .await?;
        if context.is_cancelled() {
            return Err(cancelled());
        }
        let result = fetch_rows(native.connection(), context, sc, state, query, handler).await;
        // The end of the context may leave an answer unread.
        native.interrupted = result.is_err() && context.is_cancelled();
        result
    })
}

pub(super) async fn execute<HandlerState, T, R, E, H>(
    scope: &TransactionScope,
    context: MessageContext,
    sc: &StreamContext<'_, R, E>,
    state: &mut HandlerState,
    value: Payload<T>,
    handler: &H,
) -> HandlerResult
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    H: ExecuteHandler<HandlerState, T, R, E>,
{
    run!(scope, context, sc, |native, context, sc| {
        let query = handler
            .build_query(context.clone(), sc, state, value)
            .await?;
        if context.is_cancelled() {
            return Err(cancelled());
        }
        let result = execute_query(native.connection(), context, query).await;
        native.interrupted = result.is_err() && context.is_cancelled();
        handle_execute(context, sc, state, result?, handler).await
    })
}

macro_rules! statement {
    ($operation:ident, $handler:ident, $run:ident, $make:ident) => {
        /// Runs a Statement on the connection of the innermost open transaction.
        struct $operation;

        #[async_trait]
        impl<HandlerState, T, R, E, H> Operation<HandlerState, T, R, E, H> for $operation
        where
            HandlerState: Send + 'static,
            T: Send + Sync + 'static,
            R: Send + Sync + 'static,
            E: Send + Sync + 'static,
            H: $handler<HandlerState, T, R, E>,
        {
            async fn execute(
                &self,
                context: MessageContext,
                sc: &StreamContext<'_, R, E>,
                state: &mut HandlerState,
                value: Payload<T>,
                handler: &H,
            ) -> HandlerResult {
                let scope = TransactionScope::require(sc.invocation(), sc.stream.name())?;
                $run(&scope, context, sc, state, value, handler).await
            }
        }

        /// Connects the function of a Statement.
        pub fn $make<HandlerState, T, R, E, H>(
            stream: &Arc<StatementStream<T, R, E>>,
            handler: Arc<H>,
        ) -> RuntimeResult<()>
        where
            HandlerState: Send + 'static,
            T: Send + Sync + 'static,
            R: Send + Sync + 'static,
            E: Send + Sync + 'static,
            H: super::super::EndpointHandler<HandlerState, R, E>
                + $handler<HandlerState, T, R, E>
                + 'static,
        {
            super::super::make_statement_consumer(stream, handler, $operation)
        }
    };
}

statement!(RowsStatement, RowsHandler, rows, make_rows_statement);
statement!(
    ExecuteStatement,
    ExecuteHandler,
    execute,
    make_execute_statement
);

struct Store {
    pool: PgPool,
    operation_timeout: Duration,
}

#[async_trait]
impl TransactionStore for Store {
    type Native = PostgreSQLTransaction;
    type Options = TransactionOptions;

    fn identity(&self) -> usize {
        identity(&self.pool)
    }

    fn options(&self, config: &QueryEndpointConfig) -> TransactionOptions {
        TransactionOptions {
            isolation_level: config.isolation_level,
            read_only: config.read_only,
        }
    }

    /// An outer call without a level counts as Read Committed, the default of
    /// PostgreSQL.
    fn check_join(&self, outer: &TransactionOptions, inner: &TransactionOptions) -> HandlerResult {
        let current = outer
            .isolation_level
            .unwrap_or(TransactionIsolationLevel::ReadCommitted);
        match inner.isolation_level {
            Some(level) if level > current => Err(format!(
                "isolation level {level:?} is stricter than {current:?} of the enclosing transaction"
            )
            .into()),
            _ => Ok(()),
        }
    }

    async fn begin(
        &self,
        transaction: &str,
        options: &TransactionOptions,
    ) -> Result<PostgreSQLTransaction, HandlerError> {
        let sql = options.begin_sql();
        let mut attempt = 0;
        loop {
            let mut native = PostgreSQLTransaction {
                name: transaction.to_owned(),
                connection: Some(self.pool.acquire().await?),
                operation_timeout: self.operation_timeout,
                interrupted: false,
            };
            attempt += 1;
            match native.connection().execute(sql.as_str()).await {
                Ok(_) => return Ok(native),
                // A pooled connection may be stale. Nothing has been executed
                // yet, so another one can be taken.
                Err(error) if attempt < 3 && is_connection_lost(sql_state(&error).as_deref()) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
}

/// Binds a Transaction to the pool of its connector. The operation timeout of
/// the connector applies to each operation, not to the whole call; return a
/// context with a deadline from `begin_request` for that.
pub fn make_transaction_endpoint<HandlerState, T, R, H>(
    stream: &TransactionStream<T, R>,
    connector: &Connector,
    handler: H,
) -> RuntimeResult<()>
where
    HandlerState: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    H: TransactionHandler<HandlerState, T, TransactionOptions> + 'static,
{
    super::super::transaction::make_transaction_endpoint(
        stream,
        Store {
            pool: connector.pool.clone(),
            operation_timeout: connector.operation_timeout,
        },
        handler,
    )
}
