//! Transactions on a real PostgreSQL: make test-postgresql.

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use sqlx::{
    Arguments, PgPool, Row,
    postgres::{PgArguments, PgPoolOptions, PgQueryResult, PgRow},
};
use tokio::time::sleep;

use super::{
    Definition, Ended, Endpoint, Graph, Plain, Reported, Step, Then, decide, define, kind, then,
};
use crate::{
    dataquery::{
        self, BeginRequest, EndpointHandler, HandlerError, HandlerResult, StreamContext,
        postgresqlsqlx::{
            Connector, ExecuteHandler, Query, QueryBuilder, RowsHandler, TransactionOptions,
            make_execute_statement, make_rows_statement, make_transaction_endpoint,
        },
    },
    operators::TransactionStream,
    runtime::{
        common::{MessageContext, Payload},
        config::TransactionIsolationLevel,
        transaction::{
            TransactionCollectorFunc,
            TransactionDecision::{self, Commit, Continue, Rollback},
            TransactionError,
            TransactionOutcome::{Committed, Failed, Joined, RolledBack, Unknown},
        },
    },
};

const INSERT: &str = "INSERT INTO items VALUES ($1)";

/// Emits the first column of every row, or the number of affected rows.
struct Sql {
    text: &'static str,
    refuse: bool,
}

#[async_trait]
impl QueryBuilder<(), i32, i32, Reported> for Sql {
    async fn build_query(
        &self,
        _: MessageContext,
        _: &StreamContext<'_, i32, Reported>,
        _: &mut (),
        value: Payload<i32>,
    ) -> Result<Query, HandlerError> {
        let mut arguments = PgArguments::default();
        if self.text.contains("$1") {
            arguments.add(*value)?;
        }
        Ok(Query {
            sql: self.text.into(),
            arguments,
        })
    }
}

#[async_trait]
impl RowsHandler<(), i32, i32, Reported> for Sql {
    async fn handle_row(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
        _: &mut (),
        row: PgRow,
    ) -> HandlerResult {
        if self.refuse {
            return Err("application".into());
        }
        sc.collect(context, row.try_get(0)?).await;
        Ok(())
    }
}

#[async_trait]
impl ExecuteHandler<(), i32, i32, Reported> for Sql {
    async fn handle_result(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
        _: &mut (),
        result: PgQueryResult,
    ) -> HandlerResult {
        if self.refuse {
            return Err("application".into());
        }
        sc.collect(context, result.rows_affected() as i32).await;
        Ok(())
    }
}

#[async_trait]
impl EndpointHandler<(), i32, Reported> for Sql {
    async fn begin_request(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
    ) -> Result<BeginRequest<()>, HandlerError> {
        Plain::default().begin_request(context, sc).await
    }
    async fn end_request(
        &self,
        context: MessageContext,
        sc: &StreamContext<'_, i32, Reported>,
        result: &HandlerResult,
        state: Option<()>,
    ) {
        Plain::default()
            .end_request(context, sc, result, state)
            .await;
    }
}

const fn sql(text: &'static str) -> Sql {
    Sql {
        text,
        refuse: false,
    }
}

const SAVE: &[Definition] = &[define("Save")];

struct Database {
    graph: Graph,
    connector: Connector,
    pool: PgPool,
    admin: PgPool,
}

impl Database {
    async fn new(definitions: &[Definition], size: u32, timeout: Duration) -> Self {
        assert_eq!(std::env::var("SA_QUERY_DISPOSABLE").as_deref(), Ok("1"));
        let dsn = std::env::var("SA_QUERY_POSTGRES_DSN").unwrap();
        let options = || PgPoolOptions::new().max_connections(size);
        let pool = options().connect(&dsn).await.unwrap();
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&dsn)
            .await
            .unwrap();
        let database = Self {
            graph: Graph::new(definitions),
            connector: Connector::from_pool(pool.clone()).with_operation_timeout(timeout),
            pool,
            admin,
        };
        database.admin("DROP TABLE IF EXISTS items").await;
        database
            .admin("CREATE TABLE items (value int PRIMARY KEY)")
            .await;
        database
    }

    async fn save() -> Self {
        Self::new(SAVE, 1, Duration::ZERO).await
    }

    async fn admin(&self, text: &str) {
        sqlx::raw_sql(text).execute(&self.admin).await.unwrap();
    }

    async fn items(&self) -> Vec<i32> {
        read(&self.admin).await
    }

    fn execute(&self, handler: Sql, then: Option<Then>) -> Step {
        self.graph.statement(then, |stream| {
            make_execute_statement(stream, Arc::new(handler)).unwrap()
        })
    }

    fn write(&self) -> Step {
        self.execute(sql(INSERT), None)
    }

    fn rows(&self, handler: Sql, then: Option<Then>) -> Step {
        self.graph.statement(then, |stream| {
            make_rows_statement(stream, Arc::new(handler)).unwrap()
        })
    }

    fn bind(&self, entry: &TransactionStream<i32, i32>) -> Ended {
        self.bind_with(entry, Endpoint::default())
    }

    fn bind_with(
        &self,
        entry: &TransactionStream<i32, i32>,
        handler: Endpoint<TransactionOptions>,
    ) -> Ended {
        let ended = Arc::clone(&handler.ended);
        make_transaction_endpoint(entry, &self.connector, handler).unwrap();
        ended
    }

    /// Every connection is usable again and no transaction is left open.
    async fn check_clean(self) {
        let size = self.pool.options().get_max_connections();
        let mut connections = Vec::new();
        for _ in 0..size {
            let acquired = tokio::time::timeout(Duration::from_secs(5), self.pool.acquire());
            connections.push(
                acquired
                    .await
                    .expect("a connection was not returned")
                    .unwrap(),
            );
        }
        drop(connections);
        for attempt in 0.. {
            let open: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'",
            )
            .fetch_one(&self.admin)
            .await
            .unwrap();
            if open == 0 {
                break;
            }
            assert!(attempt < 50, "a transaction was left open");
            sleep(Duration::from_millis(50)).await;
        }
        self.pool.close().await;
        self.admin.close().await;
    }
}

async fn read(pool: &PgPool) -> Vec<i32> {
    sqlx::query_scalar("SELECT value FROM items ORDER BY value")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// A body that runs the steps in order with the given values.
fn sequence(database: &Database, steps: &[(&Step, i32)]) -> TransactionStream<i32, i32> {
    let steps: Vec<_> = steps
        .iter()
        .map(|(step, value)| (Step::clone(step), *value))
        .collect();
    database
        .graph
        .transaction("Save", move |context, value, out| {
            let steps = steps.clone();
            async move {
                for (step, value) in &steps {
                    step.run(&context, *value).await;
                }
                out.out(context, value).await;
            }
        })
}

async fn call(
    entry: &TransactionStream<i32, i32>,
    decision: TransactionDecision,
) -> Result<(), TransactionError> {
    let result = entry.consume(MessageContext::new(), 0, decide(&[decision]));
    tokio::time::timeout(Duration::from_secs(20), result)
        .await
        .expect("the call hangs")
}

fn failure(result: Result<(), TransactionError>, expected: &str) -> String {
    let error = result.unwrap_err();
    assert_eq!(kind(&error), expected, "{error}");
    error.to_string()
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn decisions() {
    for (decision, items, outcome) in [
        (Commit, vec![1, 2], Committed),
        (Rollback, vec![], RolledBack),
    ] {
        let database = Database::save().await;
        let (first, second) = (database.write(), database.write());
        let save = sequence(&database, &[(&first, 1), (&second, 2)]);
        let log = database.bind(&save);
        let admin = database.admin.clone();
        let collector = TransactionCollectorFunc(move |_: MessageContext, _: Payload<i32>| {
            let admin = admin.clone();
            async move {
                assert!(read(&admin).await.is_empty(), "not committed yet");
                decision
            }
        });
        save.consume(MessageContext::new(), 0, Arc::new(collector))
            .await
            .unwrap();
        assert_eq!(database.items().await, items);
        assert_eq!((first.values(), second.values()), (vec![1], vec![1]));
        assert_eq!(*log.lock().unwrap(), [(outcome, None)]);
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_failed_statement_forbids_the_commit() {
    let database = Database::save().await;
    let write = database.write();
    let save = sequence(&database, &[(&write, 1), (&write, 1), (&write, 2)]);
    let log = database.bind(&save);
    let error = call(&save, Commit).await.unwrap_err();
    assert_eq!(kind(&error), "aborted");
    // The first failure with its type, not the refusals that follow it.
    let source = error.source().unwrap().downcast_ref::<sqlx::Error>();
    let code = source.and_then(|error| error.as_database_error()?.code());
    assert_eq!(code.as_deref(), Some("23505"));
    assert_eq!(write.errors().len(), 2);
    assert_eq!(*log.lock().unwrap(), [(Failed, Some("aborted"))]);
    call(&save, Rollback).await.unwrap();
    assert!(database.items().await.is_empty());
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn an_application_error_leaves_the_transaction_usable() {
    let database = Database::save().await;
    let refused = database.execute(
        Sql {
            text: INSERT,
            refuse: true,
        },
        None,
    );
    // The rest of the result is still on its way when the function fails.
    let unread = database.rows(
        Sql {
            text: "SELECT generate_series(1, 100000)",
            refuse: true,
        },
        None,
    );
    let write = database.write();
    let save = sequence(&database, &[(&refused, 1), (&unread, 0), (&write, 2)]);
    database.bind(&save);
    call(&save, Commit).await.unwrap();
    assert_eq!(database.items().await, [1, 2]);
    assert_eq!(refused.errors()[0].text, "application");
    assert_eq!((unread.errors().len(), write.errors().len()), (1, 0));
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn rows_are_read_before_the_next_statement_runs() {
    let database = Database::save().await;
    let write = database.write();
    let next = write.clone();
    let read = database.rows(
        sql("SELECT * FROM generate_series(1, 5)"),
        then(move |context, value| {
            let write = next.clone();
            async move { write.run(&context, value).await }
        }),
    );
    let save = sequence(&database, &[(&read, 0)]);
    database.bind(&save);
    call(&save, Commit).await.unwrap();
    assert_eq!(database.items().await, [1, 2, 3, 4, 5]);
    assert!(read.errors().is_empty() && write.errors().is_empty());
    database.check_clean().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable PostgreSQL"]
async fn parallel_branches_share_the_connection() {
    let database = Database::save().await;
    let write = database.write();
    let step = write.clone();
    let save = database.graph.transaction("Save", move |context, _, out| {
        for number in 0..8 {
            let (write, context, out) = (step.clone(), context.clone(), out.clone());
            tokio::spawn(async move {
                write.run(&context, number).await;
                out.out(context, number).await;
            });
        }
        async {}
    });
    database.bind(&save);
    let mut decisions = [Continue; 8];
    decisions[7] = Commit;
    save.consume(MessageContext::new(), 0, decide(&decisions))
        .await
        .unwrap();
    assert_eq!(database.items().await, (0..8).collect::<Vec<_>>());
    assert!(write.errors().is_empty());
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn queries_of_the_same_connector_join() {
    let database = Database::save().await;
    let execute = database.graph.query(|stream| {
        dataquery::make_endpoint_consumer(stream, sql(INSERT), database.connector.execute())
            .map(drop)
            .unwrap();
    });
    let rows = database.graph.query(|stream| {
        let handler = sql("SELECT value FROM items");
        dataquery::make_endpoint_consumer(stream, handler, database.connector.rows())
            .map(drop)
            .unwrap();
    });
    let save = sequence(&database, &[(&execute, 1), (&rows, 0)]);
    database.bind(&save);
    call(&save, Rollback).await.unwrap();
    assert_eq!((rows.values(), database.items().await), (vec![1], vec![]));
    execute.run(&MessageContext::new(), 5).await;
    assert_eq!(database.items().await, [5]);
    assert!(execute.errors().is_empty());
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn nested_calls() {
    for decision in [Commit, Rollback] {
        let definitions = [
            define("Inner"),
            Definition {
                level: Some(TransactionIsolationLevel::Serializable),
                ..define("Strict")
            },
            define("Outer"),
        ];
        let database = Database::new(&definitions, 1, Duration::ZERO).await;
        let write = database.write();
        let step = write.clone();
        let inner = database
            .graph
            .transaction("Inner", move |context, value, out| {
                let write = step.clone();
                async move {
                    write.run(&context, 2).await;
                    out.out(context, value).await;
                }
            });
        let log = database.bind(&inner);
        let strict = database
            .graph
            .transaction("Strict", |_, _, _| async { panic!("must not run") });
        database.bind(&strict);
        let outer = database
            .graph
            .transaction("Outer", move |context, value, out| {
                let (write, inner, strict) = (write.clone(), inner.clone(), strict.clone());
                async move {
                    write.run(&context, 1).await;
                    let refused = strict.consume(context.clone(), value, decide(&[Commit]));
                    assert!(failure(refused.await, "not started").contains("stricter"));
                    inner
                        .consume(context.clone(), value, decide(&[decision]))
                        .await
                        .unwrap();
                    out.out(context, value).await;
                }
            });
        database.bind(&outer);
        let result = call(&outer, Commit).await;
        if decision == Commit {
            result.unwrap();
            assert_eq!(database.items().await, [1, 2]);
            assert_eq!(*log.lock().unwrap(), [(Joined, None)]);
        } else {
            failure(result, "aborted");
            assert!(database.items().await.is_empty());
        }
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn options() {
    const OPTIONS: &str = "SELECT CASE current_setting('transaction_isolation') \
        WHEN 'read committed' THEN 10 WHEN 'repeatable read' THEN 20 ELSE 30 END \
        + CASE current_setting('transaction_read_only') WHEN 'on' THEN 1 ELSE 0 END";
    let strict: fn(&mut TransactionOptions) =
        |options| options.isolation_level = Some(TransactionIsolationLevel::Serializable);
    for (level, read_only, change, expected) in [
        (None, false, None, 10),
        (
            Some(TransactionIsolationLevel::RepeatableRead),
            true,
            None,
            21,
        ),
        (None, false, Some(strict), 30),
    ] {
        let definition = Definition {
            level,
            read_only,
            ..define("Save")
        };
        let database = Database::new(&[definition], 1, Duration::ZERO).await;
        let seen = database.rows(sql(OPTIONS), None);
        let save = sequence(&database, &[(&seen, 0)]);
        database.bind_with(
            &save,
            Endpoint {
                change,
                ..Endpoint::default()
            },
        );
        call(&save, Commit).await.unwrap();
        assert_eq!(seen.values(), [expected]);
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn serializable_conflict() {
    let definition = Definition {
        level: Some(TransactionIsolationLevel::Serializable),
        ..define("Save")
    };
    let database = Database::new(&[definition], 2, Duration::ZERO).await;
    let count = database.rows(sql("SELECT count(*)::int FROM items"), None);
    let write = database.write();
    let both = Arc::new(tokio::sync::Barrier::new(2));
    let save = database
        .graph
        .transaction("Save", move |context, value, out| {
            let (count, write, both) = (count.clone(), write.clone(), Arc::clone(&both));
            async move {
                count.run(&context, 0).await;
                both.wait().await;
                write.run(&context, value).await;
                out.out(context, value).await;
            }
        });
    database.bind(&save);
    let run = |value| save.consume(MessageContext::new(), value, decide(&[Commit]));
    let (first, second) = tokio::join!(run(1), run(2));
    let error = match (first, second) {
        (Ok(()), Err(error)) | (Err(error), Ok(())) => error,
        results => panic!("exactly one conflicts: {results:?}"),
    };
    // The server reports it from the commit, or from the write before it.
    let source = error.source().unwrap();
    assert!(
        kind(&error) == "conflict" || kind(source) == "conflict",
        "{error}"
    );
    assert_eq!(database.items().await.len(), 1);
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_commit_is_rejected_or_lost() {
    for (action, expected, outcome) in [
        ("RAISE EXCEPTION 'rejected';", "commit failed", Failed),
        (
            "RAISE EXCEPTION 'conflict' USING ERRCODE = '40001';",
            "conflict",
            Failed,
        ),
        (
            "PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);",
            "unknown",
            Unknown,
        ),
        // No answer within the time of a commit.
        ("PERFORM pg_sleep(8);", "unknown", Unknown),
    ] {
        let database = Database::save().await;
        database
            .admin(&format!(
                "CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS \
                 $$ BEGIN {action} RETURN NULL; END $$; \
                 CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY \
                 DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()"
            ))
            .await;
        let write = database.write();
        let save = sequence(&database, &[(&write, 1)]);
        let log = database.bind(&save);
        let error = call(&save, Commit).await.unwrap_err();
        assert_eq!(kind(&error), expected, "{action}: {error}");
        assert!(error.source().is_some());
        assert_eq!(*log.lock().unwrap(), [(outcome, Some(expected))]);
        if action.contains("pg_sleep(8)") {
            // It was unknown indeed: the server committed after the client had left.
            sleep(Duration::from_secs(4)).await;
            assert_eq!(database.items().await, [1]);
            database.admin("DELETE FROM items").await;
        }
        assert!(database.items().await.is_empty());
        database.admin("DROP TRIGGER last ON items").await;
        call(&save, Commit).await.unwrap();
        assert_eq!(database.items().await, [1], "the pool still works");
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_connection_lost_in_the_body_and_stale_in_the_pool() {
    let database = Database::save().await;
    let pid = database.rows(sql("SELECT pg_backend_pid()"), None);
    let write = database.write();
    let kill = Arc::new(AtomicBool::new(true));
    let (seen, killing, admin) = (pid.clone(), Arc::clone(&kill), database.admin.clone());
    async fn terminate(admin: &PgPool, pid: &Step) {
        sqlx::query("SELECT pg_terminate_backend($1)")
            .bind(*pid.values().last().unwrap())
            .execute(admin)
            .await
            .unwrap();
        sleep(Duration::from_millis(50)).await;
    }
    let save = database
        .graph
        .transaction("Save", move |context, value, out| {
            let (pid, write, admin) = (pid.clone(), write.clone(), admin.clone());
            let kill = killing.load(Ordering::SeqCst);
            async move {
                pid.run(&context, 0).await;
                write.run(&context, 1).await;
                if kill {
                    terminate(&admin, &pid).await;
                    write.run(&context, 2).await;
                }
                out.out(context, value).await;
            }
        });
    database.bind(&save);
    failure(call(&save, Commit).await, "aborted");
    assert!(database.items().await.is_empty());
    kill.store(false, Ordering::SeqCst);
    call(&save, Commit).await.unwrap();
    database.admin("DELETE FROM items").await;
    // The idle connection dies in the pool; nothing has run on it.
    terminate(&database.admin, &seen).await;
    call(&save, Commit).await.unwrap();
    assert_eq!(database.items().await, [1]);
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_connection_lost_while_nothing_runs_makes_the_commit_unknown() {
    let database = Database::save().await;
    let pid = database.rows(sql("SELECT pg_backend_pid()"), None);
    let save = sequence(&database, &[(&pid, 0)]);
    database.bind(&save);
    let admin = database.admin.clone();
    let collector = TransactionCollectorFunc(move |_: MessageContext, _: Payload<i32>| {
        let (admin, pid) = (admin.clone(), pid.clone());
        async move {
            sqlx::query("SELECT pg_terminate_backend($1)")
                .bind(pid.values()[0])
                .execute(&admin)
                .await
                .unwrap();
            sleep(Duration::from_millis(50)).await;
            Commit
        }
    });
    let result = save
        .consume(MessageContext::new(), 0, Arc::new(collector))
        .await;
    failure(result, "unknown");
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_connection_lost_during_a_statement() {
    let database = Database::save().await;
    let suicide = "SELECT pg_terminate_backend(pg_backend_pid()), pg_sleep(1)";
    let statement = database.execute(sql(suicide), None);
    let save = sequence(&database, &[(&statement, 0)]);
    database.bind(&save);
    failure(call(&save, Commit).await, "aborted");
    assert_eq!(statement.errors().len(), 1);
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_deadline_between_statements() {
    for decision in [Commit, Rollback, Continue] {
        let database = Database::save().await;
        let write = database.write();
        let save = database
            .graph
            .transaction("Save", move |context, value, out| {
                let write = write.clone();
                async move {
                    write.run(&context, 1).await;
                    sleep(Duration::from_millis(350)).await;
                    out.out(context, value).await;
                }
            });
        database.bind_with(
            &save,
            Endpoint {
                timeout: Some(Duration::from_millis(300)),
                ..Endpoint::default()
            },
        );
        let result = call(&save, decision).await;
        if decision == Continue {
            failure(result, "no decision");
        } else {
            result.unwrap();
        }
        let expected = if decision == Commit { vec![1] } else { vec![] };
        assert_eq!(database.items().await, expected);
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_statement_is_interrupted() {
    let limit = Duration::from_millis(200);
    for (operation, call_limit) in [(limit, None), (Duration::ZERO, Some(limit))] {
        let database = Database::new(SAVE, 1, operation).await;
        let slow = database.execute(sql("SELECT pg_sleep(3)"), None);
        let save = sequence(&database, &[(&slow, 0)]);
        database.bind_with(
            &save,
            Endpoint {
                timeout: call_limit,
                ..Endpoint::default()
            },
        );
        let started = Instant::now();
        failure(call(&save, Commit).await, "aborted");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(slow.errors().len(), 1);
        call(&save, Rollback).await.unwrap();
        database.check_clean().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn own_sql_cannot_end_the_transaction_unnoticed() {
    let database = Database::save().await;
    let (write, end) = (database.write(), database.execute(sql("COMMIT"), None));
    let save = sequence(&database, &[(&write, 1), (&end, 0)]);
    database.bind(&save);
    assert!(failure(call(&save, Commit).await, "unknown").contains("own SQL"));
    database.check_clean().await;
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL"]
async fn a_dropped_call_and_waiting_for_the_pool() {
    let database = Database::save().await;
    let (write, slow) = (
        database.write(),
        database.execute(sql("SELECT pg_sleep(1)"), None),
    );
    let save = sequence(&database, &[(&write, 1), (&slow, 0)]);
    database.bind(&save);
    let dropped = tokio::time::timeout(Duration::from_millis(200), call(&save, Commit));
    dropped.await.unwrap_err();
    let busy = save.clone();
    let collector = TransactionCollectorFunc(move |context: MessageContext, _: Payload<i32>| {
        let save = busy.clone();
        async move {
            // The only connection is busy: waiting for it ends with the deadline.
            let context = context.with_timeout_limit(Duration::from_millis(100));
            failure(
                save.consume(context, 0, decide(&[Commit])).await,
                "not started",
            );
            Commit
        }
    });
    // The lock of the dropped call is gone, so the same key can be written.
    save.consume(MessageContext::new(), 0, Arc::new(collector))
        .await
        .unwrap();
    assert_eq!(database.items().await, [1]);
    database.check_clean().await;
}
