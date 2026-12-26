use std::sync::Arc;

use async_trait::async_trait;
use tokio::{
    sync::{Notify, mpsc},
    time::Duration,
};

use servicelib::{
    MessageContext, Payload, ScheduleEndpointFunction, ScheduleTrigger,
    api::{ScheduleMissedRunPolicy, ScheduleOverlapPolicy},
    datasource::cron::{CronDataSource, make_croner_endpoint_consumer},
    operators::InputStream,
    runtime::{
        common::Consumer,
        config::{
            CallSemantics, CronDataConnectorConfig, CronEndpointConfig, InputStreamConfig,
            RuntimeConfig, StreamConfig,
        },
        datasource::StreamContext,
        environment::{Lifecycle, RuntimeEnvironment, RuntimeError},
        schedule::HandlerResult,
        stream::Stream,
    },
};

fn runtime(enabled: bool, schedule: &str) -> (RuntimeEnvironment, InputStream<String, (), String>) {
    let environment = RuntimeEnvironment::default();
    let input_config = InputStreamConfig {
        stream: StreamConfig::new(1, "scheduled input"),
        endpoint_id: 2,
    };
    environment
        .publish_runtime_config(Arc::new(runtime_config(
            enabled,
            schedule,
            false,
            input_config.clone(),
        )))
        .expect("valid test configuration");
    let input = InputStream::new(&input_config, environment.clone());
    (environment, input)
}

fn runtime_config(
    enabled: bool,
    schedule: &str,
    tracing_enabled: bool,
    input_config: InputStreamConfig,
) -> RuntimeConfig {
    RuntimeConfig::from_parts(
        CallSemantics::FunctionCall,
        [],
        [input_config.into()],
        [],
        [CronDataConnectorConfig {
            properties: Default::default(),
            id: 4,
            name: "local scheduler".to_owned(),
        }
        .into()],
        [CronEndpointConfig {
            properties: Default::default(),
            id: 2,
            name: "every second".to_owned(),
            id_data_connector: 4,
            tracing_enabled,
            enabled,
            schedule: schedule.to_owned(),
            timezone: "UTC".to_owned(),
            overlap_policy: ScheduleOverlapPolicy::Skip,
            missed_run_policy: ScheduleMissedRunPolicy::Skip,
        }
        .into()],
        [],
    )
    .expect("valid cron fixture")
}

struct Capture(mpsc::UnboundedSender<(String, String)>);

impl Consumer<String> for Capture {
    async fn consume(&self, context: MessageContext, payload: Payload<String>) {
        self.0
            .send((
                context
                    .stream_id()
                    .expect("cron assigns stream id")
                    .to_owned(),
                payload.into_value(),
            ))
            .expect("test receiver remains alive");
    }
}

struct BuildScheduledValue;

struct ObserveLifecycle {
    mode: &'static str,
    consumed: mpsc::UnboundedSender<MessageContext>,
    ended: mpsc::UnboundedSender<(u8, bool, bool)>,
}

#[async_trait]
impl ScheduleEndpointFunction<u8, String, (), String> for ObserveLifecycle {
    async fn begin_request(
        &self,
        context: MessageContext,
        stream: StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, u8)> {
        assert_eq!(stream.stream().name(), "scheduled input");
        Ok((context, 42))
    }

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<String, (), String>,
        state: &mut u8,
        _trigger: ScheduleTrigger,
    ) -> HandlerResult {
        assert_eq!(*state, 42);
        assert_eq!(stream.stream().name(), "scheduled input");
        self.consumed
            .send(context)
            .expect("lifecycle observer alive");
        if self.mode == "consume_error" {
            return Err(std::io::Error::other("original schedule failure").into());
        }
        Ok(())
    }

    async fn end_request(
        &self,
        context: MessageContext,
        stream: StreamContext<String, (), String>,
        result: &HandlerResult,
        state: &mut u8,
    ) -> HandlerResult {
        assert_eq!(stream.stream().name(), "scheduled input");
        if let Err(error) = result {
            assert!(
                error.is::<std::io::Error>(),
                "original failure must survive"
            );
        }
        // End may emit using the ordinary collector, including one-way invocation.
        stream.collect(context.clone(), "late".to_owned()).await;
        self.ended
            .send((*state, result.is_ok(), context.is_cancelled()))
            .expect("lifecycle observer alive");
        Ok(())
    }
}

#[tokio::test]
async fn schedule_lifecycle_owns_context_result_wait_and_teardown() {
    for mode in ["result", "oneway", "consume_error", "cancel", "deadline"] {
        let (environment, input) = runtime(true, "@every 100ms");
        let results = Stream::new(
            &StreamConfig::new(3, "scheduled result"),
            environment.clone(),
        );
        if mode != "oneway" {
            input.set_source(&results).expect("result stream");
        }
        let (emissions, mut emitted) = mpsc::unbounded_channel();
        input.stream().set_consumer(Arc::new(Capture(emissions)), 3);
        let (consumed, mut consumption) = mpsc::unbounded_channel();
        let (ended, mut endings) = mpsc::unbounded_channel();
        let source = CronDataSource::new(4, environment).expect("cron source");
        let endpoint = make_croner_endpoint_consumer(
            &source,
            &input,
            ObserveLifecycle {
                mode,
                consumed,
                ended,
            },
        )
        .expect("normal schedule factory");
        let owner = if mode == "deadline" {
            MessageContext::with_deadline(tokio::time::Instant::now())
        } else {
            MessageContext::with_timeout(Duration::from_secs(5))
        }
        .with_stream_id("lifecycle");
        let context = owner.clone();
        let trigger = ScheduleTrigger::new(
            2,
            "lifecycle",
            chrono::Utc::now(),
            chrono::Utc::now(),
            servicelib::runtime::schedule::ScheduleBackend::Local,
        );
        let activation = tokio::spawn(async move {
            endpoint.consume(context, Payload::new(trigger)).await;
        });
        if mode != "deadline" {
            let work = tokio::time::timeout(Duration::from_secs(2), consumption.recv())
                .await
                .expect("Consume reached")
                .expect("observer alive");
            if mode == "result" || mode == "cancel" {
                assert!(
                    endings.try_recv().is_err(),
                    "End must await actual completion"
                );
                if mode == "result" {
                    results.emit(work, Payload::new(())).await;
                } else {
                    owner.cancel();
                }
            }
        }
        let ended = tokio::time::timeout(Duration::from_secs(2), endings.recv())
            .await
            .expect("End reached")
            .expect("observer alive");
        assert_eq!(
            ended,
            (
                42,
                mode == "result" || mode == "oneway",
                mode == "cancel" || mode == "deadline"
            )
        );
        tokio::time::timeout(Duration::from_secs(2), activation)
            .await
            .expect("activation ended")
            .expect("activation joined");
        assert!(
            endings.try_recv().is_err(),
            "End is once per successful Begin"
        );
        if mode == "result" || mode == "oneway" || mode == "consume_error" {
            assert!(
                emitted.try_recv().is_ok(),
                "End must retain its graph collector"
            );
        }
    }
}

#[tokio::test]
async fn empty_cron_activation_waits_for_explicit_result() {
    let (environment, input) = runtime(true, "@every 10ms");
    let results = Stream::new(
        &StreamConfig::new(3, "scheduled result"),
        environment.clone(),
    );
    input.set_source(&results).expect("result stream");
    let source = CronDataSource::new(4, environment).expect("cron datasource");
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let endpoint = make_croner_endpoint_consumer(&source, &input, CaptureInterval(sender))
        .expect("cron endpoint");
    let trigger = ScheduleTrigger::new(
        2,
        "empty-check",
        chrono::Utc::now(),
        chrono::Utc::now(),
        servicelib::runtime::schedule::ScheduleBackend::Local,
    );
    let mut activation = tokio::spawn(async move {
        let context = MessageContext::with_timeout(Duration::from_secs(2)).with_stream_id("empty");
        endpoint.consume(context, Payload::new(trigger)).await;
    });
    let context = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
        .await
        .expect("trigger invoked")
        .expect("receiver alive")
        .0;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut activation)
            .await
            .is_err(),
        "absence of output must not complete an invocation"
    );
    results.emit(context, Payload::new(())).await;
    tokio::time::timeout(Duration::from_secs(1), activation)
        .await
        .expect("explicit result completes invocation")
        .expect("activation joined");
}

struct CaptureInterval(mpsc::UnboundedSender<(MessageContext, ScheduleTrigger)>);

#[async_trait]
impl ScheduleEndpointFunction<(), String, (), String> for CaptureInterval {
    async fn begin_request(
        &self,
        context: MessageContext,
        stream: StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, ())> {
        assert_eq!(stream.stream().name(), "scheduled input");
        Ok((context, ()))
    }

    async fn consume_message(
        &self,
        context: MessageContext,
        _stream: StreamContext<String, (), String>,
        _state: &mut (),
        trigger: ScheduleTrigger,
    ) -> HandlerResult {
        self.0
            .send((context, trigger))
            .expect("interval receiver alive");
        Ok(())
    }

    async fn end_request(
        &self,
        _context: MessageContext,
        _stream: StreamContext<String, (), String>,
        _result: &HandlerResult,
        _state: &mut (),
    ) -> HandlerResult {
        Ok(())
    }
}

#[tokio::test]
async fn interval_source_keeps_subsecond_cadence_and_owner() {
    let (environment, input) = runtime(true, "@every 100ms");
    let source = CronDataSource::new(4, environment).expect("interval datasource");
    let (sender, mut receiver) = mpsc::unbounded_channel();
    make_croner_endpoint_consumer(&source, &input, CaptureInterval(sender))
        .expect("interval endpoint");
    let owner = MessageContext::with_timeout(Duration::from_secs(5));
    source.start(owner.clone()).await.expect("start interval");
    let mut previous: Option<ScheduleTrigger> = None;
    for _ in 0..3 {
        let (context, trigger) = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("interval fired")
            .expect("receiver alive");
        assert_eq!(context.deadline(), owner.deadline());
        assert!(context.stream_id().is_some());
        if let Some(previous) = previous {
            let delta = (trigger.scheduled_at - previous.scheduled_at).num_milliseconds();
            assert!(delta >= 100 && delta % 100 == 0);
            assert_ne!(trigger.trigger_id, previous.trigger_id);
        }
        previous = Some(trigger);
    }
    owner.cancel();
    source
        .stop(MessageContext::new())
        .await
        .expect("drain interval");
}

#[async_trait]
impl ScheduleEndpointFunction<(), String, (), String> for BuildScheduledValue {
    async fn begin_request(
        &self,
        context: MessageContext,
        _stream: StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, ())> {
        Ok((context, ()))
    }

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<String, (), String>,
        _state: &mut (),
        trigger: ScheduleTrigger,
    ) -> HandlerResult {
        stream
            .collect(
                context,
                format!("{}:{:?}", trigger.schedule_id, trigger.backend),
            )
            .await;
        Ok(())
    }

    async fn end_request(
        &self,
        _context: MessageContext,
        _stream: StreamContext<String, (), String>,
        _result: &HandlerResult,
        _state: &mut (),
    ) -> HandlerResult {
        Ok(())
    }
}

struct HoldingPipeline {
    started: Arc<Notify>,
    release: Arc<Notify>,
    results: Stream<()>,
}

impl Consumer<String> for HoldingPipeline {
    async fn consume(&self, context: MessageContext, _payload: Payload<String>) {
        self.started.notify_one();
        self.release.notified().await;
        self.results.emit(context, Payload::new(())).await;
    }
}

#[tokio::test]
async fn cron_source_activates_the_existing_input_with_a_fresh_stream_id() {
    let (environment, input) = runtime(true, "* * * * * *");
    let data_source = CronDataSource::new(4, environment).expect("cron datasource");
    make_croner_endpoint_consumer(&data_source, &input, BuildScheduledValue)
        .expect("cron endpoint");
    let (sender, mut receiver) = mpsc::unbounded_channel();
    input.stream().set_consumer(Arc::new(Capture(sender)), 3);

    data_source
        .start(MessageContext::new())
        .await
        .expect("start cron datasource");
    let (stream_id, value) = tokio::time::timeout(Duration::from_secs(3), receiver.recv())
        .await
        .expect("cron fired before timeout")
        .expect("capture channel remains open");
    data_source
        .stop(MessageContext::new())
        .await
        .expect("stop cron datasource");

    assert!(!stream_id.is_empty());
    assert_eq!(value, "every second:Local");
}

#[tokio::test]
async fn disabled_cron_endpoint_exists_without_parsing_or_starting_its_schedule() {
    let (environment, input) = runtime(false, "not a cron expression");
    let data_source = CronDataSource::new(4, environment.clone()).expect("cron datasource");
    make_croner_endpoint_consumer(&data_source, &input, BuildScheduledValue)
        .expect("disabled endpoint still exists");

    assert!(environment.endpoint_consumer(2).is_some());
    data_source
        .start(MessageContext::new())
        .await
        .expect("disabled endpoint starts no transport");
    data_source
        .stop(MessageContext::new())
        .await
        .expect("stop empty scheduler");
}

#[tokio::test]
async fn cron_stop_waits_for_the_correlated_pipeline_result() {
    let (environment, input) = runtime(true, "* * * * * *");
    let results = Stream::new(
        &StreamConfig::new(3, "scheduled result"),
        environment.clone(),
    );
    input.set_source(&results).expect("set result stream");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    input
        .stream()
        .try_set_consumer(
            Arc::new(HoldingPipeline {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
                results,
            }),
            3,
        )
        .expect("set pipeline");
    let data_source = CronDataSource::new(4, environment).expect("cron datasource");
    make_croner_endpoint_consumer(&data_source, &input, BuildScheduledValue)
        .expect("cron endpoint");

    data_source
        .start(MessageContext::new())
        .await
        .expect("start cron datasource");
    tokio::time::timeout(Duration::from_secs(3), started.notified())
        .await
        .expect("cron pipeline started");
    let stopping_source = Arc::clone(&data_source);
    let stopping = tokio::spawn(async move { stopping_source.stop(MessageContext::new()).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!stopping.is_finished());

    release.notify_one();
    stopping
        .await
        .expect("stop task joined")
        .expect("cron datasource drained");
}

#[test]
fn endpoint_tracing_policy_is_read_from_each_published_runtime_config() {
    let (environment, _) = runtime(false, "* * * * * *");
    let input_config = InputStreamConfig {
        stream: StreamConfig::new(1, "scheduled input"),
        endpoint_id: 2,
    };
    let original = MessageContext::new();
    let disabled =
        servicelib::runtime::datasource::apply_endpoint_tracing(original.clone(), &environment, 2);
    assert!(!disabled.sampling_enabled());

    let enabled = runtime_config(true, "* * * * * *", true, input_config);
    environment
        .publish_runtime_config(Arc::new(enabled))
        .expect("valid test configuration");

    let reloaded =
        servicelib::runtime::datasource::apply_endpoint_tracing(original.clone(), &environment, 2);
    assert!(reloaded.sampling_enabled());
    let inherited = servicelib::runtime::datasource::apply_endpoint_tracing(
        original.enable_sampling(),
        &environment,
        2,
    );
    assert!(inherited.sampling_enabled());
}

struct HoldOccurrence {
    contexts: mpsc::UnboundedSender<MessageContext>,
    release: Arc<Notify>,
}

#[async_trait]
impl ScheduleEndpointFunction<(), String, (), String> for HoldOccurrence {
    async fn begin_request(
        &self,
        context: MessageContext,
        _stream: StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, ())> {
        Ok((context, ()))
    }

    async fn consume_message(
        &self,
        context: MessageContext,
        _stream: StreamContext<String, (), String>,
        _state: &mut (),
        _trigger: ScheduleTrigger,
    ) -> HandlerResult {
        self.contexts
            .send(context)
            .expect("test receiver remains alive");
        self.release.notified().await;
        Ok(())
    }

    async fn end_request(
        &self,
        _context: MessageContext,
        _stream: StreamContext<String, (), String>,
        _result: &HandlerResult,
        _state: &mut (),
    ) -> HandlerResult {
        Ok(())
    }
}

#[tokio::test]
async fn cron_occurrences_inherit_the_owner_without_cancelling_it_and_drain_on_stop() {
    for cancel_child in [false, true] {
        let (environment, input) = runtime(true, "* * * * * *");
        let data_source = CronDataSource::new(4, environment).expect("cron datasource");
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let release = Arc::new(Notify::new());
        make_croner_endpoint_consumer(
            &data_source,
            &input,
            HoldOccurrence {
                contexts: sender,
                release: Arc::clone(&release),
            },
        )
        .expect("cron endpoint");
        let owner = MessageContext::with_timeout(Duration::from_secs(5))
            .with_metadata([("owner".to_owned(), "catalog".to_owned())].into())
            .with_stream_id("service-owner")
            .with_priority(7);
        data_source
            .start(owner.clone())
            .await
            .expect("start scheduler");
        let occurrence = tokio::time::timeout(Duration::from_secs(3), receiver.recv())
            .await
            .expect("occurrence admitted")
            .expect("context received");
        assert_eq!(occurrence.deadline(), owner.deadline());
        assert_eq!(
            occurrence.metadata().get("owner"),
            owner.metadata().get("owner")
        );
        assert_ne!(occurrence.stream_id(), owner.stream_id());
        assert!(!occurrence.is_cancelled());
        let stopping_source = Arc::clone(&data_source);
        let stopping =
            tokio::spawn(async move { stopping_source.stop(MessageContext::new()).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(!stopping.is_finished(), "accepted work must drain");
        assert!(
            !occurrence.is_cancelled(),
            "scheduler stop must not cancel the owner"
        );
        if cancel_child {
            occurrence.cancel();
            assert!(
                !owner.is_cancelled(),
                "occurrence cancellation must stay local"
            );
        }
        owner.cancel();
        assert!(occurrence.is_cancelled());
        assert!(
            !stopping.is_finished(),
            "cancellation is not physical completion"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), stopping)
            .await
            .expect("drain completed")
            .expect("stop task joined")
            .expect("scheduler stopped");
    }
}

#[tokio::test]
async fn cron_start_rejects_a_cancelled_owner() {
    let (environment, input) = runtime(true, "* * * * * *");
    let source = CronDataSource::new(4, environment).expect("cron datasource");
    make_croner_endpoint_consumer(&source, &input, BuildScheduledValue).expect("cron endpoint");
    let owner = MessageContext::new();
    owner.cancel();
    assert!(matches!(
        source.start(owner).await,
        Err(RuntimeError::ContextCancelled)
    ));
    source
        .stop(MessageContext::new())
        .await
        .expect("nothing to drain");
}

async fn held_cron() -> (Arc<CronDataSource>, Arc<Notify>, MessageContext) {
    let (environment, input) = runtime(true, "* * * * * *");
    let source = CronDataSource::new(4, environment).expect("cron datasource");
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    make_croner_endpoint_consumer(
        &source,
        &input,
        HoldOccurrence {
            contexts: sender,
            release: Arc::clone(&release),
        },
    )
    .expect("cron endpoint");
    source
        .start(MessageContext::new())
        .await
        .expect("start scheduler");
    let occurrence = tokio::time::timeout(Duration::from_secs(3), receiver.recv())
        .await
        .expect("occurrence admitted")
        .expect("context received");
    (source, release, occurrence)
}

#[tokio::test]
async fn cron_cancelled_shutdown_keeps_accepted_work_owned_and_retryable() {
    for deadline in [false, true] {
        let (source, release, occurrence) = held_cron().await;
        let shutdown = if deadline {
            MessageContext::with_timeout(Duration::from_millis(20))
        } else {
            let context = MessageContext::new();
            context.cancel();
            context
        };
        assert!(matches!(
            source.stop(shutdown).await,
            Err(RuntimeError::ContextCancelled)
        ));
        assert!(
            !occurrence.is_cancelled(),
            "shutdown waiter must not cancel accepted work"
        );
        assert!(
            matches!(
                source.start(MessageContext::new()).await,
                Err(RuntimeError::ResourceAlreadyStarted(_))
            ),
            "restart must not discard the still-owned scheduler"
        );
        let retry_source = Arc::clone(&source);
        let retry = tokio::spawn(async move { retry_source.stop(MessageContext::new()).await });
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(
            !retry.is_finished(),
            "retry must still wait for accepted work"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), retry)
            .await
            .expect("drain completed")
            .expect("retry joined")
            .expect("retry succeeded");
        source
            .stop(MessageContext::new())
            .await
            .expect("stop is idempotent after drain");
    }
}

#[tokio::test]
async fn cron_aborted_stop_preserves_ownership_and_concurrent_waiter_deadline() {
    let (source, release, occurrence) = held_cron().await;
    let first_source = Arc::clone(&source);
    let first = tokio::spawn(async move { first_source.stop(MessageContext::new()).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!first.is_finished());
    first.abort();
    assert!(first.await.expect_err("caller task aborted").is_cancelled());
    let retry_source = Arc::clone(&source);
    let retry = tokio::spawn(async move { retry_source.stop(MessageContext::new()).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!retry.is_finished());
    let concurrent = tokio::time::timeout(
        Duration::from_secs(1),
        source.stop(MessageContext::with_timeout(Duration::from_millis(20))),
    )
    .await
    .expect("concurrent waiter honors its own deadline");
    assert!(matches!(concurrent, Err(RuntimeError::ContextCancelled)));
    assert!(!occurrence.is_cancelled());
    assert!(!retry.is_finished());
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(1), retry)
        .await
        .expect("drain completed")
        .expect("retry joined")
        .expect("retry succeeded");
}
