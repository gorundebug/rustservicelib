use std::{
    collections::HashMap,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use async_trait::async_trait;
use chrono::{DateTime, LocalResult, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use tokio::{
    sync::{Mutex as AsyncMutex, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use crate::{
    api::{DataConnectorType, ScheduleMissedRunPolicy, ScheduleOverlapPolicy},
    operators::InputStream,
    runtime::{
        common::{Consumer, MessageContext, Payload, RuntimeEndpointConsumer, new_stream_id},
        config::{CronDataConnectorConfig, CronEndpointConfig, RuntimeEndpointConfig},
        datasource::{DataSource, DataSourceEndpointMetrics, StreamContext},
        environment::{Lifecycle, RuntimeEnvironment, RuntimeError, RuntimeResult},
        schedule::{HandlerResult, ScheduleBackend, ScheduleEndpointFunction, ScheduleTrigger},
    },
};

enum LocalSchedule {
    Calendar(Box<Cron>),
    Interval(i64),
}

impl LocalSchedule {
    fn parse(expression: &str) -> RuntimeResult<Self> {
        if !expression.starts_with("@every") {
            return Cron::from_str(expression)
                .map(|schedule| Self::Calendar(Box::new(schedule)))
                .map_err(|error| RuntimeError::InvalidConfiguration(error.to_string()));
        }
        let invalid = || {
            RuntimeError::InvalidConfiguration(
                "local interval requires @every <10..86400000>ms".to_owned(),
            )
        };
        let digits = expression
            .strip_prefix("@every ")
            .and_then(|value| value.strip_suffix("ms"))
            .ok_or_else(invalid)?;
        if digits.is_empty()
            || digits.len() > 8
            || digits.starts_with('0')
            || !digits.bytes().all(|value| value.is_ascii_digit())
        {
            return Err(invalid());
        }
        let milliseconds = digits.parse::<i64>().map_err(|_| invalid())?;
        if !(10..=86400000).contains(&milliseconds) {
            return Err(invalid());
        }
        Ok(Self::Interval(milliseconds))
    }
}

struct CronJob {
    endpoint_id: i32,
    endpoint_name: String,
    schedule: LocalSchedule,
    timezone: Tz,
    overlap_policy: ScheduleOverlapPolicy,
    missed_run_policy: ScheduleMissedRunPolicy,
    consumer: Arc<dyn crate::runtime::common::ErasedConsumer<ScheduleTrigger>>,
    running: Arc<AtomicBool>,
}

impl CronJob {
    fn next(&self, after: DateTime<Utc>) -> RuntimeResult<DateTime<Utc>> {
        let schedule = match &self.schedule {
            LocalSchedule::Interval(milliseconds) => {
                return DateTime::from_timestamp_millis(after.timestamp_millis() + milliseconds)
                    .ok_or_else(|| {
                        RuntimeError::InvalidConfiguration(
                            "interval timestamp out of range".to_owned(),
                        )
                    });
            }
            LocalSchedule::Calendar(schedule) => schedule,
        };
        let mut cursor = after.with_timezone(&self.timezone);
        loop {
            let candidate = schedule
                .find_next_occurrence(&cursor, false)
                .map_err(|error| RuntimeError::InvalidConfiguration(error.to_string()))?;
            let matches = schedule
                .is_time_matching(&candidate)
                .map_err(|error| RuntimeError::InvalidConfiguration(error.to_string()))?;
            let first_fold = match self.timezone.from_local_datetime(&candidate.naive_local()) {
                LocalResult::Ambiguous(first, _) => {
                    first.with_timezone(&Utc) == candidate.with_timezone(&Utc)
                }
                LocalResult::Single(_) => true,
                LocalResult::None => false,
            };
            if matches && first_fold {
                return Ok(candidate.with_timezone(&Utc));
            }
            // Croner remains the sole parser and next-occurrence evaluator.
            // The adapter only filters its shifted spring-gap candidate and
            // the second instant of an ambiguous fall wall time.
            cursor = candidate;
        }
    }

    fn due(
        &self,
        first: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> RuntimeResult<(DateTime<Utc>, DateTime<Utc>, bool)> {
        if let LocalSchedule::Interval(milliseconds) = &self.schedule {
            // Constant-space/constant-time catch-up; never queue each missed tick.
            let skipped = (now - first).num_milliseconds() / milliseconds;
            let latest = first + chrono::TimeDelta::milliseconds(skipped * milliseconds);
            return Ok((latest, self.next(latest)?, skipped > 0));
        }
        let mut latest = first;
        let mut next = self.next(first)?;
        let mut missed = false;
        while next <= now {
            latest = next;
            missed = true;
            next = self.next(next)?;
        }
        Ok((latest, next, missed))
    }

    fn dispatch(
        &self,
        owner: &MessageContext,
        scheduled_at: DateTime<Utc>,
        tasks: &mut tokio::task::JoinSet<()>,
    ) {
        if owner.is_cancelled() {
            return;
        }
        let overlap_guard = if self.overlap_policy == ScheduleOverlapPolicy::Skip {
            if self
                .running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return;
            }
            Some(RunningGuard(Arc::clone(&self.running)))
        } else {
            None
        };
        let consumer = Arc::clone(&self.consumer);
        let endpoint_id = self.endpoint_id;
        let endpoint_name = self.endpoint_name.clone();
        let context = owner.child().with_stream_id(new_stream_id());
        tasks.spawn(async move {
            let _overlap_guard = overlap_guard;
            let fired_at = Utc::now();
            consumer
                .consume(
                    context,
                    Payload::new(ScheduleTrigger::new(
                        endpoint_id,
                        endpoint_name,
                        scheduled_at,
                        fired_at,
                        ScheduleBackend::Local,
                    )),
                )
                .await;
        });
    }
}

struct RunningGuard(Arc<AtomicBool>);

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct ScheduledJob {
    job: Arc<CronJob>,
    next: DateTime<Utc>,
}

pub struct CronDataSource {
    id: i32,
    name: String,
    environment: RuntimeEnvironment,
    jobs: Mutex<Vec<Arc<CronJob>>>,
    cancellation: Mutex<CancellationToken>,
    scheduler: AsyncMutex<Option<JoinHandle<RuntimeResult<()>>>>,
}

impl CronDataSource {
    pub fn from_config(
        config: &CronDataConnectorConfig,
        environment: RuntimeEnvironment,
    ) -> RuntimeResult<Arc<Self>> {
        Ok(Arc::new(Self {
            id: config.id,
            name: config.name.clone(),
            environment,
            jobs: Mutex::new(Vec::new()),
            cancellation: Mutex::new(CancellationToken::new()),
            scheduler: AsyncMutex::new(None),
        }))
    }

    pub fn new(connector_id: i32, environment: RuntimeEnvironment) -> RuntimeResult<Arc<Self>> {
        let config = environment
            .runtime_config()
            .data_connector_by_id(connector_id)
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!(
                    "cron data connector {connector_id} not found"
                ))
            })?;
        if config.connector_type() != DataConnectorType::Cron {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "data connector {:?} is not cron",
                config.name()
            )));
        }
        Self::from_config(
            &CronDataConnectorConfig {
                properties: Default::default(),
                id: connector_id,
                name: config.name().to_owned(),
            },
            environment,
        )
    }

    fn add_job(&self, job: Arc<CronJob>) -> RuntimeResult<()> {
        let mut jobs = self.jobs.lock().expect("cron job registry lock poisoned");
        if jobs
            .iter()
            .any(|existing| existing.endpoint_id == job.endpoint_id)
        {
            return Err(RuntimeError::DuplicateResource(job.endpoint_name.clone()));
        }
        jobs.push(job);
        Ok(())
    }

    fn endpoint_config(&self, endpoint_id: i32) -> RuntimeResult<CronEndpointConfig> {
        let endpoint = self
            .environment
            .runtime_config()
            .endpoint_by_id(endpoint_id)
            .ok_or_else(|| {
                RuntimeError::InvalidConfiguration(format!("cron endpoint {endpoint_id} not found"))
            })?;
        let RuntimeEndpointConfig::Cron(config) = endpoint.as_ref() else {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "endpoint {endpoint_id} is not cron"
            )));
        };
        if config.id_data_connector != self.id {
            return Err(RuntimeError::InvalidConfiguration(format!(
                "cron endpoint {:?} belongs to connector {}, not {}",
                config.name, config.id_data_connector, self.id
            )));
        }
        Ok(config.clone())
    }
}

impl DataSource for CronDataSource {
    fn id(&self) -> i32 {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait]
impl Lifecycle for CronDataSource {
    async fn start(&self, context: MessageContext) -> RuntimeResult<()> {
        let mut scheduler = self.scheduler.lock().await;
        if context.is_cancelled() {
            return Err(RuntimeError::ContextCancelled);
        }
        if scheduler.is_some() {
            return Err(RuntimeError::ResourceAlreadyStarted(self.name.clone()));
        }
        let cancellation = CancellationToken::new();
        *self
            .cancellation
            .lock()
            .expect("cron cancellation lock poisoned") = cancellation.clone();
        let jobs = self
            .jobs
            .lock()
            .expect("cron job registry lock poisoned")
            .clone();
        let mut scheduled = Vec::with_capacity(jobs.len());
        let now = Utc::now();
        for job in jobs {
            scheduled.push(ScheduledJob {
                next: job.next(now)?,
                job,
            });
        }
        *scheduler = Some(tokio::spawn(run_scheduler(
            scheduled,
            cancellation,
            context,
        )));
        Ok(())
    }

    async fn stop(&self, context: MessageContext) -> RuntimeResult<()> {
        // Keep the handle in the owner until physical completion. A cancelled
        // stop future or an expired shutdown deadline must remain retryable.
        let mut scheduler = tokio::select! {
            biased;
            scheduler = self.scheduler.lock() => scheduler,
            () = context.cancelled() => return Err(RuntimeError::ContextCancelled),
        };
        self.cancellation
            .lock()
            .expect("cron cancellation lock poisoned")
            .cancel();
        let Some(handle) = scheduler.as_mut() else {
            return Ok(());
        };
        let result = tokio::select! {
            biased;
            result = handle => result,
            () = context.cancelled() => {
                tracing::warn!("cron shutdown context cancelled; accepted work remains owned");
                return Err(RuntimeError::ContextCancelled);
            }
        };
        *scheduler = None;
        result.map_err(|error| RuntimeError::Transport(error.to_string()))??;
        Ok(())
    }
}

async fn run_scheduler(
    mut scheduled: Vec<ScheduledJob>,
    cancellation: CancellationToken,
    owner: MessageContext,
) -> RuntimeResult<()> {
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        let Some(next) = scheduled.iter().map(|job| job.next).min() else {
            tokio::select! {
                () = cancellation.cancelled() => {}
                () = owner.cancelled() => {}
            }
            return Ok(());
        };
        let delay = (next - Utc::now()).to_std().unwrap_or_default();
        tokio::select! {
            () = cancellation.cancelled() => {
                break;
            }
            () = owner.cancelled() => {
                break;
            }
            () = tokio::time::sleep(delay) => {}
            result = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Err(error)) = result {
                    tracing::error!(error = %error, "cron endpoint task failed");
                }
                continue;
            }
        }

        let now = Utc::now();
        for scheduled_job in &mut scheduled {
            if scheduled_job.next > now {
                continue;
            }
            let (last_due, next, missed) = scheduled_job.job.due(scheduled_job.next, now)?;
            scheduled_job.next = next;
            if !missed || scheduled_job.job.missed_run_policy == ScheduleMissedRunPolicy::FireOnce {
                scheduled_job.job.dispatch(&owner, last_due, &mut tasks);
            }
        }
    }
    // Stopping admission never aborts already accepted occurrences. Their
    // child contexts still inherit the service owner's cancellation/deadline.
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result {
            tracing::error!(error = %error, "cron endpoint task failed while draining");
        }
    }
    Ok(())
}

pub struct CronEndpointConsumer<State, T, R, E, F>
where
    State: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    F: ScheduleEndpointFunction<State, T, R, E>,
{
    input: InputStream<T, R, E>,
    function: F,
    metrics: DataSourceEndpointMetrics,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<()>>>>,
    state: std::marker::PhantomData<fn() -> State>,
}

impl<State, T, R, E, F> Consumer<ScheduleTrigger> for CronEndpointConsumer<State, T, R, E, F>
where
    State: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    F: ScheduleEndpointFunction<State, T, R, E>,
{
    async fn consume(&self, context: MessageContext, payload: Payload<ScheduleTrigger>) {
        let context = crate::runtime::datasource::apply_endpoint_tracing(
            context,
            self.input.stream().environment(),
            self.input.endpoint_id(),
        );
        let started = self.metrics.request_start();
        let stream = StreamContext::new(self.input.clone());
        let (context, mut state) = match self.function.begin_request(context, stream.clone()).await
        {
            Ok(begun) => begun,
            Err(error) => {
                tracing::error!(%error, "cron BeginRequest failed");
                self.metrics.request_end(started, false);
                return;
            }
        };
        let mut pending_id = None;
        let result: HandlerResult = async {
            if context.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted, "cron request cancelled or expired").into());
            }
            let receiver = if self.input.result_stream().is_some() {
                let stream_id = context.stream_id().ok_or_else(|| std::io::Error::new(
                    std::io::ErrorKind::InvalidInput, "cron activation has no stream id"))?.to_owned();
                let (sender, receiver) = oneshot::channel();
                {
                    let mut pending = self.pending.lock().expect("cron pending-result lock poisoned");
                    match pending.entry(stream_id.clone()) {
                        std::collections::hash_map::Entry::Vacant(entry) => { entry.insert(sender); }
                        std::collections::hash_map::Entry::Occupied(_) => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::AlreadyExists, "duplicate active cron execution").into());
                        }
                    }
                }
                self.metrics.pending_add(&stream_id);
                pending_id = Some(stream_id);
                Some(receiver)
            } else {
                None
            };
            self.function.consume_message(
                context.clone(), stream.clone(), &mut state, payload.into_value()).await?;
            if let Some(receiver) = receiver {
                tokio::select! {
                    biased;
                    reply = receiver => {
                        reply.map_err(|_| std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe, "cron result channel closed"))?;
                    }
                    _ = context.cancelled() => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::Interrupted, "cron result wait cancelled or expired").into());
                    }
                }
            }
            Ok(())
        }.await;
        if let Some(stream_id) = pending_id {
            self.pending
                .lock()
                .expect("cron pending-result lock poisoned")
                .remove(&stream_id);
            self.metrics.pending_remove(&stream_id);
        }
        let cleanup = self
            .function
            .end_request(context, stream, &result, &mut state)
            .await;
        if let Err(error) = &result {
            tracing::error!(%error, "cron request failed");
        }
        if let Err(error) = &cleanup {
            tracing::error!(%error, "cron EndRequest failed");
        }
        self.metrics
            .request_end(started, result.is_ok() && cleanup.is_ok());
    }
}

impl<State, T, R, E, F> RuntimeEndpointConsumer for CronEndpointConsumer<State, T, R, E, F>
where
    State: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    F: ScheduleEndpointFunction<State, T, R, E> + 'static,
{
    fn id(&self) -> i32 {
        self.input.endpoint_id()
    }

    fn function_implementation(&self) -> &'static str {
        std::any::type_name::<F>()
    }
}

pub fn make_croner_endpoint_consumer<State, T, R, E, F>(
    data_source: &Arc<CronDataSource>,
    input: &InputStream<T, R, E>,
    function: F,
) -> RuntimeResult<Arc<CronEndpointConsumer<State, T, R, E, F>>>
where
    State: Send + 'static,
    T: Send + Sync + 'static,
    R: Send + Sync + 'static,
    E: Send + Sync + 'static,
    F: ScheduleEndpointFunction<State, T, R, E> + 'static,
{
    let config = data_source.endpoint_config(input.endpoint_id())?;
    let pending = Arc::new(Mutex::new(HashMap::new()));
    let consumer = Arc::new(CronEndpointConsumer {
        input: input.clone(),
        function,
        metrics: DataSourceEndpointMetrics::from_input(input)?,
        pending: Arc::clone(&pending),
        state: std::marker::PhantomData,
    });
    if input.result_stream().is_some() {
        input.set_result_consumer(Arc::new(CronResultConsumer { pending }));
    }
    input
        .stream()
        .environment()
        .register_endpoint_consumer(consumer.clone())?;
    if config.enabled {
        let schedule = LocalSchedule::parse(&config.schedule)?;
        let timezone = Tz::from_str(&config.timezone)
            .map_err(|error| RuntimeError::InvalidConfiguration(error.to_string()))?;
        data_source.add_job(Arc::new(CronJob {
            endpoint_id: config.id,
            endpoint_name: config.name,
            schedule,
            timezone,
            overlap_policy: config.overlap_policy,
            missed_run_policy: config.missed_run_policy,
            consumer: consumer.clone(),
            running: Arc::new(AtomicBool::new(false)),
        }))?;
    }
    Ok(consumer)
}

struct CronResultConsumer {
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<()>>>>,
}

impl<R> Consumer<R> for CronResultConsumer
where
    R: Send + Sync + 'static,
{
    async fn consume(&self, context: MessageContext, _payload: Payload<R>) {
        let Some(stream_id) = context.stream_id() else {
            tracing::warn!("cron result arrived without stream id");
            return;
        };
        let sender = self
            .pending
            .lock()
            .expect("cron pending-result lock poisoned")
            .remove(stream_id);
        let Some(sender) = sender else {
            tracing::warn!(%stream_id, "late cron endpoint result");
            return;
        };
        if sender.send(()).is_err() {
            tracing::warn!(%stream_id, "duplicate cron endpoint result");
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn croner_calculates_the_next_utc_occurrence() {
        let job = CronJob {
            endpoint_id: 1,
            endpoint_name: "hourly".to_owned(),
            schedule: LocalSchedule::parse("0 * * * *").expect("valid cron fixture"),
            timezone: Tz::from_str("UTC").expect("valid timezone fixture"),
            overlap_policy: ScheduleOverlapPolicy::Skip,
            missed_run_policy: ScheduleMissedRunPolicy::Skip,
            consumer: Arc::new(NoopConsumer),
            running: Arc::new(AtomicBool::new(false)),
        };
        let after = Utc
            .with_ymd_and_hms(2026, 8, 24, 12, 30, 0)
            .single()
            .expect("valid fixture");
        assert_eq!(
            job.next(after).expect("next occurrence"),
            Utc.with_ymd_and_hms(2026, 8, 24, 13, 0, 0)
                .single()
                .expect("valid fixture")
        );
    }

    #[test]
    fn local_interval_contract_and_constant_time_catch_up() {
        for invalid in [
            "@every",
            "@every 9ms",
            "@every 86400001ms",
            "@every 010ms",
            "@every +10ms",
            "@every -10ms",
            "@every 1s",
            "@every 0.1s",
            "@every  100ms",
            "@every 100ms ",
            "@everywhere 100ms",
        ] {
            assert!(LocalSchedule::parse(invalid).is_err(), "{invalid}");
        }
        for valid in ["@every 10ms", "@every 100ms", "@every 86400000ms"] {
            assert!(LocalSchedule::parse(valid).is_ok(), "{valid}");
        }
        let job = CronJob {
            endpoint_id: 1,
            endpoint_name: "interval".to_owned(),
            schedule: LocalSchedule::parse("@every 100ms").unwrap(),
            timezone: chrono_tz::UTC,
            overlap_policy: ScheduleOverlapPolicy::Skip,
            missed_run_policy: ScheduleMissedRunPolicy::Skip,
            consumer: Arc::new(NoopConsumer),
            running: Arc::new(AtomicBool::new(false)),
        };
        let start = DateTime::from_timestamp_micros(1793102400123456).unwrap();
        let first = job.next(start).unwrap();
        assert_eq!(first.timestamp_millis(), start.timestamp_millis() + 100);
        assert_eq!(first.timestamp_subsec_nanos() % 1_000_000, 0);
        let now = first + chrono::TimeDelta::milliseconds(999999999);
        let (latest, next, missed) = job.due(first, now).unwrap();
        assert!(missed);
        assert!(latest <= now && next > now);
        assert_eq!((latest - first).num_milliseconds() % 100, 0);
        assert_eq!(next - latest, chrono::TimeDelta::milliseconds(100));
        assert!(!job.due(first, first).unwrap().2);
    }

    struct NoopConsumer;

    impl Consumer<ScheduleTrigger> for NoopConsumer {
        async fn consume(&self, _context: MessageContext, _payload: Payload<ScheduleTrigger>) {}
    }
}
