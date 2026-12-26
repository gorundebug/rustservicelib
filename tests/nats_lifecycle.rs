//! Explicit native acceptance: NATS_URL must identify an isolated test broker.
use async_trait::async_trait;
use servicelib::{
    MessageContext, Payload, Stream,
    api::DataConnectorType,
    datasource::nats::{self, ConsumerMessage, HandlerError, HandlerResult, ResultContext},
    operators::InputStream,
    runtime::{
        config::{
            CallSemantics, InputStreamConfig, NatsDataConnectorConfig, NatsEndpointConfig,
            RuntimeConfig, StreamConfig,
        },
        datasource::StreamContext,
        environment::{Lifecycle, RuntimeEnvironment},
    },
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, Notify, mpsc};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Phase {
    Begin,
    Consume,
    Callback,
    End,
    Reject,
}
struct Handler {
    phase: Phase,
    entered: mpsc::UnboundedSender<MessageContext>,
    release: Arc<Notify>,
    consumed: AtomicUsize,
    ended: AtomicUsize,
    callback_finished: Arc<AtomicUsize>,
}
impl Handler {
    async fn hold(&self, context: MessageContext) {
        self.entered.send(context).unwrap();
        self.release.notified().await;
    }
}
#[async_trait]
impl nats::EndpointHandler<(), String, (), String> for Handler {
    async fn on_error(
        &self,
        context: MessageContext,
        _: StreamContext<String, (), String>,
        error: HandlerError,
    ) {
        assert_eq!(
            self.phase,
            Phase::Reject,
            "unexpected NATS failure: {error}"
        );
        self.entered.send(context).unwrap();
    }
    async fn begin_request(
        &self,
        context: MessageContext,
        _: StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, ())> {
        if self.phase == Phase::Reject {
            return Err("rejected".into());
        }
        if self.phase == Phase::Begin {
            self.hold(context.clone()).await;
        }
        Ok((context, ()))
    }
    async fn consume_message(
        &self,
        context: MessageContext,
        _: StreamContext<String, (), String>,
        _: Arc<Mutex<()>>,
        _: ConsumerMessage,
        result: Arc<ResultContext<(), String, (), String>>,
    ) -> HandlerResult {
        self.consumed.fetch_add(1, Ordering::SeqCst);
        if self.phase == Phase::Consume {
            self.hold(context.clone()).await;
        }
        if self.phase == Phase::Callback {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let finished = self.callback_finished.clone();
            result.set_result_callback(
                "result",
                Arc::new(move |context, _, _, _| {
                    let (entered, release, finished) =
                        (entered.clone(), release.clone(), finished.clone());
                    Box::pin(async move {
                        entered.send(context).unwrap();
                        release.notified().await;
                        finished.fetch_add(1, Ordering::SeqCst);
                        false
                    })
                }),
            )?;
            self.entered.send(context).unwrap();
        }
        // No-result requests deliberately do not call Done.
        Ok(())
    }
    async fn get_message_id(
        &self,
        _: &MessageContext,
        _: &StreamContext<String, (), String>,
        _: Arc<Mutex<()>>,
        _: &(),
    ) -> String {
        "result".into()
    }
    async fn end_request(
        &self,
        context: MessageContext,
        _: StreamContext<String, (), String>,
        _: &HandlerResult,
        _: Arc<Mutex<()>>,
    ) {
        if self.phase == Phase::End {
            self.hold(context).await;
        }
        if self.phase == Phase::Callback {
            assert_eq!(self.callback_finished.load(Ordering::SeqCst), 1);
        }
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
#[ignore = "requires isolated real NATS broker"]
async fn stop_retains_begin_consume_callbacks_and_end_until_cooperative_completion() {
    let url = std::env::var("NATS_URL").expect("NATS_URL");
    for phase in [
        Phase::Begin,
        Phase::Consume,
        Phase::Callback,
        Phase::End,
        Phase::Reject,
    ] {
        let env = RuntimeEnvironment::default();
        let c = NatsDataConnectorConfig {
            id: 1,
            name: "native".into(),
            kind: DataConnectorType::NATS,
            servers: vec![url.clone()],
            operation_timeout_ms: 2000,
            ..Default::default()
        };
        let e = NatsEndpointConfig {
            id: 2,
            name: "events".into(),
            id_data_connector: 1,
            kind: c.kind,
            enabled: true,
            subject: format!("lifecycle.{phase:?}"),
            ..Default::default()
        };
        let input_config = InputStreamConfig {
            stream: StreamConfig::new(3, "input"),
            endpoint_id: 2,
        };
        let result_config = StreamConfig::new(4, "result");
        env.publish_runtime_config(Arc::new(
            RuntimeConfig::from_parts(
                CallSemantics::FunctionCall,
                [],
                [input_config.clone().into(), result_config.clone().into()],
                [],
                [c.clone().into()],
                [e.clone().into()],
                [],
            )
            .unwrap(),
        ))
        .expect("valid test configuration");
        let input = InputStream::new(&input_config, env.clone());
        let results = Stream::<()>::new(&result_config, env.clone());
        if phase == Phase::Callback {
            input.set_source(&results).unwrap();
        }
        let source = nats::NatsDataSource::from_config(env, &c).unwrap();
        let (entered, mut events) = mpsc::unbounded_channel();
        let handler = Arc::new(Handler {
            phase,
            entered,
            release: Arc::new(Notify::new()),
            consumed: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            callback_finished: Arc::new(AtomicUsize::new(0)),
        });
        source.add_endpoint(input, handler.clone()).unwrap();
        let owner = MessageContext::new();
        source.start(owner.clone()).await.unwrap();
        let client = async_nats::connect(url.clone()).await.unwrap();
        client.publish(e.subject, "test".into()).await.unwrap();
        client.flush().await.unwrap();
        let request = tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap();
        if phase == Phase::Reject {
            source
                .stop(MessageContext::with_timeout(Duration::from_secs(2)))
                .await
                .unwrap();
            assert_eq!(handler.consumed.load(Ordering::SeqCst), 0);
            assert_eq!(handler.ended.load(Ordering::SeqCst), 0);
            continue;
        }
        let callback = if phase == Phase::Callback {
            let results = results.clone();
            let context = request.clone();
            let task = tokio::spawn(async move {
                results.emit(context, Payload::new(())).await;
            });
            tokio::time::timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap()
                .unwrap();
            Some(task)
        } else {
            None
        };
        assert!(
            source
                .stop(MessageContext::with_timeout(Duration::from_millis(30)))
                .await
                .is_err()
        );
        assert!(!owner.is_cancelled());
        assert!(request.is_cancelled());
        assert_eq!(
            handler.ended.load(Ordering::SeqCst),
            0,
            "{phase:?} ended before admitted work"
        );
        assert!(
            source.start(owner.clone()).await.is_err(),
            "cannot restart before drain"
        );
        let first_stop = source.stop(MessageContext::with_timeout(Duration::from_secs(3)));
        tokio::pin!(first_stop);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut first_stop)
                .await
                .is_err()
        );
        // Another Stop must honor its own deadline while the first holds the
        // lifecycle lock and waits for this same admitted handler/callback.
        assert!(
            tokio::time::timeout(
                Duration::from_millis(250),
                source.stop(MessageContext::with_timeout(Duration::from_millis(20)))
            )
            .await
            .expect("second Stop ignored its deadline")
            .is_err()
        );
        handler.release.notify_one();
        first_stop.await.unwrap();
        if let Some(task) = callback {
            task.await.unwrap();
        }
        source
            .stop(MessageContext::with_timeout(Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(handler.consumed.load(Ordering::SeqCst), 1);
        assert_eq!(handler.ended.load(Ordering::SeqCst), 1);
        if phase == Phase::Callback {
            results.emit(request, Payload::new(())).await;
            assert_eq!(
                handler.callback_finished.load(Ordering::SeqCst),
                1,
                "late result ignored"
            );
        }
    }
}

use servicelib::{datasink::nats as sink, runtime::config::SinkStreamConfig};
#[async_trait]
impl sink::EndpointHandler<(), String, (), String> for Handler {
    async fn on_error(
        &self,
        _: MessageContext,
        _: sink::StreamContext<String, (), String>,
        error: sink::HandlerError,
    ) {
        panic!("sink error: {error}");
    }
    async fn begin_request(
        &self,
        context: MessageContext,
        _: sink::StreamContext<String, (), String>,
    ) -> HandlerResult<(MessageContext, ())> {
        if self.phase == Phase::Reject {
            self.entered.send(context).unwrap();
            return Err("rejected".into());
        }
        if self.phase == Phase::Begin {
            self.hold(context.clone()).await;
        }
        Ok((context, ()))
    }
    async fn consume_message(
        &self,
        context: MessageContext,
        _: sink::StreamContext<String, (), String>,
        _: &mut (),
        _: Payload<String>,
        message: &mut sink::SinkMessage<(), String>,
    ) -> HandlerResult {
        self.consumed.fetch_add(1, Ordering::SeqCst);
        if self.phase == Phase::Consume {
            self.hold(context).await;
        }
        if self.phase == Phase::Callback {
            message
                .send(|result| {
                    result.unwrap();
                })
                .await?;
        }
        Ok(())
    }
    async fn end_request(
        &self,
        context: MessageContext,
        _: sink::StreamContext<String, (), String>,
        _: &HandlerResult,
        _: (),
    ) {
        if self.phase == Phase::End {
            self.hold(context).await;
        }
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
}
#[tokio::test]
#[ignore = "requires isolated real NATS broker"]
async fn sink_stop_retains_admitted_hooks_and_rejects_restart_until_drained() {
    use servicelib::Consumer;
    for phase in [
        Phase::Begin,
        Phase::Consume,
        Phase::Callback,
        Phase::End,
        Phase::Reject,
    ] {
        let env = RuntimeEnvironment::default();
        let c = NatsDataConnectorConfig {
            id: 1,
            name: "native".into(),
            kind: DataConnectorType::NATS,
            servers: vec![std::env::var("NATS_URL").unwrap()],
            operation_timeout_ms: 2000,
            ..Default::default()
        };
        let e = NatsEndpointConfig {
            id: 2,
            name: "events".into(),
            id_data_connector: 1,
            kind: c.kind,
            enabled: true,
            subject: "sink.lifecycle".into(),
            ..Default::default()
        };
        let sc = SinkStreamConfig {
            stream: StreamConfig::new(4, "sink"),
            endpoint_id: 2,
        };
        let upstream = StreamConfig::new(3, "upstream");
        env.publish_runtime_config(Arc::new(
            RuntimeConfig::from_parts(
                CallSemantics::FunctionCall,
                [],
                [upstream.clone().into(), sc.clone().into()],
                [],
                [c.clone().into()],
                [e.into()],
                [],
            )
            .unwrap(),
        ))
        .expect("valid test configuration");
        let stream = Stream::<String>::new(&upstream, env.clone())
            .sink_with_result::<(), String>(&sc)
            .unwrap();
        let source = sink::NatsDataSink::from_config(env, &c).unwrap();
        let (entered, mut events) = mpsc::unbounded_channel();
        let handler = Arc::new(Handler {
            phase,
            entered,
            release: Arc::new(Notify::new()),
            consumed: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            callback_finished: Arc::new(AtomicUsize::new(0)),
        });
        if phase == Phase::Callback {
            stream
                .stream()
                .set_consumer(Arc::new(HoldingDelivery(handler.clone())), 5);
        }
        let consumer =
            sink::make_nats_endpoint_consumer(&stream, source.clone(), handler.clone()).unwrap();
        source.start(MessageContext::new()).await.unwrap();
        let owner = MessageContext::new();
        let parent = owner.clone();
        let task = tokio::spawn(async move {
            consumer.consume(parent, Payload::new("test".into())).await;
        });
        let request = tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap();
        if phase != Phase::Reject {
            assert!(
                source
                    .stop(MessageContext::with_timeout(Duration::from_millis(30)))
                    .await
                    .is_err()
            );
            tokio::time::timeout(Duration::from_secs(1), request.cancelled())
                .await
                .unwrap();
            assert!(!owner.is_cancelled());
            if phase != Phase::Callback {
                assert_eq!(handler.ended.load(Ordering::SeqCst), 0);
            }
            assert!(source.start(MessageContext::new()).await.is_err());
            handler.release.notify_one();
        }
        source
            .stop(MessageContext::with_timeout(Duration::from_secs(3)))
            .await
            .unwrap();
        task.await.unwrap();
        source
            .stop(MessageContext::with_timeout(Duration::from_secs(1)))
            .await
            .unwrap();
        let expected = usize::from(phase != Phase::Reject);
        assert_eq!(handler.consumed.load(Ordering::SeqCst), expected);
        assert_eq!(handler.ended.load(Ordering::SeqCst), expected);
        if phase == Phase::Callback {
            assert_eq!(handler.callback_finished.load(Ordering::SeqCst), 1);
        }
    }
}
struct HoldingDelivery(Arc<Handler>);
impl servicelib::Consumer<()> for HoldingDelivery {
    async fn consume(&self, context: MessageContext, _: Payload<()>) {
        self.0.hold(context).await;
        self.0.callback_finished.fetch_add(1, Ordering::SeqCst);
    }
}
