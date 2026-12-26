use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::oneshot;

use servicelib::{
    MessageContext, Payload,
    datasource::{
        DataSource,
        localsource::{
            DataProducer, EndpointHandler, HandlerError, HandlerResult, ResultCallback,
            ResultContext, StreamContext, make_custom_endpoint_consumer,
        },
    },
    operators::{InputStream, MapFunction},
    runtime::{
        common::Consumer,
        config::{
            CallSemantics, CustomDataConnectorConfig, CustomEndpointConfig, InputStreamConfig,
            RuntimeConfig, StreamConfig,
        },
        environment::{Lifecycle, RuntimeEnvironment},
    },
};

struct OneValueProducer;

#[async_trait]
impl DataProducer<i32> for OneValueProducer {
    async fn start(
        &self,
        context: MessageContext,
        consumer: Arc<impl Consumer<i32> + 'static>,
    ) -> HandlerResult {
        consumer.consume(context, Payload::new(21)).await;
        Ok(())
    }

    async fn stop(&self, _context: MessageContext) {}
}

struct Double;

impl MapFunction<i32, i32> for Double {
    async fn map(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl servicelib::runtime::collector::Collect<i32>,
    ) {
        out.emit(context, Payload::new(*value * 2)).await;
    }
}

struct Handler {
    finished: Mutex<Option<oneshot::Sender<i32>>>,
}

#[async_trait]
impl EndpointHandler<(), i32, i32, String> for Handler {
    fn concurrency(&self, _stream: &StreamContext<i32, i32, String>) -> usize {
        1
    }

    async fn begin_request(
        &self,
        context: MessageContext,
        _stream: StreamContext<i32, i32, String>,
    ) -> Result<(MessageContext, ()), HandlerError> {
        Ok((context, ()))
    }

    async fn consume_message(
        &self,
        context: MessageContext,
        stream: StreamContext<i32, i32, String>,
        _handler_state: Arc<()>,
        value: Payload<i32>,
        result_context: Arc<ResultContext<(), i32, i32, String>>,
    ) -> HandlerResult {
        let done = Arc::clone(&result_context);
        let callback: ResultCallback<(), i32, i32, String> =
            Arc::new(move |_context, _stream, _state, value| {
                let done = Arc::clone(&done);
                Box::pin(async move {
                    assert_eq!(*value, 42);
                    done.done();
                    true
                })
            });
        result_context.set_result_callback("42", callback);
        stream.collect(context, *value).await;
        Ok(())
    }

    fn get_message_id(
        &self,
        _context: &MessageContext,
        _stream: &StreamContext<i32, i32, String>,
        _handler_state: &(),
        value: &i32,
    ) -> String {
        value.to_string()
    }

    async fn end_request(
        &self,
        _context: MessageContext,
        _stream: StreamContext<i32, i32, String>,
        result: &HandlerResult,
        _handler_state: Arc<()>,
    ) {
        assert!(result.is_ok());
        if let Some(finished) = self.finished.lock().unwrap().take() {
            let _ = finished.send(42);
        }
    }
}

#[tokio::test]
async fn custom_source_correlates_result_and_waits_for_done() {
    let environment = RuntimeEnvironment::default();
    let endpoint = CustomEndpointConfig {
        properties: Default::default(),
        enabled: true,
        id: 10,
        name: "Input endpoint".to_owned(),
        id_data_connector: 20,
        tracing_enabled: false,
    };
    environment
        .publish_runtime_config(Arc::new(
            RuntimeConfig::from_parts(
                CallSemantics::FunctionCall,
                [],
                [],
                [],
                [CustomDataConnectorConfig {
                    properties: Default::default(),
                    id: 20,
                    name: "Custom connector".to_owned(),
                }
                .into()],
                [endpoint.clone().into()],
                [],
            )
            .unwrap(),
        ))
        .expect("valid test configuration");
    let input = InputStream::<i32, i32, String>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(1, "Input"),
            endpoint_id: 10,
        },
        environment.clone(),
    );
    let result = input
        .stream()
        .map(&(StreamConfig::new(2, "Double").into()), Double)
        .unwrap();
    input.set_source(&result).unwrap();
    let (finished, wait_finished) = oneshot::channel();
    let data_source = make_custom_endpoint_consumer(
        input,
        &endpoint,
        OneValueProducer,
        Handler {
            finished: Mutex::new(Some(finished)),
        },
    )
    .unwrap();

    assert_eq!(data_source.id(), i32::MIN | 1);

    data_source.start(MessageContext::new()).await.unwrap();
    assert_eq!(wait_finished.await.unwrap(), 42);
    data_source.stop(MessageContext::new()).await.unwrap();
    let metrics = environment.metrics().render_prometheus();
    assert!(metrics.contains(
        r#"datasource_endpoint_messages_total{connector="Custom connector",endpoint="Input endpoint",protocol=""} 1"#
    ));
    assert!(!metrics.contains(r#"protocol="local""#));
}

struct DisabledProducer;
#[async_trait]
impl DataProducer<i32> for DisabledProducer {
    async fn start(
        &self,
        _: MessageContext,
        _: Arc<impl Consumer<i32> + 'static>,
    ) -> HandlerResult {
        panic!("disabled producer started")
    }
    async fn stop(&self, _: MessageContext) {
        panic!("disabled producer stopped")
    }
}
#[tokio::test]
async fn disabled_custom_source_does_not_invoke_producer() {
    let environment = RuntimeEnvironment::default();
    let endpoint = CustomEndpointConfig {
        properties: Default::default(),
        enabled: false,
        id: 10,
        name: "Input endpoint".to_owned(),
        id_data_connector: 20,
        tracing_enabled: false,
    };
    environment
        .publish_runtime_config(Arc::new(
            RuntimeConfig::from_parts(
                CallSemantics::FunctionCall,
                [],
                [],
                [],
                [CustomDataConnectorConfig {
                    properties: Default::default(),
                    id: 20,
                    name: "Custom connector".to_owned(),
                }
                .into()],
                [endpoint.clone().into()],
                [],
            )
            .unwrap(),
        ))
        .expect("valid test configuration");
    let input = InputStream::<i32, i32, String>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(1, "Input"),
            endpoint_id: 10,
        },
        environment.clone(),
    );
    let result = input
        .stream()
        .map(&(StreamConfig::new(2, "Double").into()), Double)
        .unwrap();
    input.set_source(&result).unwrap();
    let (finished, mut wait_finished) = oneshot::channel();
    let data_source = make_custom_endpoint_consumer(
        input,
        &endpoint,
        DisabledProducer,
        Handler {
            finished: Mutex::new(Some(finished)),
        },
    )
    .unwrap();

    assert_eq!(data_source.id(), i32::MIN | 1);

    data_source.start(MessageContext::new()).await.unwrap();
    tokio::task::yield_now().await;
    assert!(matches!(
        wait_finished.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    data_source.stop(MessageContext::new()).await.unwrap();
}

#[tokio::test]
async fn stopping_custom_source_keeps_accepted_handler_until_end_and_allows_retry() {
    use servicelib::runtime::environment::RuntimeError;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;
    #[derive(Default)]
    struct Probe {
        entered: Notify,
        finalizing: Notify,
        release: Notify,
        ends: AtomicUsize,
    }
    struct HeldHandler(Arc<Probe>);
    #[async_trait]
    impl EndpointHandler<(), i32, i32, String> for HeldHandler {
        fn concurrency(&self, _: &StreamContext<i32, i32, String>) -> usize {
            1
        }
        async fn begin_request(
            &self,
            context: MessageContext,
            _: StreamContext<i32, i32, String>,
        ) -> Result<(MessageContext, ()), HandlerError> {
            Ok((context, ()))
        }
        async fn consume_message(
            &self,
            context: MessageContext,
            _: StreamContext<i32, i32, String>,
            _: Arc<()>,
            _: Payload<i32>,
            _: Arc<ResultContext<(), i32, i32, String>>,
        ) -> HandlerResult {
            self.0.entered.notify_one();
            context.cancelled().await;
            Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "stopped").into())
        }
        fn get_message_id(
            &self,
            _: &MessageContext,
            _: &StreamContext<i32, i32, String>,
            _: &(),
            _: &i32,
        ) -> String {
            String::new()
        }
        async fn end_request(
            &self,
            context: MessageContext,
            _: StreamContext<i32, i32, String>,
            result: &HandlerResult,
            _: Arc<()>,
        ) {
            assert!(context.is_cancelled());
            assert!(result.is_err());
            self.0.finalizing.notify_one();
            self.0.release.notified().await;
            self.0.ends.fetch_add(1, Ordering::SeqCst);
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let environment = RuntimeEnvironment::default();
        let endpoint = CustomEndpointConfig {
            properties: Default::default(),
            enabled: true,
            id: 10,
            name: "held".into(),
            id_data_connector: 20,
            tracing_enabled: false,
        };
        environment
            .publish_runtime_config(Arc::new(
                RuntimeConfig::from_parts(
                    CallSemantics::FunctionCall,
                    [],
                    [],
                    [],
                    [CustomDataConnectorConfig {
                        properties: Default::default(),
                        id: 20,
                        name: "custom".into(),
                    }
                    .into()],
                    [endpoint.clone().into()],
                    [],
                )
                .unwrap(),
            ))
            .expect("valid test configuration");
        let input = InputStream::<i32, i32, String>::new(
            &InputStreamConfig {
                stream: StreamConfig::new(1, "input"),
                endpoint_id: 10,
            },
            environment,
        );
        let probe = Arc::new(Probe::default());
        let source = make_custom_endpoint_consumer(
            input,
            &endpoint,
            OneValueProducer,
            HeldHandler(probe.clone()),
        )
        .unwrap();
        let owner = MessageContext::new();
        source.start(owner.clone()).await.unwrap();
        probe.entered.notified().await;
        assert!(matches!(
            source
                .stop(MessageContext::with_timeout(
                    std::time::Duration::from_millis(20)
                ))
                .await,
            Err(RuntimeError::ContextCancelled)
        ));
        probe.finalizing.notified().await;
        assert_eq!(probe.ends.load(Ordering::SeqCst), 0);
        assert!(!owner.is_cancelled());
        probe.release.notify_one();
        source.stop(MessageContext::new()).await.unwrap();
        source.stop(MessageContext::new()).await.unwrap();
        assert_eq!(probe.ends.load(Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}
