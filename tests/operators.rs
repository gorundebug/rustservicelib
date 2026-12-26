use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};

use servicelib::{
    MessageContext, Payload,
    operators::{
        DelayFunction, JoinFunction, KeyByFunction, LinkStream, MapFunction, MultiJoinFunction,
        ProcessFunction, downcast_join_values,
    },
    runtime::{
        common::Consumer,
        config::{
            CallSemantics, Config, InputStreamConfig, JoinStreamConfig, JoinType, LinkConfig,
            MapStreamConfig, MultiJoinStreamConfig, RuntimeConfig, RuntimeStreamConfig,
            StreamConfig,
        },
        datastruct::KeyValue,
        environment::RuntimeEnvironment,
        store::JoinValues,
        stream::Stream,
    },
};

#[derive(Clone, Serialize, Deserialize)]
struct OperatorTestConfig {
    streams: Vec<RuntimeStreamConfig>,
    links: Vec<LinkConfig>,
}

impl Config for OperatorTestConfig {
    fn apply_environment(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn streams(&self) -> Vec<RuntimeStreamConfig> {
        self.streams.clone()
    }

    fn links(&self) -> Vec<LinkConfig> {
        self.links.clone()
    }
}

fn test_environment(
    overrides: Vec<RuntimeStreamConfig>,
    links: Vec<LinkConfig>,
) -> RuntimeEnvironment {
    let overridden = overrides
        .iter()
        .map(|config| config.stream().id)
        .collect::<std::collections::HashSet<_>>();
    let mut streams = (1..=20)
        .filter(|id| !overridden.contains(id))
        .map(|id| {
            RuntimeStreamConfig::Map(MapStreamConfig::from(StreamConfig::new(
                id,
                format!("Stream {id}"),
            )))
        })
        .collect::<Vec<_>>();
    streams.extend(overrides);
    let config = OperatorTestConfig { streams, links };
    let environment = RuntimeEnvironment::default();
    environment
        .publish_runtime_config(Arc::new(
            RuntimeConfig::new(&config).expect("valid operator test runtime config"),
        ))
        .expect("valid test configuration");
    environment
}

struct Capture<T>(Mutex<Vec<(MessageContext, Arc<T>)>>);

impl<T> Default for Capture<T> {
    fn default() -> Self {
        Self(Mutex::new(Vec::new()))
    }
}

impl<T> Consumer<T> for Capture<T>
where
    T: Send + Sync + 'static,
{
    async fn consume(&self, context: MessageContext, payload: Payload<T>) {
        self.0
            .lock()
            .expect("capture lock poisoned")
            .push((context, payload.into_arc()));
    }
}

struct Double;

struct OrderedDirectConsumer {
    name: &'static str,
    caller: Option<tokio::task::Id>,
    events: Arc<Mutex<Vec<(&'static str, &'static str)>>>,
}

impl Consumer<i32> for OrderedDirectConsumer {
    async fn consume(&self, _context: MessageContext, _payload: Payload<i32>) {
        assert_eq!(tokio::task::try_id(), self.caller);
        self.events.lock().unwrap().push((self.name, "enter"));
        tokio::task::yield_now().await;
        self.events.lock().unwrap().push((self.name, "leave"));
    }
}

#[tokio::test]
async fn split_order_reorders_direct_awaited_branches() {
    for first_ordered in [false, true] {
        let links = vec![
            LinkConfig {
                properties: Default::default(),
                from: 2,
                to: 3,
                call_semantics: CallSemantics::FunctionCall,
                order: if first_ordered { 1 } else { 2 },
            },
            LinkConfig {
                properties: Default::default(),
                from: 2,
                to: 4,
                call_semantics: CallSemantics::FunctionCall,
                order: if first_ordered { 2 } else { 1 },
            },
        ];
        let environment = test_environment(
            vec![RuntimeStreamConfig::Split(
                StreamConfig::new(2, "Split").into(),
            )],
            links,
        );
        let input = servicelib::operators::InputStream::<i32, (), ()>::new(
            &InputStreamConfig {
                stream: StreamConfig::new(1, "Input"),
                endpoint_id: 10,
            },
            environment.clone(),
        );
        let split: [Stream<i32>; 2] = input
            .stream()
            .split(&StreamConfig::new(2, "Split").into())
            .unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        for (index, name) in ["first", "second"].into_iter().enumerate() {
            split[index].set_consumer(
                Arc::new(OrderedDirectConsumer {
                    name,
                    caller: tokio::task::try_id(),
                    events: Arc::clone(&events),
                }),
                3 + index as i32,
            );
        }
        environment.build_runtime_streams().unwrap();

        input.consume(MessageContext::new(), 42).await;

        let (early, late) = if first_ordered {
            ("first", "second")
        } else {
            ("second", "first")
        };
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                (early, "enter"),
                (early, "leave"),
                (late, "enter"),
                (late, "leave")
            ],
        );
    }
}

struct ConcurrentMergeConsumer {
    barrier: tokio::sync::Barrier,
    values: Mutex<Vec<Arc<i32>>>,
}

impl Consumer<i32> for ConcurrentMergeConsumer {
    async fn consume(&self, _context: MessageContext, payload: Payload<i32>) {
        self.barrier.wait().await;
        tokio::task::yield_now().await;
        self.values.lock().unwrap().push(payload.into_arc());
    }
}

#[tokio::test]
async fn merge_does_not_serialize_independent_direct_calls_or_copy_payloads() {
    let environment = test_environment(Vec::new(), Vec::new());
    let inputs = [1, 2].map(|id| {
        servicelib::operators::InputStream::<i32, (), ()>::new(
            &InputStreamConfig {
                stream: StreamConfig::new(id, format!("Input {id}")),
                endpoint_id: 10 + id,
            },
            environment.clone(),
        )
    });
    let merged = inputs[0]
        .stream()
        .merge(
            &StreamConfig::new(3, "Merge").into(),
            &[inputs[1].stream().clone()],
        )
        .unwrap();
    let capture = Arc::new(ConcurrentMergeConsumer {
        barrier: tokio::sync::Barrier::new(2),
        values: Mutex::new(Vec::new()),
    });
    merged.set_consumer(Arc::clone(&capture), 4);
    environment.build_runtime_streams().unwrap();
    let first = Payload::new(11);
    let second = Payload::new(22);
    let (first, first_owner) = first.share();
    let (second, second_owner) = second.share();
    let first_owner = first_owner.into_arc();
    let second_owner = second_owner.into_arc();

    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            inputs[0].stream().emit(MessageContext::new(), first),
            inputs[1].stream().emit(MessageContext::new(), second),
        );
    })
    .await
    .expect("both direct calls must enter the collector before either finishes");

    let values = capture.values.lock().unwrap();
    assert_eq!(values.len(), 2, "direct calls must await their collectors");
    assert!(values.iter().any(|value| Arc::ptr_eq(value, &first_owner)));
    assert!(values.iter().any(|value| Arc::ptr_eq(value, &second_owner)));
}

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

struct ToKeyValue;

impl KeyByFunction<i32, String, i32> for ToKeyValue {
    async fn key_by(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl servicelib::runtime::collector::Collect<KeyValue<String, i32>>,
    ) {
        out.emit(
            context,
            Payload::new(KeyValue {
                key: format!("key-{}", *value),
                value: *value,
            }),
        )
        .await;
    }
}

struct EvenOrError;

impl ProcessFunction<i32, i32, String> for EvenOrError {
    async fn process(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl servicelib::runtime::collector::Collect<i32>,
        error: &impl servicelib::runtime::collector::Collect<String>,
    ) {
        if *value % 2 == 0 {
            out.collect(context, *value).await;
        } else {
            error
                .emit(context, Payload::new(format!("odd: {}", *value)))
                .await;
        }
    }
}

#[tokio::test]
async fn input_and_map_use_parent_stream_api() {
    let environment = test_environment(Vec::new(), Vec::new());
    let input = servicelib::operators::InputStream::<i32, (), ()>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(1, "Input"),
            endpoint_id: 10,
        },
        environment,
    );
    let mapped = input
        .stream()
        .map(&(StreamConfig::new(2, "Double").into()), Double)
        .unwrap();
    let capture = Arc::new(Capture::default());
    mapped.set_consumer(Arc::clone(&capture), 3);

    input.consume(MessageContext::new(), 21).await;

    let values = capture.0.lock().unwrap();
    assert_eq!(*values[0].1, 42);
}

#[test]
fn stream_keeps_its_immutable_identity_across_runtime_snapshots() {
    let environment = test_environment(Vec::new(), Vec::new());
    let stream = Stream::<i32>::new(
        &StreamConfig::new(1, "constructor value is not retained"),
        environment.clone(),
    );
    assert_eq!(stream.name(), "Stream 1");

    let replacement = OperatorTestConfig {
        streams: vec![RuntimeStreamConfig::Map(MapStreamConfig::from(
            StreamConfig::new(1, "Reloaded Stream"),
        ))],
        links: Vec::new(),
    };
    environment
        .publish_runtime_config(Arc::new(
            RuntimeConfig::new(&replacement).expect("valid replacement snapshot"),
        ))
        .expect("valid test configuration");

    assert_eq!(stream.name(), "Stream 1");
}

#[tokio::test]
async fn key_by_and_process_are_available_from_the_parent_stream() {
    let environment = test_environment(Vec::new(), Vec::new());
    let key_source = Stream::new(&StreamConfig::new(1, "Key Input"), environment.clone());
    let keyed = key_source
        .key_by(&(StreamConfig::new(2, "Key By").into()), ToKeyValue)
        .unwrap();
    let keyed_capture = Arc::new(Capture::default());
    keyed.set_consumer(Arc::clone(&keyed_capture), 3);
    key_source
        .emit(MessageContext::new(), Payload::new(7))
        .await;
    {
        let keyed_values = keyed_capture.0.lock().unwrap();
        assert_eq!(keyed_values[0].1.key, "key-7");
        assert_eq!(keyed_values[0].1.value, 7);
    }

    let process_source = Stream::new(&StreamConfig::new(4, "Process Input"), environment);
    let (values, errors) = process_source
        .process(&(StreamConfig::new(3, "Process").into()), EvenOrError)
        .unwrap();
    let values_capture = Arc::new(Capture::default());
    let errors_capture = Arc::new(Capture::default());
    values.set_consumer(Arc::clone(&values_capture), 5);
    errors.set_consumer(Arc::clone(&errors_capture), -5);
    process_source
        .emit(MessageContext::new(), Payload::new(2))
        .await;
    process_source
        .emit(MessageContext::new(), Payload::new(3))
        .await;

    assert_eq!(*values_capture.0.lock().unwrap()[0].1, 2);
    assert_eq!(&*errors_capture.0.lock().unwrap()[0].1, "odd: 3");
}

#[tokio::test]
async fn input_result_source_routes_pipeline_results_back_to_endpoint() {
    let environment = test_environment(Vec::new(), Vec::new());
    let input = servicelib::operators::InputStream::<i32, i32, String>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(1, "Input"),
            endpoint_id: 10,
        },
        environment,
    );
    let mapped = input
        .stream()
        .map(&(StreamConfig::new(2, "Double").into()), Double)
        .unwrap();
    input.set_source(&mapped).unwrap();
    let generated_router = Arc::new(Capture::default());
    input.set_result_consumer(generated_router.clone());
    let capture = Arc::new(Capture::default());
    input.set_result_consumer(capture.clone());

    input.consume(MessageContext::new(), 21).await;

    assert_eq!(*capture.0.lock().unwrap()[0].1, 42);
    assert!(generated_router.0.lock().unwrap().is_empty());
    assert_eq!(input.result_stream().unwrap().id(), 2);
    assert_eq!(input.error_stream().id(), -1);
}

struct CountUntilThree;

impl MapFunction<i32, i32> for CountUntilThree {
    async fn map(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl servicelib::runtime::collector::Collect<i32>,
    ) {
        if *value < 3 {
            out.emit(context, Payload::new(*value + 1)).await;
        }
    }
}

#[tokio::test]
async fn link_stream_can_bind_its_source_after_graph_construction() {
    let environment = test_environment(Vec::new(), Vec::new());
    let input = Stream::new(&StreamConfig::new(1, "Input"), environment.clone());
    let link = LinkStream::make(&(StreamConfig::new(2, "Cycle Link").into()), environment);
    let counted = link
        .stream()
        .map(
            &(StreamConfig::new(3, "Count Until Three").into()),
            CountUntilThree,
        )
        .unwrap();
    let capture = Arc::new(Capture::default());
    counted.set_consumer(Arc::clone(&capture), 4);
    link.set_source(&input).unwrap();

    input.emit(MessageContext::new(), Payload::new(1)).await;

    assert_eq!(*capture.0.lock().unwrap()[0].1, 2);
    assert_eq!(link.source().unwrap().id(), input.id());
}

#[tokio::test]
async fn convert_emits_native_converted_value() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let converted = source
        .convert::<u64>(&StreamConfig::new(2, "Convert").into())
        .unwrap();
    let capture = Arc::new(Capture::default());
    converted.set_consumer(Arc::clone(&capture), 3);
    source
        .emit(MessageContext::new(), Payload::new(42u32))
        .await;
    assert_eq!(*capture.0.lock().unwrap()[0].1, 42u64);
}

#[tokio::test]
async fn flat_map_iterable_needs_no_user_function_like_go() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let items = source
        .flat_map_iterable::<i32>(&(StreamConfig::new(2, "Items").into()))
        .unwrap();
    let capture = Arc::new(Capture::default());
    items.set_consumer(Arc::clone(&capture), 3);

    source
        .emit(MessageContext::new(), Payload::new(vec![1, 2, 3]))
        .await;

    let captured = capture.0.lock().unwrap();
    assert_eq!(
        captured
            .iter()
            .map(|(_, value)| **value)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
}

#[tokio::test]
async fn split_shares_payload_and_dispatches_async_branch_first() {
    let environment = test_environment(
        Vec::new(),
        vec![
            LinkConfig {
                properties: Default::default(),
                from: 2,
                to: 3,
                call_semantics: CallSemantics::ParallelCall,
                order: 0,
            },
            LinkConfig {
                properties: Default::default(),
                from: 2,
                to: 4,
                call_semantics: CallSemantics::FunctionCall,
                order: 0,
            },
        ],
    );
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let [async_branch, direct_branch] = source
        .split(&(StreamConfig::new(2, "Split").into()))
        .unwrap();
    let async_capture = Arc::new(Capture::default());
    let direct_capture = Arc::new(Capture::default());
    async_branch.set_consumer(Arc::clone(&async_capture), 3);
    direct_branch.set_consumer(Arc::clone(&direct_capture), 4);
    let (expected_payload, payload) = Payload::new(String::from("message")).share();
    let expected = expected_payload.into_arc();

    source.environment().build_runtime_streams().unwrap();
    source.emit(MessageContext::new(), payload).await;
    tokio::task::yield_now().await;

    let async_value = async_capture.0.lock().unwrap()[0].1.clone();
    let direct_value = direct_capture.0.lock().unwrap()[0].1.clone();
    assert!(Arc::ptr_eq(&expected, &async_value));
    assert!(Arc::ptr_eq(&expected, &direct_value));
}

struct FixedDelay(Duration);

impl DelayFunction<i32> for FixedDelay {
    async fn duration(
        &self,
        _context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        _value: &i32,
    ) -> Duration {
        self.0
    }
}

#[tokio::test]
async fn positive_delay_does_not_emit_after_context_cancellation() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let delayed = source
        .delay(
            &(StreamConfig::new(2, "Delay").into()),
            FixedDelay(Duration::from_secs(60)),
        )
        .unwrap();
    let capture = Arc::new(Capture::default());
    delayed.set_consumer(Arc::clone(&capture), 3);
    let context = MessageContext::new();

    source.emit(context.clone(), Payload::new(1)).await;
    context.cancel();
    tokio::time::sleep(Duration::from_millis(10)).await;

    assert!(capture.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn zero_delay_emits_even_if_context_is_already_cancelled() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let delayed = source
        .delay(
            &(StreamConfig::new(2, "Delay").into()),
            FixedDelay(Duration::ZERO),
        )
        .unwrap();
    let capture = Arc::new(Capture::default());
    delayed.set_consumer(Arc::clone(&capture), 3);
    let context = MessageContext::new();
    context.cancel();

    source.emit(context, Payload::new(1)).await;

    assert_eq!(capture.0.lock().unwrap().len(), 1);
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Event {
    Number(i32),
    Text(String),
}

#[tokio::test]
async fn case_routes_to_the_selected_typed_branch() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let cases = source
        .case(
            &(StreamConfig::new(2, "Case").into()),
            |event: &Event| match event {
                Event::Number(_) => 0,
                Event::Text(_) => 1,
            },
        )
        .unwrap();
    let numbers = cases.when(&(StreamConfig::new(3, "Number").into()));
    let texts = cases.when(&(StreamConfig::new(4, "Text").into()));
    let number_capture = Arc::new(Capture::default());
    let text_capture = Arc::new(Capture::default());
    numbers.set_consumer(Arc::clone(&number_capture), 5);
    texts.set_consumer(Arc::clone(&text_capture), 6);
    source.environment().build_runtime_streams().unwrap();

    let case_links = source
        .environment()
        .graph_links()
        .into_iter()
        .filter(|link| link.from == 2)
        .map(|link| link.to)
        .collect::<Vec<_>>();
    assert_eq!(case_links, vec![3, 4]);

    source
        .emit(MessageContext::new(), Payload::new(Event::Number(42)))
        .await;
    source
        .emit(
            MessageContext::new(),
            Payload::new(Event::Text("hello".to_owned())),
        )
        .await;

    assert_eq!(*number_capture.0.lock().unwrap()[0].1, Event::Number(42));
    assert_eq!(
        *text_capture.0.lock().unwrap()[0].1,
        Event::Text("hello".to_owned())
    );
}

#[tokio::test]
#[should_panic(expected = "case selector returned branch")]
async fn case_rejects_out_of_bounds_index() {
    let environment = test_environment(Vec::new(), Vec::new());
    let source = Stream::new(&StreamConfig::new(1, "Input"), environment);
    let cases = source
        .case(&(StreamConfig::new(2, "Case").into()), |_: &i32| usize::MAX)
        .unwrap();
    let branch = cases.when(&(StreamConfig::new(3, "When").into()));
    branch.set_consumer(Arc::new(Capture::default()), 4);
    source.environment().build_runtime_streams().unwrap();
    source.emit(MessageContext::new(), Payload::new(42)).await;
}

struct SumJoin;

impl JoinFunction<String, i32, i32, i32> for SumJoin {
    async fn join(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        _key: String,
        left: Vec<i32>,
        right: Vec<i32>,
        out: &impl servicelib::runtime::collector::Collect<i32>,
        error: Option<servicelib::runtime::environment::RuntimeError>,
    ) -> bool {
        assert!(error.is_none());
        out.emit(
            context,
            Payload::new(left.iter().sum::<i32>() + right.iter().sum::<i32>()),
        )
        .await;
        true
    }
}

#[tokio::test]
async fn inner_join_waits_for_both_sides_and_removes_processed_key() {
    let join_config = JoinStreamConfig {
        join_storage: servicelib::runtime::config::JoinStorageGroup {
            hash_map: Some(servicelib::runtime::config::HashMapJoinStorageConfig {}),
            ..Default::default()
        },
        stream: StreamConfig::new(3, "Join"),
        join_type: JoinType::Inner,
        ttl: Duration::from_secs(1),
        renew_ttl: false,
    };
    let environment = test_environment(vec![join_config.clone().into()], Vec::new());
    let left = Stream::new(&StreamConfig::new(1, "Left"), environment.clone());
    let right = Stream::new(&StreamConfig::new(2, "Right"), environment);
    let joined = left.join(&join_config, &right, SumJoin).unwrap();
    let capture = Arc::new(Capture::default());
    joined.set_consumer(Arc::clone(&capture), 4);
    let context = MessageContext::new();

    left.emit(
        context.clone(),
        Payload::new(KeyValue {
            key: "order".to_owned(),
            value: 10,
        }),
    )
    .await;
    assert!(capture.0.lock().unwrap().is_empty());

    right
        .emit(
            context,
            Payload::new(KeyValue {
                key: "order".to_owned(),
                value: 7,
            }),
        )
        .await;
    assert_eq!(*capture.0.lock().unwrap()[0].1, 17);
}

struct EmitOnExpiry {
    calls: Mutex<usize>,
}

impl JoinFunction<String, i32, i32, usize> for EmitOnExpiry {
    async fn join(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        _key: String,
        _left: Vec<i32>,
        _right: Vec<i32>,
        out: &impl servicelib::runtime::collector::Collect<usize>,
        error: Option<servicelib::runtime::environment::RuntimeError>,
    ) -> bool {
        assert!(error.is_none());
        let call = {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            *calls
        };
        if call == 2 {
            out.emit(context, Payload::new(call)).await;
            true
        } else {
            false
        }
    }
}

#[tokio::test]
async fn join_invokes_the_same_callback_when_ttl_expires() {
    let join_config = JoinStreamConfig {
        join_storage: servicelib::runtime::config::JoinStorageGroup {
            hash_map: Some(servicelib::runtime::config::HashMapJoinStorageConfig {}),
            ..Default::default()
        },
        stream: StreamConfig::new(3, "Join"),
        join_type: JoinType::Outer,
        ttl: Duration::from_millis(10),
        renew_ttl: false,
    };
    let environment = test_environment(vec![join_config.clone().into()], Vec::new());
    let left = Stream::new(&StreamConfig::new(1, "Left"), environment.clone());
    let right = Stream::new(&StreamConfig::new(2, "Right"), environment);
    let joined = left
        .join(
            &join_config,
            &right,
            EmitOnExpiry {
                calls: Mutex::new(0),
            },
        )
        .unwrap();
    let capture = Arc::new(Capture::default());
    joined.set_consumer(Arc::clone(&capture), 4);

    left.emit(
        MessageContext::new(),
        Payload::new(KeyValue {
            key: "order".to_owned(),
            value: 10,
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert_eq!(*capture.0.lock().unwrap()[0].1, 2);
}

struct ThreeWayJoin;

impl MultiJoinFunction<String, String> for ThreeWayJoin {
    async fn multi_join(
        &self,
        context: MessageContext,
        _stream: &dyn servicelib::runtime::common::Stream,
        key: String,
        values: JoinValues,
        out: &impl servicelib::runtime::collector::Collect<String>,
        error: Option<servicelib::runtime::environment::RuntimeError>,
    ) -> bool {
        assert!(error.is_none());
        let left = downcast_join_values::<i32>(&values, 0);
        let names = downcast_join_values::<String>(&values, 1);
        let enabled = downcast_join_values::<bool>(&values, 2);
        if names.is_empty() || enabled.is_empty() {
            return false;
        }
        out.emit(
            context,
            Payload::new(format!("{key}:{}:{}:{}", left[0], names[0], enabled[0])),
        )
        .await;
        true
    }
}

#[tokio::test]
async fn multi_join_accepts_heterogeneous_typed_inputs() {
    let join_config = MultiJoinStreamConfig {
        join_storage: servicelib::runtime::config::JoinStorageGroup {
            hash_map: Some(servicelib::runtime::config::HashMapJoinStorageConfig {}),
            ..Default::default()
        },
        stream: StreamConfig::new(4, "MultiJoin"),
        ttl: Duration::from_secs(1),
        renew_ttl: false,
    };
    let environment = test_environment(vec![join_config.clone().into()], Vec::new());
    let left = Stream::new(&StreamConfig::new(1, "Left"), environment.clone());
    let names = Stream::new(&StreamConfig::new(2, "Names"), environment.clone());
    let flags = Stream::new(&StreamConfig::new(3, "Flags"), environment);
    let joined = left.multi_join(&join_config, ThreeWayJoin).unwrap();
    joined.add(&names).unwrap();
    joined.add(&flags).unwrap();
    let capture = Arc::new(Capture::default());
    joined.stream().set_consumer(Arc::clone(&capture), 5);
    let context = MessageContext::new();

    left.emit(
        context.clone(),
        Payload::new(KeyValue {
            key: "key".to_owned(),
            value: 10,
        }),
    )
    .await;
    names
        .emit(
            context.clone(),
            Payload::new(KeyValue {
                key: "key".to_owned(),
                value: "name".to_owned(),
            }),
        )
        .await;
    flags
        .emit(
            context,
            Payload::new(KeyValue {
                key: "key".to_owned(),
                value: true,
            }),
        )
        .await;

    assert_eq!(&*capture.0.lock().unwrap()[0].1, "key:10:name:true");
}

#[tokio::test]
async fn source_context_preserves_shared_payload_identity() {
    let config = InputStreamConfig {
        stream: StreamConfig::new(1, "Input"),
        endpoint_id: 10,
    };
    let environment = test_environment(vec![config.clone().into()], Vec::new());
    let input =
        servicelib::operators::InputStream::<String, String, String>::new(&config, environment);
    let capture = Arc::new(Capture::default());
    input.stream().set_consumer(Arc::clone(&capture), 2);
    let context = servicelib::runtime::datasource::StreamContext::new(input);
    let original = Arc::new(String::from("shared order"));
    context
        .collect_payload(
            MessageContext::new(),
            Payload::Shared(Arc::clone(&original)),
        )
        .await;
    let captured = capture.0.lock().unwrap();
    assert!(Arc::ptr_eq(&original, &captured[0].1));
}

#[tokio::test]
async fn one_function_instance_is_shared_by_independently_configured_operators() {
    struct SharedMap(std::sync::atomic::AtomicUsize);

    impl MapFunction<i32, i32> for SharedMap {
        async fn map(
            &self,
            context: MessageContext,
            _stream: &dyn servicelib::runtime::common::Stream,
            value: &i32,
            out: &impl servicelib::runtime::collector::Collect<i32>,
        ) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            out.collect(context, *value * 2).await;
        }
    }

    let environment = test_environment(Vec::new(), Vec::new());
    let first = servicelib::operators::InputStream::<i32, (), ()>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(1, "First input"),
            endpoint_id: 10,
        },
        environment.clone(),
    );
    let second = servicelib::operators::InputStream::<i32, (), ()>::new(
        &InputStreamConfig {
            stream: StreamConfig::new(4, "Second input"),
            endpoint_id: 11,
        },
        environment,
    );
    let function = Arc::new(SharedMap(std::sync::atomic::AtomicUsize::new(0)));
    let first_map = first
        .stream()
        .map(
            &StreamConfig::new(2, "First map").into(),
            Arc::clone(&function),
        )
        .unwrap();
    let second_map = second
        .stream()
        .map(
            &StreamConfig::new(5, "Second map").into(),
            Arc::clone(&function),
        )
        .unwrap();
    let first_capture = Arc::new(Capture::default());
    let second_capture = Arc::new(Capture::default());
    first_map.set_consumer(Arc::clone(&first_capture), 3);
    second_map.set_consumer(Arc::clone(&second_capture), 6);

    tokio::join!(
        first.consume(MessageContext::new(), 21),
        second.consume(MessageContext::new(), 7),
    );

    assert_eq!(function.0.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(first_map.id(), 2);
    assert_eq!(second_map.id(), 5);
    assert_eq!(*first_capture.0.lock().unwrap()[0].1, 42);
    assert_eq!(*second_capture.0.lock().unwrap()[0].1, 14);
}
