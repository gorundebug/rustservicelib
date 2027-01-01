use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use servicelib::{
    CallError, CallGroupStreamConfig, CallMode, CallResult, CallableSubStream, Collect,
    MessageContext, Payload, SubStream, SubStreamCollector, SubStreamCollectorFunc,
    SubStreamConfig, SubStreamEntry,
    operators::{
        CallGroupFunction, CallGroupStream, MapFunction, make_group_call, make_ordered_group_call,
    },
    runtime::{
        config::{
            CallSemantics, MapStreamConfig, RuntimeConfig, RuntimeStreamConfig, StreamConfig,
        },
        environment::{RuntimeEnvironment, RuntimeResult},
    },
};

#[derive(Default)]
struct Results {
    first: CallResult<i32>,
    second: CallResult<i32>,
}

struct Function {
    outcomes: Arc<Mutex<Vec<Results>>>,
    stop: bool,
}
impl CallGroupFunction<i32, Results, i32> for Function {
    const CAN_STOP: bool = true;
    fn done(&self, _: MessageContext, _: &i32, results: &Results) -> bool {
        self.stop && results.first.ok()
    }
    async fn results(
        &self,
        ctx: MessageContext,
        value: &i32,
        results: &Results,
        out: &impl Collect<i32>,
    ) {
        assert!(ctx.deadline().is_none());
        assert!(results.first.ok());
        let copy = Results {
            first: CallResult {
                value: results.first.value.clone(),
                err: None,
            },
            second: CallResult {
                value: results.second.value.clone(),
                err: match results.second.err.as_ref() {
                    Some(CallError::NotStarted { cause, .. })
                        if matches!(cause.as_ref(), CallError::Stopped { .. }) =>
                    {
                        Some(CallError::NotStarted {
                            cause: Box::new(CallError::Stopped { cause: None }),
                            request_error: None,
                        })
                    }
                    Some(CallError::NotStarted { cause, .. })
                        if matches!(cause.as_ref(), CallError::DeadlineExceeded) =>
                    {
                        Some(CallError::NotStarted {
                            cause: Box::new(CallError::DeadlineExceeded),
                            request_error: None,
                        })
                    }
                    Some(error) => panic!("unexpected call error: {error}"),
                    None => None,
                },
            },
        };
        self.outcomes.lock().unwrap().push(copy);
        out.out(ctx, *value).await;
    }
}

struct Echo;
impl MapFunction<i32, i32> for Echo {
    async fn map(
        &self,
        ctx: MessageContext,
        _: &dyn servicelib::runtime::common::Stream,
        value: &i32,
        out: &impl Collect<i32>,
    ) {
        tokio::task::yield_now().await;
        out.out(ctx.clone(), *value).await;
        out.out(ctx, -1).await;
    }
}

struct Handle {
    entry: SubStream<i32, i32>,
    config: SubStreamConfig,
}
impl SubStreamEntry for Handle {
    fn config(&self) -> &SubStreamConfig {
        &self.config
    }
}
#[async_trait]
impl CallableSubStream<i32, i32> for Handle {
    async fn consume(
        &self,
        ctx: MessageContext,
        value: i32,
        collector: Arc<dyn SubStreamCollector<i32>>,
    ) -> RuntimeResult<()> {
        self.entry.consume(ctx, value, collector).await
    }
}

fn stream(id: i32, source: i32) -> StreamConfig {
    let mut cfg = StreamConfig::new(id, format!("S{id}"));
    cfg.id_source = source;
    cfg.id_service = 1;
    cfg.value_type = Some("int32".into());
    cfg
}

async fn run(mode: CallMode, stop: bool, request_wait: bool) -> Results {
    let first_cfg = SubStreamConfig::from(stream(1, 2));
    let second_cfg = SubStreamConfig::from(stream(3, 4));
    let root_cfg = SubStreamConfig::from(stream(5, 6));
    let a_cfg = MapStreamConfig::from(stream(2, 1));
    let b_cfg = MapStreamConfig::from(stream(4, 3));
    let group_cfg = CallGroupStreamConfig {
        stream: stream(6, 5),
        call_mode: mode,
        timeout: Duration::from_millis(if request_wait { 40 } else { 1000 }),
        stop_early: stop,
    };
    let env = RuntimeEnvironment::default();
    env.publish_runtime_config(Arc::new(
        RuntimeConfig::from_parts(
            CallSemantics::FunctionCall,
            [],
            [
                RuntimeStreamConfig::from(first_cfg.clone()),
                a_cfg.clone().into(),
                second_cfg.clone().into(),
                b_cfg.clone().into(),
                root_cfg.clone().into(),
                group_cfg.clone().into(),
            ],
            [],
            [],
            [],
            [],
        )
        .unwrap(),
    ))
    .unwrap();
    let entry = |cfg: SubStreamConfig, map: &MapStreamConfig| {
        let substream = SubStream::new(&cfg, env.clone());
        let output = substream.stream().map(map, Echo).unwrap();
        substream.set_source(&output).unwrap();
        Arc::new(Handle {
            entry: substream,
            config: cfg,
        }) as Arc<dyn servicelib::SubStreamHandle<i32, i32>>
    };
    let a = entry(first_cfg, &a_cfg);
    let b = entry(second_cfg, &b_cfg);
    let first = make_group_call(
        a,
        |_, value: &i32| Box::pin(std::future::ready(Ok(*value))),
        |r: &mut Results| &mut r.first,
    );
    let second = if mode == CallMode::Sequential {
        make_ordered_group_call(
            b,
            |_, value: &i32, results: &Results| {
                Box::pin(std::future::ready(Ok(
                    *value + **results.first.value.as_ref().unwrap()
                )))
            },
            |r: &mut Results| &mut r.second,
        )
    } else {
        make_group_call(
            b,
            move |ctx, value: &i32| {
                Box::pin(async move {
                    if request_wait {
                        ctx.cancelled().await;
                    }
                    Ok(*value)
                })
            },
            |r: &mut Results| &mut r.second,
        )
    };
    let outcomes = Arc::new(Mutex::new(Vec::new()));
    let root = SubStream::new(&root_cfg, env.clone());
    let group = CallGroupStream::make(
        &group_cfg,
        root.stream(),
        Function {
            outcomes: outcomes.clone(),
            stop,
        },
        vec![first, second],
    )
    .unwrap();
    root.set_source(&group).unwrap();
    env.build_runtime_streams().unwrap();
    env.finish_substream_calls().unwrap();
    root.consume(
        MessageContext::new(),
        5,
        Arc::new(SubStreamCollectorFunc(|_, result: Payload<i32>| {
            assert_eq!(*result, 5);
            std::future::ready(true)
        })),
    )
    .await
    .unwrap();
    outcomes.lock().unwrap().pop().unwrap()
}

#[tokio::test]
async fn sequential_reads_earlier_results() {
    let result = run(CallMode::Sequential, false, false).await;
    assert_eq!(result.first.value.as_deref(), Some(&5));
    assert_eq!(result.second.value.as_deref(), Some(&10));
}

#[tokio::test]
async fn parallel_deadline_and_early_stop_during_request() {
    for stop in [false, true] {
        let result = run(CallMode::Parallel, stop, true).await;
        assert_eq!(result.first.value.as_deref(), Some(&5));
        let Some(CallError::NotStarted { cause, .. }) = result.second.err else {
            panic!("call should have been skipped")
        };
        assert!(matches!(
            (stop, *cause),
            (true, CallError::Stopped { .. }) | (false, CallError::DeadlineExceeded)
        ));
    }
}
