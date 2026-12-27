//! SubStream and Transaction calls declared by the function makers of one graph.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use crate::{
    api::TransformationType,
    runtime::{
        config::{RuntimeStreamConfig, SubStreamConfig},
        environment::{RuntimeError, RuntimeResult},
    },
};

/// Identifies a callable SubStream or Transaction. The accessors of a generated
/// service return values that implement it.
pub trait SubStreamEntry: Send + Sync {
    fn config(&self) -> &SubStreamConfig;
}

/// Entries that business code may call.
fn is_entry(config: &RuntimeStreamConfig) -> bool {
    matches!(
        config.transformation_type(),
        TransformationType::SubStream | TransformationType::Transaction
    )
}

/// One registered call: the stream whose function calls the SubStream entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubStreamCall {
    pub caller_id: i32,
    pub caller_name: String,
    pub entry_id: i32,
    pub entry_name: String,
}

#[derive(Clone)]
pub(crate) struct CallingStream {
    pub(crate) id: i32,
    pub(crate) name: String,
}

#[derive(Default)]
struct State {
    calls: Vec<SubStreamCall>,
    failures: Vec<String>,
    finished: bool,
}

#[derive(Default)]
pub(crate) struct SubStreamCalls(Mutex<State>);

impl SubStreamCalls {
    pub(crate) fn register(&self, caller: Option<&CallingStream>, entry: &dyn SubStreamEntry) {
        let mut state = self.0.lock().expect("SubStream calls lock poisoned");
        if state.finished {
            drop(state);
            panic!("SubStream call registered after the graph was built");
        }
        let Some(caller) = caller else {
            state.failures.push(
                "register_substream_call needs the environment passed to a function maker: \
                 the service environment has no calling stream"
                    .to_owned(),
            );
            return;
        };
        let entry = &entry.config().stream;
        if state
            .calls
            .iter()
            .any(|call| call.caller_id == caller.id && call.entry_id == entry.id)
        {
            state.failures.push(format!(
                "stream {:?} registers the call of SubStream {:?} twice",
                caller.name, entry.name
            ));
            return;
        }
        state.calls.push(SubStreamCall {
            caller_id: caller.id,
            caller_name: caller.name.clone(),
            entry_id: entry.id,
            entry_name: entry.name.clone(),
        });
    }

    pub(crate) fn list(&self) -> Vec<SubStreamCall> {
        self.0
            .lock()
            .expect("SubStream calls lock poisoned")
            .calls
            .clone()
    }

    /// Closes the registration and rejects calls the graph cannot contain.
    pub(crate) fn finish(
        &self,
        configs: &[Arc<RuntimeStreamConfig>],
        registered: &HashSet<i32>,
    ) -> RuntimeResult<()> {
        let mut state = self.0.lock().expect("SubStream calls lock poisoned");
        state.finished = true;
        let streams = configs
            .iter()
            .map(|config| (config.stream().id, config.as_ref()))
            .filter(|(id, _)| registered.contains(id))
            .collect::<HashMap<_, _>>();
        let mut failures = state.failures.clone();
        for call in &state.calls {
            if !streams.contains_key(&call.caller_id) {
                failures.push(format!(
                    "stream {:?} that calls SubStream {:?} is not in the graph",
                    call.caller_name, call.entry_name
                ));
            }
            if streams
                .get(&call.entry_id)
                .is_none_or(|config| !is_entry(config))
            {
                failures.push(format!(
                    "stream {:?} calls {:?}, which is not a SubStream or a Transaction of this graph",
                    call.caller_name, call.entry_name
                ));
            }
        }
        if failures.is_empty()
            && let Some(cycle) = find_cycle(&state.calls, &streams)
        {
            failures.push(format!(
                "SubStream calls form a cycle: {}",
                cycle.join(" -> ")
            ));
        }
        if failures.is_empty() {
            return Ok(());
        }
        Err(RuntimeError::InvalidConfiguration(format!(
            "invalid SubStream calls: {}",
            failures.join("; ")
        )))
    }
}

fn find_cycle(
    calls: &[SubStreamCall],
    streams: &HashMap<i32, &RuntimeStreamConfig>,
) -> Option<Vec<String>> {
    let mut consumers = HashMap::<i32, Vec<i32>>::new();
    for (id, config) in streams {
        let stream = config.stream();
        for source in std::iter::once(stream.id_source).chain(stream.id_sources.iter().copied()) {
            // The error output of a stream has the negated ID of that stream.
            consumers.entry(source.abs()).or_default().push(*id);
        }
    }
    let mut search = Search {
        calls,
        streams,
        consumers,
        done: HashSet::new(),
    };
    calls
        .iter()
        .find_map(|call| search.visit(call.entry_id, &call.entry_name, &mut Vec::new()))
}

struct Search<'a> {
    calls: &'a [SubStreamCall],
    streams: &'a HashMap<i32, &'a RuntimeStreamConfig>,
    consumers: HashMap<i32, Vec<i32>>,
    done: HashSet<i32>,
}

impl<'a> Search<'a> {
    /// The body of an entry ends at another entry or an Input: the link that
    /// returns the result to the entry is not a call.
    fn called(&self, entry: i32) -> Vec<&'a SubStreamCall> {
        // The endpoint function of a Transaction runs as part of its call.
        let mut result = self
            .calls
            .iter()
            .filter(|call| call.caller_id == entry)
            .collect::<Vec<_>>();
        let mut visited = HashSet::new();
        let mut pending = self.consumers.get(&entry).cloned().unwrap_or_default();
        while let Some(id) = pending.pop() {
            if !visited.insert(id)
                || is_entry(self.streams[&id])
                || self.streams[&id].transformation_type() == TransformationType::Input
            {
                continue;
            }
            result.extend(self.calls.iter().filter(|call| call.caller_id == id));
            pending.extend(self.consumers.get(&id).into_iter().flatten());
        }
        result
    }

    fn visit(
        &mut self,
        id: i32,
        name: &str,
        active: &mut Vec<(i32, String)>,
    ) -> Option<Vec<String>> {
        if let Some(start) = active.iter().position(|(known, _)| *known == id) {
            let mut names = active[start..]
                .iter()
                .map(|(_, name)| name.clone())
                .collect::<Vec<_>>();
            names.push(name.to_owned());
            return Some(names);
        }
        if self.done.contains(&id) {
            return None;
        }
        active.push((id, name.to_owned()));
        for call in self.called(id) {
            if let Some(cycle) = self.visit(call.entry_id, &call.entry_name, active) {
                return Some(cycle);
            }
        }
        active.pop();
        self.done.insert(id);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{
        config::{
            CallSemantics, HttpDataConnectorConfig, HttpEndpointConfig, InputStreamConfig,
            RuntimeConfig, StreamConfig, TransactionStreamConfig,
        },
        environment::RuntimeEnvironment,
    };

    struct Entry(SubStreamConfig);
    impl SubStreamEntry for Entry {
        fn config(&self) -> &SubStreamConfig {
            &self.0
        }
    }

    fn stream(id: i32, name: &str, id_source: i32) -> StreamConfig {
        serde_yaml::from_str(&format!(
            "{{id: {id}, name: {name}, id_source: {id_source}}}"
        ))
        .unwrap()
    }

    fn entry(id: i32, name: &str, id_source: i32) -> SubStreamConfig {
        SubStreamConfig {
            stream: stream(id, name, id_source),
        }
    }

    const DECIDE: (i32, &str) = (2, "Decide");
    const SEARCH: (i32, &str) = (3, "Search");
    const SEARCH_STEP: (i32, &str) = (4, "Search Step");
    const PRICE: (i32, &str) = (5, "Price");
    const PRICE_STEP: (i32, &str) = (6, "Price Step");
    const RECOVER: (i32, &str) = (7, "Recover");

    fn graph() -> RuntimeEnvironment {
        let configs: Vec<RuntimeStreamConfig> = vec![
            InputStreamConfig {
                stream: stream(1, "Orders", 0),
                endpoint_id: 40,
            }
            .into(),
            stream(DECIDE.0, DECIDE.1, 1).into(),
            entry(SEARCH.0, SEARCH.1, 4).into(),
            stream(SEARCH_STEP.0, SEARCH_STEP.1, 3).into(),
            entry(PRICE.0, PRICE.1, 6).into(),
            stream(PRICE_STEP.0, PRICE_STEP.1, 5).into(),
            stream(RECOVER.0, RECOVER.1, -4).into(),
        ];
        let connector: HttpDataConnectorConfig = serde_yaml::from_str(
            "{id: 41, name: API, host: '', port: 80, address: '', use_dedicated_listener: false}",
        )
        .unwrap();
        let endpoint: HttpEndpointConfig = serde_yaml::from_str(
            "{id: 40, name: Create Order, id_data_connector: 41, http_method_type: POST, path: /orders}",
        )
        .unwrap();
        let environment = RuntimeEnvironment::default();
        environment
            .publish_runtime_config(Arc::new(
                RuntimeConfig::from_parts(
                    CallSemantics::default(),
                    [],
                    configs,
                    [],
                    [connector.into()],
                    [endpoint.into()],
                    [],
                )
                .expect("valid fixture"),
            ))
            .unwrap();
        for id in 1..=7 {
            environment.register_runtime_stream(id);
        }
        environment
    }

    fn call(environment: &RuntimeEnvironment, caller: (i32, &str), target: (i32, &str)) {
        environment
            .config_listener_environment("stream", caller.0, caller.1)
            .register_substream_call(&Entry(entry(target.0, target.1, 0)));
    }

    #[test]
    fn calls_are_attributed_to_streams() {
        let environment = graph();
        call(&environment, DECIDE, SEARCH);
        call(&environment, SEARCH_STEP, PRICE);
        environment
            .config_listener_environment("endpoint", 40, "Create Order")
            .with_calling_stream(1, "Orders")
            .register_substream_call(&Entry(entry(SEARCH.0, SEARCH.1, 0)));
        environment.finish_substream_calls().unwrap();
        let calls = environment
            .substream_calls()
            .into_iter()
            .map(|call| (call.caller_id, call.entry_id))
            .collect::<Vec<_>>();
        assert_eq!(calls, [(2, 3), (4, 5), (1, 3)]);
        let graph: serde_yaml::Value =
            serde_yaml::from_str(&crate::runtime::statusweb::graph_yaml(&environment).unwrap())
                .unwrap();
        let calls = |section: &str| {
            let mut result = Vec::new();
            for item in graph[section].as_sequence().unwrap() {
                let serde_yaml::Value::Tagged(tagged) = item else {
                    panic!("{item:?} has no type tag");
                };
                if let Some(ids) = tagged.value.get("idCalls") {
                    let ids: Vec<i32> = serde_yaml::from_value(ids.clone()).unwrap();
                    result.push((tagged.value["id"].as_i64().unwrap(), ids));
                }
            }
            result.sort();
            result
        };
        assert_eq!(calls("streams"), [(2, vec![3]), (4, vec![5])]);
        assert_eq!(calls("endpoints"), [(40, vec![3])]);
    }

    #[test]
    fn mistakes_stop_the_startup() {
        for (calls, message) in [
            (vec![(DECIDE, SEARCH), (DECIDE, SEARCH)], "twice"),
            (
                vec![(DECIDE, SEARCH_STEP)],
                "\"Search Step\", which is not a SubStream",
            ),
            (
                vec![(DECIDE, (90, "Other"))],
                "\"Other\", which is not a SubStream",
            ),
            (
                vec![((91, "Ghost"), SEARCH)],
                "\"Ghost\" that calls SubStream \"Search\" is not in the graph",
            ),
            (vec![(SEARCH_STEP, SEARCH)], "cycle: Search -> Search"),
            (
                vec![(SEARCH_STEP, PRICE), (PRICE_STEP, SEARCH)],
                "cycle: Price -> Search -> Price",
            ),
            (vec![(RECOVER, SEARCH)], "cycle: Search -> Search"),
        ] {
            let environment = graph();
            for (caller, target) in calls {
                call(&environment, caller, target);
            }
            let error = environment
                .finish_substream_calls()
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    /// A Transaction is an entry, and its endpoint function runs as part of the call.
    #[test]
    fn transactions_are_called_like_substreams() {
        for (caller, cycle) in [
            ((1, "Outer"), false),
            ((3, "Body"), true),
            ((2, "Save"), true),
        ] {
            let transaction = TransactionStreamConfig {
                stream: stream(2, "Save", 3),
                endpoint_id: 50,
            };
            let configs: Vec<RuntimeStreamConfig> = vec![
                stream(1, "Outer", 0).into(),
                transaction.into(),
                stream(3, "Body", 2).into(),
            ];
            let environment = RuntimeEnvironment::default();
            environment
                .publish_runtime_config(Arc::new(
                    RuntimeConfig::from_parts(
                        CallSemantics::default(),
                        [],
                        configs,
                        [],
                        [],
                        [],
                        [],
                    )
                    .unwrap(),
                ))
                .unwrap();
            for id in 1..=3 {
                environment.register_runtime_stream(id);
            }
            call(&environment, caller, (2, "Save"));
            match environment.finish_substream_calls() {
                Ok(()) => assert!(!cycle),
                Err(error) => {
                    assert!(
                        cycle && error.to_string().contains("Save -> Save"),
                        "{error}"
                    );
                }
            }
        }
    }

    #[test]
    fn service_environment_has_no_calling_stream() {
        let environment = graph();
        environment.register_substream_call(&Entry(entry(SEARCH.0, SEARCH.1, 0)));
        let error = environment
            .finish_substream_calls()
            .unwrap_err()
            .to_string();
        assert!(error.contains("function maker"), "{error}");
    }

    #[test]
    #[should_panic(expected = "after the graph was built")]
    fn registration_after_the_graph_is_built_panics() {
        let environment = graph();
        environment.finish_substream_calls().unwrap();
        call(&environment, DECIDE, SEARCH);
    }
}
