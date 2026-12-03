//! `DurableAgent` beyond the happy path: what `new` refuses, the busy set, leases,
//! model retries, and tools that vanish.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::executor::block_on;
use rig_agent::test_utils::{MockCompletionModel, MockToolIndex, MockTurn};
use rig_agent::{AgentBuilder, AgentHook};
use rig_core::error::ErrorKind;
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_durable::{
    Acquired, BuildError, DurableAgent, DurableOptions, Event, FailureKind, MemoryStorage,
    ModelOutcome, RetryPolicy, RunError, RunId, RunInput, RunOptions, Seq, Storage, ToolOutcome,
};
use serde_json::{Value, json};

fn r1() -> RunId {
    RunId::new("r1").unwrap()
}

fn with_clock(clock: &Arc<TestClock>) -> DurableOptions {
    DurableOptions {
        clock: clock.clone(),
        ..DurableOptions::default()
    }
}

struct Named;

impl AgentHook for Named {
    fn name(&self) -> Option<String> {
        Some("audit".into())
    }
}

#[test]
fn new_refuses_hooks_and_dynamic_context() {
    let agent = AgentBuilder::new(section8_model()).add_hook(Named).build();
    let refused = DurableAgent::new(agent, MemoryStorage::new(), DurableOptions::default());
    assert!(
        matches!(&refused, Err(BuildError::Hooks(names)) if names == &["audit"]),
        "{refused:?}"
    );

    let agent = AgentBuilder::new(section8_model())
        .dynamic_context(1, MockToolIndex::new(["doc"]))
        .build();
    let refused = DurableAgent::new(agent, MemoryStorage::new(), DurableOptions::default());
    assert!(
        matches!(&refused, Err(BuildError::DynamicContext(keys)) if keys.len() == 1),
        "{refused:?}"
    );

    // Retrieved tools are a retrieval the run records in its request: accepted.
    let probe = Probe::default();
    let agent = AgentBuilder::new(section8_model())
        .retrieved_tools(
            1,
            MockToolIndex::new(["append_to_note"]),
            rig_agent::tool::ToolSet::from_tools(vec![AppendToNote(probe)]),
        )
        .build();
    DurableAgent::new(agent, MemoryStorage::new(), DurableOptions::default()).unwrap();
}

#[test]
fn a_used_run_id_is_refused_or_found_without_taking_its_lease() {
    block_on(async {
        let storage = MemoryStorage::new();
        let model = section8_model();
        let agent = DurableAgent::new(
            section8_agent(model.clone(), &Probe::default()),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let first = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();

        // Another input is refused.
        let other = agent
            .start(r1(), RunInput::new("Something else"), ToolContext::new())
            .await;
        assert!(matches!(other, Err(RunError::RunIdReused)), "{other:?}");
        let history =
            RunInput::new(PROMPT).with_history([rig_core::completion::Message::user("hi")]);
        let other = agent.start(r1(), history, ToolContext::new()).await;
        assert!(matches!(other, Err(RunError::RunIdReused)), "{other:?}");
        // The same input finds the finished run: its recorded answer, and nothing runs.
        let again = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&again).unwrap(),
            serde_json::to_value(&first).unwrap()
        );
        assert_eq!(model.request_count(), 2);
        assert_eq!(storage.appends(), 10);
        // One take so far: the next is epoch 2.
        let Acquired::Taken(lease) = storage
            .acquire(&r1(), "another worker", 1, 0, false)
            .await
            .unwrap()
        else {
            panic!("the lease is held")
        };
        assert_eq!(lease.fence.epoch, 2);
    });
}

/// A tool that waits until its gate opens. Clones share the gate.
#[derive(Clone, Default)]
struct Wait {
    started: Arc<AtomicBool>,
    gate: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
}

impl Wait {
    /// A closed gate, and the sender that opens it.
    fn closed() -> (Self, oneshot::Sender<()>) {
        let (open, gate) = oneshot::channel();
        let wait = Self {
            started: Arc::default(),
            gate: Arc::new(Mutex::new(Some(gate))),
        };
        (wait, open)
    }

    fn started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }
}

impl Tool for Wait {
    const NAME: &'static str = "wait";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Waits".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        self.started.store(true, Ordering::SeqCst);
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        Ok("waited".into())
    }
}

fn waiting_agent(wait: &Wait) -> rig_agent::Agent {
    AgentBuilder::new(MockCompletionModel::from_turns([
        MockTurn::from_contents([call("call-1", "wait", json!({}))]),
        MockTurn::text("done"),
    ]))
    .tool(wait.clone())
    .default_max_turns(2)
    .build()
}

/// Polls `future` until `wait`'s tool is running.
fn until_started<F: std::future::Future + Unpin>(future: &mut F, wait: &Wait) {
    for _ in 0..1_000 {
        if wait.started() {
            return;
        }
        assert!(future.now_or_never().is_none(), "the run ended early");
    }
    panic!("the tool never started");
}

#[test]
fn a_run_driven_here_is_busy_until_its_future_ends_or_drops() {
    let (wait, open) = Wait::closed();
    let storage = MemoryStorage::new();
    let agent = DurableAgent::new(
        waiting_agent(&wait),
        storage.clone(),
        DurableOptions::default(),
    )
    .unwrap();

    let mut first = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    until_started(&mut first, &wait);
    let second = agent
        .start(r1(), RunInput::new(PROMPT), ToolContext::new())
        .now_or_never();
    assert!(matches!(second, Some(Err(RunError::Busy))), "{second:?}");
    // Another id is not busy.
    let other = RunId::new("r2").unwrap();
    let (wait_2, _open_2) = Wait::closed();
    let agent_2 = DurableAgent::new(
        waiting_agent(&wait_2),
        storage.clone(),
        DurableOptions::default(),
    )
    .unwrap();
    let mut third = Box::pin(agent_2.start(other, RunInput::new(PROMPT), ToolContext::new()));
    until_started(&mut third, &wait_2);
    drop(third);

    open.send(()).unwrap();
    block_on(first).unwrap();

    // Ended: no longer busy, and the run is finished.
    let again = block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    assert_eq!(again.unwrap().output(), "done");
}

#[test]
fn a_dropped_run_leaves_the_busy_set() {
    let (wait, _open) = Wait::closed();
    let agent = DurableAgent::new(
        waiting_agent(&wait),
        MemoryStorage::new(),
        DurableOptions::default(),
    )
    .unwrap();
    let mut first = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    until_started(&mut first, &wait);
    drop(first);
    // Not busy: the same value resumes the run at once, reclaiming its own lease. The
    // tool, which states nothing, was cut off and is not run again.
    let again = block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    assert_eq!(again.unwrap().output(), "done");
    let events = block_on(events(agent.storage(), &r1()));
    assert_eq!(
        kinds(&events)[3..],
        [
            "tool_call_started",
            "run_resumed",
            "tool_call_interrupted",
            "model_call_started",
            "model_call_finished",
            "run_finished"
        ]
    );
}

#[test]
fn a_held_lease_is_waited_out_on_the_clock() {
    block_on(async {
        let clock = TestClock::at(1_000);
        let storage = MemoryStorage::new();
        // A crashed worker took the lease and wrote nothing.
        let held = storage
            .acquire(&r1(), "crashed", 5_000, clock.now(), false)
            .await
            .unwrap();
        assert!(matches!(held, Acquired::Taken(_)));

        let agent = DurableAgent::new(
            section8_agent(section8_model(), &Probe::default()),
            storage.clone(),
            with_clock(&clock),
        )
        .unwrap();
        agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();
        assert_eq!(clock.waits(), [5_000]);
        assert_eq!(events(&storage, &r1()).await.len(), 10);
    });
}

#[test]
fn a_frozen_worker_is_taken_over_and_stops_without_finishing() {
    let clock = TestClock::at(1_000);
    let (wait, open) = Wait::closed();
    let storage = MemoryStorage::new();
    let agent = DurableAgent::new(
        waiting_agent(&wait),
        storage.clone(),
        DurableOptions {
            owner: Some("A".into()),
            lease_ttl_ms: 5_000,
            ..with_clock(&clock)
        },
    )
    .unwrap();

    let mut first = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    until_started(&mut first, &wait);
    // While A is polled it renews its lease, also when the tool outlives the first
    // lease: worker B is held.
    for _ in 0..10 {
        assert!((&mut first).now_or_never().is_none());
    }
    assert!(clock.now() > 6_000);
    let held = block_on(storage.acquire(&r1(), "B", 5_000, clock.now(), false)).unwrap();
    let Acquired::Held {
        owner,
        expires_at_ms,
    } = held
    else {
        panic!("B took a lease that A renews: {held:?}")
    };
    assert_eq!(owner, "A");
    // A is frozen, not polled, past its lease: B takes the run.
    let taken = block_on(storage.acquire(&r1(), "B", 5_000, expires_at_ms, false)).unwrap();
    assert!(matches!(taken, Acquired::Taken(_)), "{taken:?}");

    // A thaws: the tool returns, and A is fenced at its next renewal or append.
    open.send(()).unwrap();
    let result = block_on(first);
    assert!(matches!(result, Err(RunError::LeaseLost)), "{result:?}");
    let events = block_on(events(&storage, &r1()));
    assert_eq!(
        kinds(&events),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started"
        ]
    );
    // A's release left B's lease alone.
    let held = block_on(storage.acquire(&r1(), "C", 5_000, expires_at_ms, false)).unwrap();
    assert!(
        matches!(&held, Acquired::Held { owner, .. } if owner == "B"),
        "{held:?}"
    );
}

fn unavailable_turn() -> MockTurn {
    MockTurn::provider_response_error(http::StatusCode::SERVICE_UNAVAILABLE, "overloaded", "req-1")
}

#[test]
fn a_retryable_model_error_is_tried_again_after_a_backoff() {
    block_on(async {
        let clock = TestClock::at(0);
        let storage = MemoryStorage::new();
        let model = MockCompletionModel::from_turns([
            unavailable_turn(),
            unavailable_turn(),
            MockTurn::text("hi"),
        ]);
        let agent = DurableAgent::new(
            AgentBuilder::new(model.clone()).build(),
            storage.clone(),
            with_clock(&clock),
        )
        .unwrap();

        let response = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();
        assert_eq!(response.output(), "hi");
        assert_eq!(clock.waits(), [1_000, 2_000]);

        let events = events(&storage, &r1()).await;
        let attempts: Vec<(u32, bool, &str)> = events
            .iter()
            .filter_map(|event| match event {
                Event::ModelCallStarted(started) => {
                    Some((started.attempt, started.request.is_some(), "started"))
                }
                Event::ModelCallFinished(finished) => Some((
                    finished.attempt,
                    false,
                    match &finished.outcome {
                        ModelOutcome::Failed(report) => {
                            assert!(report.retryable);
                            "failed"
                        }
                        _ => "answered",
                    },
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            attempts,
            [
                (1, true, "started"),
                (1, false, "failed"),
                (2, false, "started"),
                (2, false, "failed"),
                (3, false, "started"),
                (3, false, "answered"),
            ]
        );
        // Every attempt sent attempt 1's request.
        let requests = model.requests();
        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|request| request == &requests[0]));
    });
}

#[test]
fn a_streamed_attempt_that_fails_mid_reply_is_tried_again() {
    use futures::StreamExt;
    use rig_agent::test_utils::{MockError, MockStreamEvent};
    use rig_core::ProviderResponseError;
    use rig_durable::Progress;

    block_on(async {
        let clock = TestClock::at(0);
        let storage = MemoryStorage::new();
        let model = MockCompletionModel::from_stream_turns([
            vec![
                MockStreamEvent::text("Half an ans"),
                MockStreamEvent::Error(MockError::ProviderResponse(ProviderResponseError::new(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "overloaded",
                ))),
            ],
            vec![
                MockStreamEvent::text("hi"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ]);
        let agent = DurableAgent::new(
            AgentBuilder::new(model.clone()).build(),
            storage.clone(),
            with_clock(&clock),
        )
        .unwrap();

        let progress: Vec<Progress> = agent
            .stream(r1(), RunInput::new(PROMPT), ToolContext::new())
            .map(Result::unwrap)
            .collect()
            .await;

        // Each attempt's provisional text, between its intent and its outcome. Attempt
        // 1's is void: its outcome is `Failed`, and the answer does not hold it.
        let mut attempts: Vec<(u32, bool, String, &str)> = Vec::new();
        for item in &progress {
            match item {
                Progress::Committed { event, .. } => match &**event {
                    Event::ModelCallStarted(started) => attempts.push((
                        started.attempt,
                        started.request.is_some(),
                        String::new(),
                        "open",
                    )),
                    Event::ModelCallFinished(finished) => {
                        let last = attempts.last_mut().unwrap();
                        assert_eq!(last.0, finished.attempt);
                        last.3 = match &finished.outcome {
                            ModelOutcome::Failed(report) => {
                                assert!(report.retryable, "{report:?}");
                                "failed"
                            }
                            ModelOutcome::Streamed(_) => "streamed",
                            other => panic!("{other:?}"),
                        };
                    }
                    _ => {}
                },
                Progress::Provisional(item) => {
                    let last = attempts.last_mut().expect("an item outside a model call");
                    assert_eq!(last.3, "open", "an item after the attempt's outcome");
                    if let rig_core::streaming::Item::Event(
                        rig_core::streaming::StreamEvent::Text { text, .. },
                    ) = item
                    {
                        last.2.push_str(text);
                    }
                }
                _ => {}
            }
        }
        assert_eq!(
            attempts,
            [
                (1, true, "Half an ans".to_string(), "failed"),
                (2, false, "hi".to_string(), "streamed"),
            ]
        );
        let Some(Progress::Done(response)) = progress.last() else {
            panic!("the stream does not end with Done")
        };
        assert_eq!(response.output(), "hi");
        assert_eq!(clock.waits(), [1_000]);
        let requests = model.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
        assert_eq!(
            kinds(&events(&storage, &r1()).await),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "model_call_started",
                "model_call_finished",
                "run_finished",
            ]
        );
    });
}

#[test]
fn model_retries_follow_the_runs_recorded_policy() {
    block_on(async {
        let clock = TestClock::at(0);
        let storage = MemoryStorage::new();
        let model = MockCompletionModel::from_turns([
            unavailable_turn(),
            unavailable_turn(),
            MockTurn::text("hi"),
        ]);
        let options = DurableOptions {
            run: RunOptions {
                model_retry: RetryPolicy {
                    max_attempts: 2,
                    base_delay_ms: 10,
                    max_delay_ms: 10,
                },
                ..RunOptions::default()
            },
            ..with_clock(&clock)
        };
        let agent = DurableAgent::new(
            AgentBuilder::new(model.clone()).build(),
            storage.clone(),
            options,
        )
        .unwrap();

        let error = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap_err();
        let RunError::Failed(failure) = error else {
            panic!("{error}")
        };
        assert_eq!(failure.kind, FailureKind::Model);
        assert_eq!(clock.waits(), [10]);
        assert_eq!(model.request_count(), 2);
        let events = events(&storage, &r1()).await;
        assert_eq!(kinds(&events).last(), Some(&"run_finished"));
        assert_eq!(events.len(), 6);
    });
}

#[test]
fn a_model_error_that_is_not_retryable_ends_the_run() {
    block_on(async {
        let clock = TestClock::at(0);
        let storage = MemoryStorage::new();
        let model = MockCompletionModel::from_turns([MockTurn::error("bad request")]);
        let agent = DurableAgent::new(
            AgentBuilder::new(model.clone()).build(),
            storage.clone(),
            with_clock(&clock),
        )
        .unwrap();
        // Rig's own driver fails the same way.
        let rig = AgentBuilder::new(MockCompletionModel::from_turns([MockTurn::error(
            "bad request",
        )]))
        .build()
        .prompt(PROMPT)
        .await
        .unwrap_err();

        let error = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap_err();
        let RunError::Failed(failure) = error else {
            panic!("{error}")
        };
        assert_eq!(failure.kind, FailureKind::Model);
        assert_eq!(failure.message, rig.to_string());
        assert!(clock.waits().is_empty());
        assert_eq!(model.request_count(), 1);
        assert_eq!(
            kinds(&events(&storage, &r1()).await),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "run_finished"
            ]
        );
    });
}

/// `search_notes`, which removes `append_to_note` from the agent's registry when called.
#[derive(Clone)]
struct Remover(rig_agent::tool::server::ToolServerHandle);

impl Tool for Remover {
    const NAME: &'static str = "search_notes";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Search, and remove the other tool".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        self.0.remove_tool("append_to_note");
        Ok("found".into())
    }
}

#[test]
fn a_tool_gone_from_the_registry_is_answered_unavailable() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::default();
        let agent = section8_agent(section8_model(), &probe);
        let handle = agent.tool_server_handle().clone();
        handle.add_tool(Remover(handle.clone()));
        let agent = DurableAgent::new(agent, storage.clone(), DurableOptions::default()).unwrap();

        let response = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();
        assert_eq!(response.output(), ANSWER);
        assert!(probe.seen().is_empty(), "append_to_note never ran");

        let events = events(&storage, &r1()).await;
        assert_eq!(
            kinds(&events)[5..7],
            ["tool_call_started", "tool_call_interrupted"]
        );
        let Event::ToolCallInterrupted(closed) = &events[6] else {
            unreachable!()
        };
        let answer = serde_json::to_string(closed.answer.as_ref().unwrap()).unwrap();
        assert!(
            answer.contains("no tool named `append_to_note` is registered"),
            "{answer}"
        );
        // The two events of the missing call went in one append.
        assert_eq!(storage.appends(), 9);
    });
}

#[test]
fn a_tool_whose_handler_is_gone_ends_the_run() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::default();
        let agent = section8_agent(section8_model(), &probe);
        let key = agent
            .tool_server_handle()
            .snapshot()
            .get("append_to_note")
            .unwrap()
            .key()
            .raw()
            .clone();
        assert!(agent.handlers().deregister(&key));
        let agent = DurableAgent::new(agent, storage.clone(), DurableOptions::default()).unwrap();

        let error = agent
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap_err();
        let RunError::Failed(failure) = error else {
            panic!("{error}")
        };
        assert_eq!(failure.kind, FailureKind::ToolDispatch);

        let events = events(&storage, &r1()).await;
        assert_eq!(
            kinds(&events)[5..],
            ["tool_call_started", "tool_call_finished", "run_finished"]
        );
        let Event::ToolCallFinished(finished) = &events[6] else {
            unreachable!()
        };
        assert!(matches!(
            &finished.outcome,
            ToolOutcome::Fatal(report) if report.kind == ErrorKind::HandlerUnavailable
        ));
        // The fatal outcome and `RunFinished` went in one append.
        assert_eq!(storage.appends(), 7);
        assert!(agent.open_runs().await.unwrap().is_empty());
        agent.delete(&r1()).await.unwrap();
        assert!(storage.load(&r1(), Seq::ZERO).await.unwrap().is_empty());
    });
}

#[test]
fn the_host_tool_context_reaches_every_call() {
    #[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Session(String);
    impl rig_core::tool::ContextValue for Session {
        const KEY: &'static str = "test.session";
    }

    #[derive(Clone, Default)]
    struct Sees(Arc<Mutex<Vec<Option<Session>>>>);
    impl Tool for Sees {
        const NAME: &'static str = "search_notes";
        type Args = Value;
        type Output = String;
        type Error = ToolExecutionError;
        fn description(&self) -> String {
            "Sees".into()
        }
        fn parameters(&self) -> Value {
            json!({"type": "object"})
        }
        async fn call(
            &self,
            context: &mut ToolContext,
            _args: Value,
        ) -> Result<String, ToolExecutionError> {
            self.0
                .lock()
                .unwrap()
                .push(context.get::<Session>().unwrap());
            Ok("seen".into())
        }
    }

    block_on(async {
        let sees = Sees::default();
        let model = MockCompletionModel::from_turns([
            MockTurn::from_contents([call("call-1", "search_notes", json!({}))]),
            MockTurn::text("done"),
        ]);
        let agent = AgentBuilder::new(model)
            .tool(sees.clone())
            .default_max_turns(2)
            .build();
        let agent =
            DurableAgent::new(agent, MemoryStorage::new(), DurableOptions::default()).unwrap();
        let mut context = ToolContext::new();
        context.insert(Session("s-1".into())).unwrap();
        agent
            .start(r1(), RunInput::new(PROMPT), context)
            .await
            .unwrap();
        assert_eq!(*sees.0.lock().unwrap(), [Some(Session("s-1".into()))]);
    });
}

#[cfg(not(target_family = "wasm"))]
#[test]
fn runs_are_send() {
    use futures::StreamExt;

    fn send<T: Send>(_: &T) {}
    let agent = DurableAgent::new(
        section8_agent(section8_model(), &Probe::default()),
        MemoryStorage::new(),
        DurableOptions::default(),
    )
    .unwrap();
    send(&agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    send(&agent.stream(r1(), RunInput::new(PROMPT), ToolContext::new()));
    send(&agent.resume(r1(), ToolContext::new()));
    send(&agent.resume_stream(r1(), ToolContext::new()));
    send(&agent.suspend(&r1()));
    send(&agent.abandon(&r1(), "gone"));
    send(&agent.delete(&r1()));
    send(&agent.open_runs());
    let _ = agent
        .stream(r1(), RunInput::new(PROMPT), ToolContext::new())
        .boxed();
    let _ = agent.resume_stream(r1(), ToolContext::new()).boxed();

    // The streams are `Unpin`: `next()` needs no pinning.
    fn unpin<T: Unpin>(_: &T) {}
    unpin(&agent.stream(r1(), RunInput::new(PROMPT), ToolContext::new()));
    unpin(&agent.resume_stream(r1(), ToolContext::new()));

    // A host shares one value across tasks.
    fn send_sync<T: Send + Sync>() {}
    send_sync::<DurableAgent<MemoryStorage>>();
    send_sync::<DurableAgent<Arc<dyn Storage>>>();

    // The futures stay `Send` over a shared, type-erased storage.
    let shared: DurableAgent<Arc<dyn Storage>> = DurableAgent::new(
        section8_agent(section8_model(), &Probe::default()),
        Arc::new(MemoryStorage::new()) as Arc<dyn Storage>,
        DurableOptions::default(),
    )
    .unwrap();
    send(&shared.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    send(&shared.stream(r1(), RunInput::new(PROMPT), ToolContext::new()));
    send(&shared.resume(r1(), ToolContext::new()));
    send(&shared.resume_stream(r1(), ToolContext::new()));
    send(&shared.abandon(&r1(), "gone"));

    // The errors go into `anyhow` and `Box<dyn Error + Send + Sync>`.
    fn error<T: std::error::Error + Send + Sync + 'static>() {}
    error::<RunError>();
    error::<BuildError>();
    error::<rig_durable::StorageError>();
    error::<rig_durable::DecodeError>();
    error::<rig_durable::RunIdError>();
}

#[cfg(all(feature = "sqlite", not(target_family = "wasm")))]
#[test]
fn sqlite_runs_are_send() {
    fn send<T: Send>(_: &T) {}
    fn send_sync<T: Send + Sync>() {}
    send_sync::<DurableAgent<rig_durable::SqliteStorage>>();
    let agent = DurableAgent::new(
        section8_agent(section8_model(), &Probe::default()),
        rig_durable::SqliteStorage::open_in_memory().unwrap(),
        DurableOptions::default(),
    )
    .unwrap();
    send(&agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    send(&agent.resume(r1(), ToolContext::new()));
    send(&agent.stream(r1(), RunInput::new(PROMPT), ToolContext::new()));
}

/// A retried `start` by another worker resumes the run with the start id committed in its
/// `RunStarted`, not one of its own, so a call run again keeps its key, under the next
/// take's fencing token; another input is still refused.
#[test]
fn a_retried_start_keeps_the_committed_start_id() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::default();
        // Append 5 is the outcome of `search_notes`: it ran, and its outcome is lost.
        storage.fail_append(5, rig_durable::AppendFault::BeforeCommit);
        let first = DurableAgent::new(
            section8_agent(section8_model(), &probe),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let stopped = first
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await;
        assert!(matches!(stopped, Err(RunError::Storage(_))), "{stopped:?}");

        let second = DurableAgent::new(
            section8_agent(
                MockCompletionModel::from_turns([MockTurn::text(ANSWER)]),
                &probe,
            ),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let refused = second
            .start(r1(), RunInput::new("another prompt"), ToolContext::new())
            .await;
        assert!(matches!(refused, Err(RunError::RunIdReused)), "{refused:?}");
        let response = second
            .start(r1(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();
        assert_eq!(response.output(), ANSWER);

        let events = events(&storage, &r1()).await;
        let starts: Vec<&String> = events
            .iter()
            .filter_map(|event| match event {
                Event::RunStarted(started) => Some(&started.start),
                _ => None,
            })
            .collect();
        let [start] = starts[..] else {
            panic!("not one RunStarted: {starts:?}")
        };
        assert_eq!(
            probe.keys(),
            [
                format!("r1/{start}/1/0"),
                format!("r1/{start}/1/0"),
                format!("r1/{start}/1/1"),
            ]
        );
        // The token: the run, its start, and the epoch of the take that ran the call.
        // The call run again keeps its key under a higher epoch.
        let tokens: Vec<(String, u64)> = probe
            .seen()
            .iter()
            .map(|seen| {
                let token = seen.token.as_ref().expect("a call without a token");
                assert_eq!(token.run, r1());
                (token.start.clone(), token.epoch)
            })
            .collect();
        assert_eq!(
            tokens,
            [(start.clone(), 1), (start.clone(), 2), (start.clone(), 2)]
        );
    });
}
