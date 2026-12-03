//! Resume, suspend and abandon beyond the kill tests (design note, sections 6, 11 and
//! 14): runs that are not there or are finished, logs that do not match what the run
//! does or that another build wrote, refusals that write nothing, a suspend during each
//! kind of wait, and abandon.

mod common;

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use common::*;
use futures::StreamExt;
use futures::executor::block_on;
use futures::future::poll_fn;
use futures::task::noop_waker;
use rig_agent::test_utils::{MockCompletionModel, MockFrame, MockScript, MockTurn};
use rig_agent::{Agent, AgentBuilder};
use rig_core::completion::CompletionRequest;
use rig_core::driver::{Exchange, Model, Opening, Transport};
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_core::wasm_compat::WasmBoxedFuture;
use rig_durable::{
    Acquired, AppendFault, Clock, DurableAgent, DurableOptions, Event, FailureKind, LOG_FORMAT,
    MemoryStorage, NewEvent, Progress, RunError, RunId, RunInput, Seq, Storage, ToolOutcome,
};
use serde_json::{Value, json};

fn r1() -> RunId {
    RunId::new("r1").unwrap()
}

fn options(clock: Arc<dyn Clock>) -> DurableOptions {
    DurableOptions {
        clock,
        ..DurableOptions::default()
    }
}

fn durable(agent: Agent, storage: &MemoryStorage) -> DurableAgent<MemoryStorage> {
    DurableAgent::new(agent, storage.clone(), options(TestClock::at(0))).unwrap()
}

/// Section 8's agent, its model answering only the last turn: for runs whose first
/// turn is in the log.
fn last_turn_agent(probe: &Probe) -> Agent {
    section8_agent(
        MockCompletionModel::from_turns([MockTurn::text(ANSWER)]),
        probe,
    )
}

/// The events of an unbroken run of section 8.
fn unbroken() -> Vec<Event> {
    let storage = MemoryStorage::new();
    let agent = durable(
        section8_agent(section8_model(), &Probe::default()),
        &storage,
    );
    block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new())).unwrap();
    block_on(events(&storage, &r1()))
}

/// Appends `events` to run `r1` as another worker would, under its own lease.
fn forge(storage: &MemoryStorage, events: impl IntoIterator<Item = NewEvent>) {
    block_on(async {
        let Acquired::Taken(lease) = storage
            .acquire(&r1(), "forger", 1_000, 0, false)
            .await
            .unwrap()
        else {
            panic!("the run is leased")
        };
        let after = storage
            .load(&r1(), Seq::ZERO)
            .await
            .unwrap()
            .last()
            .map_or(Seq::ZERO, |event| event.seq);
        let events: Vec<NewEvent> = events.into_iter().collect();
        storage
            .append(&r1(), &lease.fence, after, &events)
            .await
            .unwrap();
        storage.release(&lease).await.unwrap();
    });
}

fn encoded(events: &[Event]) -> Vec<NewEvent> {
    events
        .iter()
        .map(|event| event.encode(0).unwrap())
        .collect()
}

fn kinds_of(storage: &MemoryStorage) -> Vec<&'static str> {
    kinds(&block_on(events(storage, &r1())))
}

/// Polls `future` once.
fn poll<F: Future + ?Sized>(future: &mut Pin<Box<F>>) -> Poll<F::Output> {
    let waker = noop_waker();
    future.as_mut().poll(&mut Context::from_waker(&waker))
}

/// Polls `future` up to `n` times, until it is ready.
fn spin<F: Future + ?Sized>(future: &mut Pin<Box<F>>, n: usize) -> Poll<F::Output> {
    for _ in 0..n {
        if let Poll::Ready(output) = poll(future) {
            return Poll::Ready(output);
        }
    }
    Poll::Pending
}

#[test]
fn a_run_that_is_not_there() {
    let storage = MemoryStorage::new();
    let agent = durable(
        section8_agent(section8_model(), &Probe::default()),
        &storage,
    );
    let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
    assert!(matches!(resumed, Err(RunError::NotFound)), "{resumed:?}");
    let streamed: Vec<_> = block_on(agent.resume_stream(r1(), ToolContext::new()).collect());
    assert!(
        matches!(streamed.as_slice(), [Err(RunError::NotFound)]),
        "{streamed:?}"
    );
    let abandoned = block_on(agent.abandon(&r1(), "gone"));
    assert!(
        matches!(abandoned, Err(RunError::NotFound)),
        "{abandoned:?}"
    );
    // Not driven here: nothing to stop.
    block_on(agent.suspend(&r1())).unwrap();
    assert_eq!(storage.appends(), 0);
}

#[test]
fn a_finished_run_resumes_to_its_outcome() {
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&unbroken()));
    let agent = durable(
        section8_agent(section8_model(), &Probe::default()),
        &storage,
    );
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), ANSWER);
    let progress: Vec<_> = block_on(agent.resume_stream(r1(), ToolContext::new()).collect());
    assert!(
        matches!(
            progress.as_slice(),
            [Ok(Progress::Replayed { through }), Ok(Progress::Done(done))]
                if through.get() == 10 && done.output() == ANSWER
        ),
        "{progress:?}"
    );
    assert_eq!(storage.appends(), 1, "only the forged append");
}

#[test]
fn a_log_that_does_not_match_the_run_is_a_divergence() {
    let log = unbroken();
    let open = &log[..log.len() - 1];
    let tool_args = |args: Value| {
        let mut events = open[..4].to_vec();
        let Event::ToolCallStarted(started) = &mut events[3] else {
            unreachable!()
        };
        started.args = args.to_string();
        events
    };
    let tool_name = {
        let mut events = open[..4].to_vec();
        let Event::ToolCallStarted(started) = &mut events[3] else {
            unreachable!()
        };
        started.name = "append_to_note".into();
        events
    };
    // The run's prompt differs from the one its first request was built from.
    let prompt = {
        let mut events = open[..3].to_vec();
        let Event::RunStarted(started) = &mut events[0] else {
            unreachable!()
        };
        started.prompt = "Find my notes on Porto".into();
        events
    };
    // The tool calls are missing: the log has a model call where the run calls tools.
    let model_for_tool = [&open[..3], &open[7..9]].concat();
    // A tool call after the run's last step.
    let leftover = {
        let mut extra = open[5].clone();
        let Event::ToolCallStarted(started) = &mut extra else {
            unreachable!()
        };
        (started.turn, started.index) = (2, 0);
        [open, &[extra]].concat()
    };
    // An outcome of a call that was never started.
    let unstarted = [&open[..3], &open[4..5]].concat();
    for (name, events, seq, expected) in [
        (
            "other arguments",
            tool_args(json!({"query": "Porto"})),
            4,
            "search_notes",
        ),
        (
            "arguments of another type",
            tool_args(json!({"query": 7})),
            4,
            "search_notes",
        ),
        ("another tool", tool_name, 4, "search_notes"),
        ("another prompt", prompt, 2, "request"),
        ("a model call for a tool call", model_for_tool, 4, "tool"),
        ("a leftover step", leftover, 10, "no more recorded steps"),
        ("a broken log", unstarted, 4, "log grammar"),
    ] {
        let storage = MemoryStorage::new();
        forge(&storage, encoded(&events));
        let probe = Probe::default();
        let agent = durable(last_turn_agent(&probe), &storage);
        let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
        let Err(RunError::Divergence {
            seq: at,
            expected: what,
            ..
        }) = &resumed
        else {
            panic!("{name}: {resumed:?}")
        };
        assert_eq!(at.get(), seq, "{name}: {resumed:?}");
        assert!(what.contains(expected), "{name}: {resumed:?}");
        // Only `RunResumed` is written, and nothing runs.
        let mut expected = kinds(&events);
        expected.push("run_resumed");
        assert_eq!(kinds_of(&storage), expected, "{name}");
        assert!(probe.seen().is_empty(), "{name}");
        assert_eq!(block_on(agent.open_runs()).unwrap(), [r1()], "{name}");
    }
}

#[test]
fn arguments_are_compared_as_json() {
    let mut events = unbroken()[..5].to_vec();
    let Event::ToolCallStarted(started) = &mut events[3] else {
        unreachable!()
    };
    started.args = "{ \"query\" :\n \"Lisbon\" }".into();
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&events));
    let probe = Probe::default();
    let agent = durable(last_turn_agent(&probe), &storage);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), ANSWER);
    let tools: Vec<_> = probe.seen().iter().map(|seen| seen.tool).collect();
    assert_eq!(tools, ["append_to_note"]);
}

#[test]
fn a_run_that_keeps_diverging_ends_at_its_restart_limit() {
    let mut events = unbroken()[..4].to_vec();
    let Event::RunStarted(started) = &mut events[0] else {
        unreachable!()
    };
    started.options.restart_limit = 2;
    let Event::ToolCallStarted(started) = &mut events[3] else {
        unreachable!()
    };
    started.args = json!({"query": "Porto"}).to_string();
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&events));
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    let first = block_on(agent.resume(&r1(), ToolContext::new()));
    assert!(
        matches!(first, Err(RunError::Divergence { .. })),
        "{first:?}"
    );
    let second = block_on(agent.resume(&r1(), ToolContext::new()));
    let Err(RunError::Failed(failure)) = &second else {
        panic!("{second:?}")
    };
    assert_eq!(failure.kind, FailureKind::RestartLimit);
    // Ended without a replay: the open call is closed as interrupted.
    let stored = block_on(common::events(&storage, &r1()));
    assert_eq!(
        kinds(&stored)[4..],
        [
            "run_resumed",
            "run_resumed",
            "tool_call_interrupted",
            "run_finished"
        ]
    );
    let Some(Event::RunFinished(finished)) = stored.last() else {
        unreachable!()
    };
    assert_eq!(finished.summary.input_tokens, None, "not counted");
    assert!(block_on(agent.open_runs()).unwrap().is_empty());
}

#[test]
fn a_log_another_version_wrote() {
    let mut events = unbroken()[..7].to_vec();
    let Event::RunStarted(started) = &mut events[0] else {
        unreachable!()
    };
    started.versions.rig_agent = "0.46.0".into();
    // It replays: the run goes on.
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&events));
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), ANSWER);

    // It does not: the divergence is reported as the other version's.
    let Event::ToolCallStarted(started) = &mut events[3] else {
        unreachable!()
    };
    started.args = json!({"query": "Porto"}).to_string();
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&events));
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
    let Err(RunError::Incompatible { written_by, cause }) = &resumed else {
        panic!("{resumed:?}")
    };
    assert_eq!(written_by.rig_agent, "0.46.0");
    assert!(matches!(**cause, RunError::Divergence { .. }), "{cause:?}");
}

#[test]
fn a_log_too_new_or_a_changed_model_is_refused_writing_nothing() {
    // An event in a newer log format.
    let storage = MemoryStorage::new();
    let mut too_new = encoded(&unbroken()[..3]);
    too_new[2].format = LOG_FORMAT + 1;
    forge(&storage, too_new);
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    for _ in 0..3 {
        let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
        assert!(
            matches!(resumed, Err(RunError::LogTooNew { seq, format }) if seq.get() == 3 && format == LOG_FORMAT + 1),
            "{resumed:?}"
        );
    }
    let abandoned = block_on(agent.abandon(&r1(), "gone"));
    assert!(
        matches!(abandoned, Err(RunError::LogTooNew { .. })),
        "{abandoned:?}"
    );
    assert_eq!(storage.appends(), 1, "only the forged append");

    // The agent's model is not the run's.
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&unbroken()[..3]));
    let agent = durable(
        AgentBuilder::named_model(
            "other",
            MockCompletionModel::from_turns([MockTurn::text(ANSWER)]),
        )
        .tool(SearchNotes(Probe::default()))
        .build(),
        &storage,
    );
    for _ in 0..3 {
        let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
        let Err(RunError::ModelChanged { recorded, current }) = &resumed else {
            panic!("{resumed:?}")
        };
        assert_ne!(recorded, current);
    }
    assert_eq!(storage.appends(), 1, "only the forged append");
    // The refusals counted no restart: the run goes on with its own model.
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
    assert!(resumed.is_ok(), "{resumed:?}");
}

/// A clock whose sleeps end only once the test opens it.
#[derive(Clone, Default)]
struct GateClock {
    now: Arc<AtomicU64>,
    open: Arc<AtomicBool>,
}

impl Clock for GateClock {
    fn now_ms(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
        let (now, open) = (self.now.clone(), self.open.clone());
        Box::pin(poll_fn(move |_| {
            if open.load(Ordering::SeqCst) {
                now.fetch_add(ms, Ordering::SeqCst);
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
    }
}

/// A model that never answers.
#[derive(Clone)]
struct Silent;

impl Transport<MockScript> for Silent {
    fn send(&self, _request: CompletionRequest, _exchange: Exchange) -> Opening<MockFrame> {
        Opening::new(futures::future::pending())
    }
}

/// `send_email(to)`, not safe to run again, that runs until the test opens its gate.
#[derive(Clone, Default)]
struct SendEmail {
    open: Arc<AtomicBool>,
    runs: Arc<AtomicUsize>,
}

impl Tool for SendEmail {
    const NAME: &'static str = "send_email";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Send an email".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        let open = self.open.clone();
        poll_fn(move |_| {
            if open.load(Ordering::SeqCst) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        Ok("sent".into())
    }
}

fn email_model() -> MockCompletionModel {
    MockCompletionModel::from_turns([
        MockTurn::from_contents([call("call-1", "send_email", json!({"to": "ana"}))]),
        MockTurn::text("Sent."),
    ])
}

fn email_agent(model: MockCompletionModel, tool: &SendEmail) -> Agent {
    AgentBuilder::new(model)
        .tool(tool.clone())
        .default_max_turns(3)
        .build()
}

/// Starts run `r1` under `agent`, polls it `polls` times, suspends it and polls both
/// until they end: the take's result.
fn suspend_after<S: Storage>(
    agent: &DurableAgent<S>,
    polls: usize,
    meanwhile: impl FnOnce(),
) -> Result<rig_agent::run::PromptResponse, RunError> {
    let id = r1();
    let mut take = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    assert!(spin(&mut take, polls).is_pending(), "the take ended");
    let mut suspend = Box::pin(agent.suspend(&id));
    assert!(poll(&mut suspend).is_pending());
    meanwhile();
    let Poll::Ready(result) = spin(&mut take, 100) else {
        panic!("the suspended take did not end")
    };
    drop(take);
    assert!(matches!(poll(&mut suspend), Poll::Ready(Ok(()))));
    result
}

#[test]
fn a_suspend_ends_a_backoff_at_once() {
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    let model = MockCompletionModel::from_turns([
        MockTurn::provider_response_error(
            http::StatusCode::SERVICE_UNAVAILABLE,
            "overloaded",
            "req-1",
        ),
        MockTurn::text("hi"),
    ]);
    let agent = DurableAgent::new(
        AgentBuilder::new(model).build(),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    let result = suspend_after(&agent, 20, || {});
    assert!(matches!(result, Err(RunError::Suspended)), "{result:?}");
    assert_eq!(
        kinds_of(&storage),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "run_suspended"
        ]
    );
    clock.open.store(true, Ordering::SeqCst);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), "hi");
}

#[test]
fn a_suspend_ends_a_wait_for_the_lease() {
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    storage.fail_append(2, AppendFault::BeforeCommit);
    let agent = DurableAgent::new(
        section8_agent(section8_model(), &Probe::default()),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    // A run with its `RunStarted`, leased by another worker.
    let failed = block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    assert!(matches!(failed, Err(RunError::Storage(_))), "{failed:?}");
    let held = block_on(storage.acquire(&r1(), "other", 10_000, 0, false)).unwrap();
    assert!(matches!(held, Acquired::Taken(_)));
    let appends = storage.appends();
    let id = r1();
    let mut take = Box::pin(agent.resume(&id, ToolContext::new()));
    assert!(spin(&mut take, 20).is_pending(), "the take did not wait");
    let mut suspend = Box::pin(agent.suspend(&id));
    assert!(poll(&mut suspend).is_pending());
    assert!(matches!(
        spin(&mut take, 5),
        Poll::Ready(Err(RunError::Suspended))
    ));
    drop(take);
    assert!(matches!(poll(&mut suspend), Poll::Ready(Ok(()))));
    assert_eq!(storage.appends(), appends, "nothing written");
    let still = block_on(storage.acquire(&r1(), "third", 10_000, 0, false)).unwrap();
    assert!(
        matches!(&still, Acquired::Held { owner, .. } if owner == "other"),
        "{still:?}"
    );
}

#[test]
fn a_suspend_interrupts_a_model_call() {
    let storage = MemoryStorage::new();
    let agent = DurableAgent::new(
        AgentBuilder::new(Model::new(MockScript::default(), Silent)).build(),
        storage.clone(),
        options(TestClock::at(0)),
    )
    .unwrap();
    let result = suspend_after(&agent, 20, || {});
    assert!(matches!(result, Err(RunError::Suspended)), "{result:?}");
    assert_eq!(
        kinds_of(&storage),
        [
            "run_started",
            "model_call_started",
            "model_call_interrupted",
            "run_suspended"
        ]
    );
    // Sent again on resume, and not counted as a restart.
    let model = MockCompletionModel::from_turns([MockTurn::text("hi")]);
    let agent = durable(AgentBuilder::new(model.clone()).build(), &storage);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), "hi");
    assert_eq!(model.request_count(), 1);
    let stored = block_on(events(&storage, &r1()));
    assert_eq!(
        kinds(&stored)[4..],
        [
            "run_resumed",
            "model_call_started",
            "model_call_finished",
            "run_finished"
        ]
    );
    let Event::ModelCallStarted(started) = &stored[5] else {
        unreachable!()
    };
    assert_eq!((started.attempt, started.request.is_none()), (2, true));
}

#[test]
fn a_tool_that_finishes_within_the_grace_is_recorded() {
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    let tool = SendEmail::default();
    let agent = DurableAgent::new(
        email_agent(email_model(), &tool),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    let result = suspend_after(&agent, 30, || tool.open.store(true, Ordering::SeqCst));
    assert!(matches!(result, Err(RunError::Suspended)), "{result:?}");
    let stored = block_on(events(&storage, &r1()));
    assert_eq!(
        kinds(&stored),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started",
            "tool_call_finished",
            "run_suspended"
        ]
    );
    assert_eq!(tool.runs.load(Ordering::SeqCst), 1);
    let agent = durable(
        email_agent(
            MockCompletionModel::from_turns([MockTurn::text("Sent.")]),
            &tool,
        ),
        &storage,
    );
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), "Sent.");
    assert_eq!(tool.runs.load(Ordering::SeqCst), 1);
}

#[test]
fn a_tool_past_the_grace_is_cut_off_as_by_a_crash() {
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    let tool = SendEmail::default();
    let agent = DurableAgent::new(
        email_agent(email_model(), &tool),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    // The grace ends, the tool has not: it is dropped, and nothing more is written.
    let result = suspend_after(&agent, 30, || clock.open.store(true, Ordering::SeqCst));
    assert!(matches!(result, Err(RunError::Suspended)), "{result:?}");
    assert_eq!(
        kinds_of(&storage),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started"
        ]
    );
    // The model is told; the call is not run again, and the resume counts as a restart.
    let model = MockCompletionModel::from_turns([MockTurn::text("I could not confirm it.")]);
    let agent = durable(email_agent(model.clone(), &tool), &storage);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), "I could not confirm it.");
    assert_eq!(tool.runs.load(Ordering::SeqCst), 1);
    let stored = block_on(events(&storage, &r1()));
    let Event::ToolCallInterrupted(interrupted) = &stored[5] else {
        panic!("{:?}", kinds(&stored))
    };
    assert!(interrupted.answer.is_some());
    let told = serde_json::to_string(&model.requests()[0]).unwrap();
    assert!(told.contains("may or may not have taken effect"), "{told}");
}

#[test]
fn abandon_ends_a_run_that_cannot_go_on() {
    // An open model call, and an open call to a tool not safe to run again: each is
    // closed, in the transaction of `RunFinished { Abandoned }`, and no `RunResumed`.
    for (fault, close) in [(3, "model_call_interrupted"), (7, "tool_call_interrupted")] {
        let storage = MemoryStorage::new();
        storage.fail_append(fault, AppendFault::BeforeCommit);
        let agent = durable(
            section8_agent(section8_model(), &Probe::default()),
            &storage,
        );
        let failed = block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
        assert!(matches!(failed, Err(RunError::Storage(_))), "{failed:?}");
        block_on(agent.abandon(&r1(), "the user gave up")).unwrap();
        let stored = block_on(events(&storage, &r1()));
        let ends: Vec<_> = kinds(&stored).into_iter().rev().take(2).collect();
        assert_eq!(ends, ["run_finished", close]);
        assert!(!kinds(&stored).contains(&"run_resumed"));
        let Some(Event::RunFinished(finished)) = stored.last() else {
            unreachable!()
        };
        let failure = finished.outcome.as_ref().unwrap_err();
        assert_eq!(failure.kind, FailureKind::Abandoned);
        assert_eq!(failure.message, "the user gave up");
        // Abandoning again, or a finished run, does nothing.
        let appends = storage.appends();
        block_on(agent.abandon(&r1(), "again")).unwrap();
        assert_eq!(storage.appends(), appends);
        let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
        assert!(
            matches!(&resumed, Err(RunError::Failed(failure)) if failure.kind == FailureKind::Abandoned),
            "{resumed:?}"
        );
    }
}

#[test]
fn abandon_ends_a_log_that_does_not_replay() {
    let mut events = unbroken()[..5].to_vec();
    let Event::ToolCallStarted(started) = &mut events[3] else {
        unreachable!()
    };
    started.args = json!({"query": "Porto"}).to_string();
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&events));
    let agent = durable(last_turn_agent(&Probe::default()), &storage);
    let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
    assert!(
        matches!(resumed, Err(RunError::Divergence { .. })),
        "{resumed:?}"
    );
    block_on(agent.abandon(&r1(), "it diverged")).unwrap();
    assert_eq!(
        kinds_of(&storage)[5..],
        ["run_resumed", "run_finished"],
        "nothing open to close"
    );
    let Some(Event::ToolCallFinished(finished)) =
        block_on(common::events(&storage, &r1())).get(4).cloned()
    else {
        unreachable!()
    };
    assert!(matches!(finished.outcome, ToolOutcome::Returned(_)));
}

#[test]
fn abandon_waits_for_the_lease_and_refuses_a_run_driven_here() {
    let clock = TestClock::at(0);
    let storage = MemoryStorage::new();
    storage.fail_append(2, AppendFault::BeforeCommit);
    let agent = DurableAgent::new(
        section8_agent(section8_model(), &Probe::default()),
        storage.clone(),
        options(clock.clone()),
    )
    .unwrap();
    let _ = block_on(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    // Held by another worker: abandon waits for the lease to expire.
    let held = block_on(storage.acquire(&r1(), "other", 10_000, 0, false)).unwrap();
    assert!(matches!(held, Acquired::Taken(_)));
    block_on(agent.abandon(&r1(), "gone")).unwrap();
    assert!(clock.slept().iter().sum::<u64>() >= 10_000);
    assert_eq!(kinds_of(&storage), ["run_started", "run_finished"]);

    // Driven by this value: busy.
    let storage = MemoryStorage::new();
    let gate = GateClock::default();
    let agent = DurableAgent::new(
        AgentBuilder::new(Model::new(MockScript::default(), Silent)).build(),
        storage.clone(),
        options(Arc::new(gate)),
    )
    .unwrap();
    let mut take = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    assert!(spin(&mut take, 20).is_pending());
    let abandoned = block_on(agent.abandon(&r1(), "gone"));
    assert!(matches!(abandoned, Err(RunError::Busy)), "{abandoned:?}");
    drop(take);
    // The dropped take left the busy set; abandon closes its open model call.
    block_on(agent.abandon(&r1(), "gone")).unwrap();
    assert_eq!(
        kinds_of(&storage),
        [
            "run_started",
            "model_call_started",
            "model_call_interrupted",
            "run_finished"
        ]
    );
}

#[test]
fn a_suspend_while_a_tool_runs_stops_before_the_next_call() {
    // Section 8's turn calls two tools. Suspended while the first runs, the take
    // records its result within the grace and does not start the second.
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    let probe = Probe::yielding();
    let agent = DurableAgent::new(
        section8_agent(section8_model(), &probe),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    let tools = || -> Vec<&str> { probe.seen().iter().map(|seen| seen.tool).collect() };
    let id = r1();
    let mut take = Box::pin(agent.start(r1(), RunInput::new(PROMPT), ToolContext::new()));
    for _ in 0..100 {
        if !probe.seen().is_empty() {
            break;
        }
        assert!(poll(&mut take).is_pending(), "the take ended");
    }
    assert_eq!(tools(), ["search_notes"]);
    let mut suspend = Box::pin(agent.suspend(&id));
    assert!(poll(&mut suspend).is_pending());
    let Poll::Ready(result) = spin(&mut take, 100) else {
        panic!("the suspended take did not end")
    };
    assert!(matches!(result, Err(RunError::Suspended)), "{result:?}");
    drop(take);
    assert!(matches!(poll(&mut suspend), Poll::Ready(Ok(()))));
    assert_eq!(tools(), ["search_notes"], "`append_to_note` ran");
    assert_eq!(
        kinds_of(&storage),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started",
            "tool_call_finished",
            "run_suspended"
        ]
    );
    // The resume starts the second call.
    let agent = durable(last_turn_agent(&probe), &storage);
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), ANSWER);
    assert_eq!(tools(), ["search_notes", "append_to_note"]);
}

#[test]
fn an_open_safe_call_whose_tool_is_gone_is_answered_unavailable() {
    // The process stopped while `search_notes` ran, and the agent that resumes the run
    // no longer has it: the call is not run again, and the model is told the tool is
    // unavailable, not that the call may have taken effect.
    let storage = MemoryStorage::new();
    forge(&storage, encoded(&unbroken()[..4]));
    let probe = Probe::default();
    let model = MockCompletionModel::from_turns([MockTurn::text(ANSWER)]);
    let agent = durable(
        AgentBuilder::new(model.clone())
            .preamble("You keep the user's notes.")
            .tool(AppendToNote(probe.clone()))
            .default_max_turns(3)
            .build(),
        &storage,
    );
    let response = block_on(agent.resume(&r1(), ToolContext::new())).unwrap();
    assert_eq!(response.output(), ANSWER);
    let tools: Vec<_> = probe.seen().iter().map(|seen| seen.tool).collect();
    assert_eq!(tools, ["append_to_note"]);
    let stored = block_on(events(&storage, &r1()));
    assert_eq!(
        kinds(&stored)[4..],
        [
            "run_resumed",
            "tool_call_interrupted",
            "tool_call_started",
            "tool_call_finished",
            "model_call_started",
            "model_call_finished",
            "run_finished"
        ]
    );
    let Event::ToolCallInterrupted(closed) = &stored[5] else {
        unreachable!()
    };
    assert_eq!((closed.turn, closed.index, closed.attempt), (1, 0, 1));
    let answer = serde_json::to_string(&closed.answer).unwrap();
    assert!(answer.contains("no tool named `search_notes`"), "{answer}");
    let told = serde_json::to_string(&model.requests()[0]).unwrap();
    assert!(!told.contains("may or may not"), "{told}");
}

#[test]
fn abandon_while_another_worker_holds_the_lease() {
    let clock = GateClock::default();
    let storage = MemoryStorage::new();
    let log = unbroken();
    forge(&storage, encoded(&log[..9]));
    let Acquired::Taken(lease) =
        block_on(storage.acquire(&r1(), "other", 10_000, 0, false)).unwrap()
    else {
        panic!("the run is leased")
    };
    let agent = DurableAgent::new(
        last_turn_agent(&Probe::default()),
        storage.clone(),
        options(Arc::new(clock.clone())),
    )
    .unwrap();
    let id = r1();
    let appends = storage.appends();

    // A suspend ends the wait: abandon returns `Suspended` and writes nothing.
    let mut abandon = Box::pin(agent.abandon(&id, "gone"));
    assert!(spin(&mut abandon, 20).is_pending(), "abandon did not wait");
    let mut suspend = Box::pin(agent.suspend(&id));
    assert!(poll(&mut suspend).is_pending());
    assert!(matches!(
        spin(&mut abandon, 5),
        Poll::Ready(Err(RunError::Suspended))
    ));
    drop(abandon);
    assert!(matches!(poll(&mut suspend), Poll::Ready(Ok(()))));
    assert_eq!(storage.appends(), appends, "nothing written");

    // The other worker finishes the run while abandon waits: abandon looks again under
    // the lease, finds it finished, and writes nothing.
    let mut abandon = Box::pin(agent.abandon(&id, "gone"));
    assert!(spin(&mut abandon, 20).is_pending(), "abandon did not wait");
    let after = block_on(storage.load(&r1(), Seq::ZERO))
        .unwrap()
        .last()
        .unwrap()
        .seq;
    block_on(storage.append(&r1(), &lease.fence, after, &encoded(&log[9..]))).unwrap();
    block_on(storage.release(&lease)).unwrap();
    let appends = storage.appends();
    clock.open.store(true, Ordering::SeqCst);
    assert!(matches!(spin(&mut abandon, 20), Poll::Ready(Ok(()))));
    assert_eq!(storage.appends(), appends, "abandon wrote");
    let stored = block_on(events(&storage, &r1()));
    let Some(Event::RunFinished(finished)) = stored.last() else {
        unreachable!()
    };
    assert!(finished.outcome.is_ok());
}

#[test]
fn an_open_intent_that_does_not_parse_still_lets_the_run_end() {
    // The intent of `append_to_note` is left open, and its row is damaged: abandon, and
    // a resume at the restart limit, write `RunFinished` alone.
    let mut log = unbroken()[..6].to_vec();
    let Event::RunStarted(started) = &mut log[0] else {
        unreachable!()
    };
    started.options.restart_limit = 1;
    let mut rows = encoded(&log);
    rows[5].body = "{\"turn\":".into();
    for (abandon, ends, kind) in [
        (true, &["run_finished"][..], FailureKind::Abandoned),
        (
            false,
            &["run_resumed", "run_finished"],
            FailureKind::RestartLimit,
        ),
    ] {
        let storage = MemoryStorage::new();
        forge(&storage, rows.clone());
        let agent = durable(last_turn_agent(&Probe::default()), &storage);
        if abandon {
            block_on(agent.abandon(&r1(), "damaged")).unwrap();
        } else {
            let resumed = block_on(agent.resume(&r1(), ToolContext::new()));
            assert!(
                matches!(&resumed, Err(RunError::Failed(failure)) if failure.kind == kind),
                "{resumed:?}"
            );
        }
        let stored = block_on(storage.load(&r1(), Seq::ZERO)).unwrap();
        let kinds: Vec<&str> = stored[6..].iter().map(|row| row.kind.as_str()).collect();
        assert_eq!(kinds, ends);
        let Ok(Event::RunFinished(finished)) = stored.last().unwrap().decode() else {
            unreachable!()
        };
        assert_eq!(finished.outcome.unwrap_err().kind, kind);
    }
}
