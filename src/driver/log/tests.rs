//! The log's grammar, one rule at a time, and the read cursor the steps use.

use futures::executor::block_on;
use rig_agent::AgentBuilder;
use rig_agent::test_utils::{MockAddTool, MockCompletionModel, MockTurn};
use rig_core::error::{ErrorKind, ErrorReport};
use rig_core::tool::ToolContext;
use serde_json::json;

use super::*;
use crate::agent::{DurableAgent, DurableOptions, RunInput};
use crate::event::{RunResumed, RunSuspended, ToolCallFinished, ToolCallSubmitted};
use crate::id::RunId;
use crate::memory::MemoryStorage;
use crate::storage::Storage;

/// An unbroken run's events, `RunFinished` left out: run started, model call 1 asks
/// for `add`, the call returns, model call 2 answers.
fn unbroken() -> Vec<Event> {
    let model = MockCompletionModel::from_turns([
        MockTurn::tool_call("call-1", "add", json!({"x": 1, "y": 2})),
        MockTurn::text("3"),
    ]);
    let agent = AgentBuilder::new(model)
        .preamble("You add.")
        .tool(MockAddTool)
        .default_max_turns(2)
        .build();
    let storage = MemoryStorage::new();
    let durable = DurableAgent::new(agent, storage.clone(), DurableOptions::default()).unwrap();
    let id = RunId::new("r").unwrap();
    block_on(durable.start(id.clone(), RunInput::new("1 + 2?"), ToolContext::new())).unwrap();
    let mut events: Vec<Event> = block_on(storage.load(&id, Seq::ZERO))
        .unwrap()
        .iter()
        .map(|event| event.decode().unwrap())
        .collect();
    assert!(matches!(events.pop(), Some(Event::RunFinished(_))));
    events
}

/// `events` numbered from 1.
fn numbered(events: Vec<Event>) -> Vec<(Seq, Event)> {
    (1..).map(Seq::new).zip(events).collect()
}

fn check(events: Vec<Event>) -> Result<(), String> {
    match check_grammar(&numbered(events)) {
        Ok(()) => Ok(()),
        Err(RunError::Divergence {
            seq,
            expected,
            found,
        }) => Err(format!("{seq}: {expected}; {found}")),
        Err(other) => panic!("{other}"),
    }
}

/// Asserts that `events` breaks the rule `rule` names, at `seq`.
#[track_caller]
fn breaks(events: Vec<Event>, seq: u64, rule: &str) {
    let error = check(events).unwrap_err();
    assert!(
        error.starts_with(&format!("{seq}: log grammar: ")) && error.contains(rule),
        "{error}"
    );
}

fn resumed() -> Event {
    Event::RunResumed(RunResumed {
        owner: "o".into(),
        epoch: 2,
    })
}

fn suspended() -> Event {
    Event::RunSuspended(RunSuspended {})
}

fn model_interrupted(turn: u32, attempt: u32) -> Event {
    Event::ModelCallInterrupted(ModelCallInterrupted { turn, attempt })
}

fn tool_interrupted(turn: u32, index: u32, attempt: u32, answer: Option<ToolResult>) -> Event {
    Event::ToolCallInterrupted(ToolCallInterrupted {
        turn,
        index,
        attempt,
        answer,
    })
}

/// Model call 1's intent, as attempt `attempt`, with or without its request.
fn model_started(events: &[Event], attempt: u32, request: bool) -> Event {
    let Event::ModelCallStarted(started) = &events[1] else {
        unreachable!()
    };
    let mut started = started.clone();
    started.attempt = attempt;
    if !request {
        started.request = None;
    }
    Event::ModelCallStarted(started)
}

/// The tool call's handle, of attempt `attempt`.
fn submitted(attempt: u32) -> Event {
    Event::ToolCallSubmitted(ToolCallSubmitted {
        turn: 1,
        index: 0,
        attempt,
        handle: json!("job-1"),
        deadline_ms: 100,
    })
}

/// The tool call's intent, as attempt `attempt`.
fn tool_started(events: &[Event], attempt: u32) -> Event {
    let Event::ToolCallStarted(started) = &events[3] else {
        unreachable!()
    };
    let mut started = started.clone();
    started.attempt = attempt;
    Event::ToolCallStarted(started)
}

#[test]
fn logs_that_follow_the_grammar() {
    let log = unbroken();
    assert_eq!(
        log.iter().map(Event::kind).collect::<Vec<_>>(),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started",
            "tool_call_finished",
            "model_call_started",
            "model_call_finished"
        ]
    );
    for prefix in 1..=log.len() {
        check(log[..prefix].to_vec()).unwrap();
    }
    // `RunResumed` anywhere, also while a call is open; `RunSuspended` between steps.
    let mut events = log.clone();
    events.insert(4, resumed());
    events.insert(2, resumed());
    events.insert(1, suspended());
    check(events).unwrap();
    // A model call interrupted and tried again without its request.
    let mut retried = log[..2].to_vec();
    retried.extend([model_interrupted(1, 1), model_started(&log, 2, false)]);
    check(retried).unwrap();
    // A tool call closed to run again, and its next attempt in the same transaction.
    let mut rerun = log[..4].to_vec();
    rerun.extend([tool_interrupted(1, 0, 1, None), tool_started(&log, 2)]);
    check(rerun.clone()).unwrap();
    let Event::ToolCallFinished(finished) = &log[4] else {
        unreachable!()
    };
    rerun.push(Event::ToolCallFinished(ToolCallFinished {
        attempt: 2,
        ..finished.clone()
    }));
    check(rerun).unwrap();
}

#[test]
fn each_rule_of_the_grammar() {
    let log = unbroken();
    let with = |at: usize, event: Event| {
        let mut events = log.clone();
        events.insert(at, event);
        events
    };
    let replaced = |at: usize, event: Event| {
        let mut events = log.clone();
        events[at] = event;
        events
    };

    breaks(log[1..].to_vec(), 1, "run_started first");
    breaks(with(3, log[0].clone()), 4, "run_started only first");
    breaks(
        with(2, suspended()),
        3,
        "run_suspended only while no call is open",
    );
    breaks(
        with(2, log[1].clone()),
        3,
        "only run_resumed while a call is open",
    );
    breaks(
        with(4, model_started(&log, 1, true)),
        5,
        "only run_resumed while a call is open",
    );

    let mut other_model = log[1].clone();
    if let Event::ModelCallStarted(started) = &mut other_model {
        started.model = "other".into();
    }
    breaks(replaced(1, other_model), 2, "every model call to `default`");
    breaks(
        replaced(1, model_started(&log, 1, false)),
        2,
        "with its request",
    );
    // Turn 2 again after it answered, and turn 1 after turn 2.
    breaks([&log[..], &log[5..6]].concat(), 8, "of a later turn");
    breaks(
        [&log[..], &[model_started(&log, 1, true)]].concat(),
        8,
        "of a later turn",
    );
    breaks(
        with(3, model_started(&log, 2, false)),
        4,
        "a later model attempt only after the failed or interrupted one",
    );
    let mut retried = log[..2].to_vec();
    retried.extend([model_interrupted(1, 1), model_started(&log, 2, true)]);
    breaks(retried, 4, "no request on a later attempt");
    let mut skipped = log[..2].to_vec();
    skipped.extend([model_interrupted(1, 1), model_started(&log, 3, false)]);
    breaks(skipped, 4, "a later model attempt only after");
    breaks(
        with(3, model_interrupted(1, 1)),
        4,
        "a close only of the open model call",
    );
    breaks(
        replaced(2, model_interrupted(1, 2)),
        3,
        "a close only of the open model call",
    );

    // A tool call before its turn's model call answered, or out of index order.
    let mut early = log[..2].to_vec();
    early.extend([model_interrupted(1, 1), log[3].clone()]);
    breaks(
        early,
        4,
        "a tool call of the turn whose model call answered",
    );
    breaks(
        [&log[..5], &log[3..4]].concat(),
        6,
        "a tool call after index 0 of its turn",
    );
    breaks(
        with(5, tool_interrupted(1, 0, 1, None)),
        6,
        "a close only of the open tool call",
    );
    // A later attempt with no interrupted one before it, or one that is not the same
    // call, or not in the transaction of the close.
    breaks(
        [&log[..5], &[tool_started(&log, 2)]].concat(),
        6,
        "a later tool attempt repeats attempt 1",
    );
    let mut other_args = tool_started(&log, 2);
    if let Event::ToolCallStarted(started) = &mut other_args {
        started.args = "{\"x\":2,\"y\":2}".into();
    }
    breaks(
        [&log[..4], &[tool_interrupted(1, 0, 1, None), other_args]].concat(),
        6,
        "a later tool attempt repeats attempt 1",
    );
    breaks(
        [&log[..4], &[tool_interrupted(1, 0, 1, None), resumed()]].concat(),
        6,
        "in the transaction of its interrupted attempt",
    );
    breaks(
        [&log[..4], &[tool_interrupted(1, 0, 1, None)]].concat(),
        5,
        "after its interrupted attempt",
    );
    let Event::ToolCallFinished(finished) = &log[4] else {
        unreachable!()
    };
    let fatal = Event::ToolCallFinished(ToolCallFinished {
        outcome: ToolOutcome::Fatal(ErrorReport::new(ErrorKind::Other, "dispatch")),
        ..finished.clone()
    });
    breaks(replaced(4, fatal), 5, "no fatal tool outcome");

    // `RunFinished` is never in an open run's log.
    let finished = {
        let model = MockCompletionModel::from_turns([MockTurn::text("hi")]);
        let storage = MemoryStorage::new();
        let id = RunId::new("f").unwrap();
        let agent = DurableAgent::new(
            AgentBuilder::new(model).build(),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        block_on(agent.start(id.clone(), RunInput::new("hi"), ToolContext::new())).unwrap();
        block_on(storage.load(&id, Seq::ZERO)).unwrap()[3]
            .decode()
            .unwrap()
    };
    breaks(with(7, finished), 8, "no run_finished in an open run");

    // Seqs from 1, without a gap.
    let mut gap = numbered(log.clone());
    gap[2].0 = Seq::new(4);
    let error = check_grammar(&gap).unwrap_err();
    assert!(
        matches!(&error, RunError::Divergence { seq, expected, .. }
            if seq.get() == 4 && expected == "log grammar: event 3 next"),
        "{error}"
    );
}

#[test]
fn each_step_claims_its_own_events() {
    let log = unbroken();
    let mut events = log.clone();
    events.insert(3, resumed());
    let mut replayed = Log::replay(numbered(events)).unwrap();
    assert!(replayed.run_started().is_some());
    assert_eq!(replayed.last(), Seq::new(8));

    // The model step of turn 1 claims its call and the `RunResumed` after it, and stops
    // at the tool call of the same turn.
    assert!(replayed.enter_model(1).unwrap());
    let attempts = replayed.model_attempts(1);
    assert_eq!(attempts.len(), 1);
    assert!(matches!(attempts[0].end, Some(ModelEnd::Finished(_))));
    assert_eq!(replayed.request(1).unwrap().0, Seq::new(2));
    assert_eq!(
        replayed.unread().map(|(seq, _)| *seq),
        Some(Seq::new(5)),
        "the tool call"
    );
    assert!(replayed.model_attempts(2).is_empty(), "not this step's");

    // The tool step must be the same call: arguments compared as canonical JSON.
    let Event::ToolCallStarted(started) = &log[3] else {
        unreachable!()
    };
    let error = replayed
        .enter_tool(1, 0, "add", "{\"x\": 1, \"y\": 3}")
        .unwrap_err();
    assert!(
        matches!(&error, RunError::Divergence { seq, .. } if seq.get() == 5),
        "{error}"
    );
    assert!(
        replayed
            .enter_tool(1, 0, "add", "{ \"y\" : 2, \"x\" : 1 }")
            .unwrap()
    );
    let attempts = replayed.tool_attempts(1, 0);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].started.call_id, started.call_id);
    assert!(matches!(attempts[0].end, Some(ToolEnd::Finished(_))));

    // A step of another kind than the log's next event diverges.
    let error = replayed.enter_tool(1, 1, "add", "{}").unwrap_err();
    assert!(
        matches!(&error, RunError::Divergence { seq, .. } if seq.get() == 7),
        "{error}"
    );
    assert!(replayed.enter_model(2).unwrap());
    assert!(replayed.unread().is_none());
    assert!(replayed.close_open_intent().is_none(), "nothing open");
    // Past the log, a step is live.
    assert!(!replayed.enter_model(3).unwrap());
}

#[test]
fn an_open_call_is_closed_only_once_read() {
    let log = unbroken();
    // A crash in the tool call: the last event is its intent.
    let mut replayed = Log::replay(numbered([&log[..4], &[resumed()]].concat())).unwrap();
    assert!(replayed.close_open_intent().is_none(), "not read yet");
    assert!(replayed.enter_model(1).unwrap());
    assert!(
        replayed
            .enter_tool(1, 0, "add", "{\"x\":1,\"y\":2}")
            .unwrap()
    );
    let attempts = replayed.tool_attempts(1, 0);
    assert!(attempts[0].end.is_none(), "open");
    let Some((Event::ToolCallInterrupted(closed), None)) = replayed.close_open_intent() else {
        panic!("no close")
    };
    assert_eq!((closed.turn, closed.index, closed.attempt), (1, 0, 1));
    assert!(closed.answer.is_some(), "answered as interrupted");

    // A crash in a model call.
    let mut replayed = Log::replay(numbered(log[..2].to_vec())).unwrap();
    assert!(replayed.enter_model(1).unwrap());
    assert!(matches!(
        replayed.close_open_intent(),
        Some((
            Event::ModelCallInterrupted(ModelCallInterrupted {
                turn: 1,
                attempt: 1
            }),
            None
        ))
    ));
    // After the take's own appends, the cursor stays at the end.
    replayed.push(Seq::new(3), model_interrupted(1, 1));
    assert!(replayed.unread().is_none());
    assert!(replayed.close_open_intent().is_none());
}

#[test]
fn the_grammar_of_a_submitted_call() {
    let log = unbroken();
    let at_handle = [&log[..4], &[submitted(1)]].concat();
    check(at_handle.clone()).unwrap();
    // While its handle is open: resumes and suspends, then its close.
    let mut waited = at_handle.clone();
    waited.extend([suspended(), resumed(), resumed(), suspended(), resumed()]);
    check(waited.clone()).unwrap();
    let mut done = waited.clone();
    done.push(log[4].clone());
    done.extend(log[5..].iter().cloned());
    check(done).unwrap();
    let mut given_up = waited.clone();
    given_up.push(tool_interrupted(1, 0, 1, Some(interrupted("add"))));
    check(given_up).unwrap();
    // A `Safe` rerun that submits.
    let mut rerun = log[..4].to_vec();
    rerun.extend([
        tool_interrupted(1, 0, 1, None),
        tool_started(&log, 2),
        submitted(2),
    ]);
    check(rerun).unwrap();

    // Only directly after its own intent, once.
    breaks(
        [&log[..4], &[resumed(), submitted(1)]].concat(),
        6,
        "tool_call_submitted only directly after the intent",
    );
    breaks(
        [&at_handle[..], &[submitted(1)]].concat(),
        6,
        "tool_call_submitted only directly after the intent",
    );
    breaks(
        [&log[..4], &[submitted(2)]].concat(),
        5,
        "tool_call_submitted only directly after the intent",
    );
    breaks(
        [&log[..], &[submitted(1)]].concat(),
        8,
        "tool_call_submitted only directly after the intent",
    );
    // Polled, never run again; no suspend while a call without a handle is open; no
    // new step while the handle is open.
    breaks(
        [&at_handle[..], &[tool_interrupted(1, 0, 1, None)]].concat(),
        6,
        "a submitted call is polled, never run again",
    );
    breaks(
        [&log[..4], &[suspended()]].concat(),
        5,
        "run_suspended only while no call is open",
    );
    breaks(
        [&at_handle[..], &[log[5].clone()]].concat(),
        6,
        "only run_resumed while a call is open",
    );
    // A handle of a closed call is gone with it: a suspend after the next intent is
    // refused.
    let mut next = log[..5].to_vec();
    next.insert(4, submitted(1));
    next.extend([log[5].clone(), suspended()]);
    breaks(next, 8, "run_suspended only while no call is open");
}

#[test]
fn a_submitted_call_is_closed_past_its_handle() {
    let log = unbroken();
    let waited = [&log[..4], &[submitted(1), suspended(), resumed()]].concat();
    let mut replayed = Log::replay(numbered(waited.clone())).unwrap();
    assert!(replayed.enter_model(1).unwrap());
    assert!(
        replayed
            .enter_tool(1, 0, "add", "{\"x\":1,\"y\":2}")
            .unwrap()
    );
    let attempts = replayed.tool_attempts(1, 0);
    assert!(attempts[0].submitted.is_some() && attempts[0].end.is_none());
    let Some((Event::ToolCallInterrupted(closed), Some(given_up))) = replayed.close_open_intent()
    else {
        panic!("not closed")
    };
    assert_eq!((closed.turn, closed.index, closed.attempt), (1, 0, 1));
    assert_eq!(given_up.name, "add");
    assert_eq!(given_up.handle, json!("job-1"));

    // A plain suspended run, and a fresh fork, close nothing.
    for events in [
        [&log[..5], &[suspended()]].concat(),
        [&log[..5], &[suspended(), resumed()]].concat(),
    ] {
        let mut replayed = Log::replay(numbered(events)).unwrap();
        assert!(replayed.enter_model(1).unwrap());
        assert!(
            replayed
                .enter_tool(1, 0, "add", "{\"x\":1,\"y\":2}")
                .unwrap()
        );
        assert!(replayed.close_open_intent().is_none());
    }
}
