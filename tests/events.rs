//! The check of row D-05: a run with two tool calls produces the event sequence of the
//! design note's section 8, read back from storage.

mod common;

use common::*;
use futures::StreamExt;
use futures::executor::block_on;
use rig_core::completion::{Message, ModelRef};
use rig_core::message::UserContent;
use rig_core::tool::ToolContext;
use rig_durable::{
    Acquired, DurableAgent, DurableOptions, Event, MemoryStorage, ModelOutcome, Progress, RunId,
    RunInput, RunOptions, Seq, Storage, ToolOutcome, ToolReplay, Versions,
};

/// Seqs 1 to 10 of section 8, `streamed` or not.
fn check_section_8(events: &[Event], streamed: bool) {
    assert_eq!(
        kinds(events),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "tool_call_started",
            "tool_call_finished",
            "tool_call_started",
            "tool_call_finished",
            "model_call_started",
            "model_call_finished",
            "run_finished",
        ]
    );

    // 1: RunStarted.
    let Event::RunStarted(started) = &events[0] else {
        unreachable!()
    };
    assert_eq!(started.prompt, Message::user(PROMPT));
    assert!(started.history.is_empty());
    assert_eq!(started.spec.max_turns, Some(3));
    assert_eq!(started.options, RunOptions::default());
    assert_eq!(started.model, ModelRef::new("default"));
    assert_eq!(started.versions, Versions::current());

    // 2: turn 1, attempt 1, the request with both tool definitions.
    let Event::ModelCallStarted(call) = &events[1] else {
        unreachable!()
    };
    assert_eq!((call.turn, call.attempt), (1, 1));
    assert_eq!(call.model, ModelRef::new("default"));
    let request = call
        .request
        .as_ref()
        .expect("attempt 1 records its request");
    let tools: Vec<&str> = request
        .request
        .tools
        .iter()
        .map(|t| t.name.as_str())
        .collect();
    assert_eq!(tools, ["search_notes", "append_to_note"]);
    assert_eq!(
        request.request.chat_history.last().map(|m| &**m),
        Some(&Message::user(PROMPT))
    );

    // 3: two tool calls.
    let Event::ModelCallFinished(finished) = &events[2] else {
        unreachable!()
    };
    assert_eq!((finished.turn, finished.attempt), (1, 1));
    let calls = match (&finished.outcome, streamed) {
        (ModelOutcome::Answered(turn), false) => &turn.choice,
        (ModelOutcome::Streamed(answer), true) => &answer.turn.choice,
        (other, _) => panic!("seq 3 is {other:?}"),
    };
    let names: Vec<String> = calls
        .iter()
        .filter_map(|content| match content {
            rig_core::completion::AssistantContent::ToolCall(call) => {
                Some(call.function.name.to_string())
            }
            _ => None,
        })
        .collect();
    assert_eq!(names, ["search_notes", "append_to_note"]);

    // 4 to 7: the two calls, one after the other.
    for (at, index, name, args, replay) in [
        (3, 0, "search_notes", search_args(), ToolReplay::Safe),
        (5, 1, "append_to_note", append_args(), ToolReplay::Unsafe),
    ] {
        let Event::ToolCallStarted(call) = &events[at] else {
            unreachable!()
        };
        assert_eq!((call.turn, call.index, call.attempt), (1, index, 1));
        assert_eq!(call.name, name);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&call.args).unwrap(),
            args
        );
        assert_eq!(call.replay, replay);
        let Event::ToolCallFinished(done) = &events[at + 1] else {
            unreachable!()
        };
        assert_eq!((done.turn, done.index, done.attempt), (1, index, 1));
        let ToolOutcome::Returned(result) = &done.outcome else {
            panic!("seq {} is fatal", at + 2)
        };
        let result = serde_json::to_string(result).unwrap();
        match index {
            0 => assert!(result.contains("Lisbon trip") && result.contains("Lisbon food")),
            _ => assert!(result.contains("ok")),
        }
    }

    // 8: turn 2, with a request ending in the two tool results.
    let Event::ModelCallStarted(call) = &events[7] else {
        unreachable!()
    };
    assert_eq!((call.turn, call.attempt), (2, 1));
    let request = call
        .request
        .as_ref()
        .expect("attempt 1 records its request");
    let Some(Message::User { content }) = request.request.chat_history.last().map(|m| &**m) else {
        panic!("turn 2's request does not end in a user message")
    };
    let results = content
        .iter()
        .filter(|content| matches!(content, UserContent::ToolResult(_)))
        .count();
    assert_eq!(results, 2);

    // 9: text.
    let Event::ModelCallFinished(finished) = &events[8] else {
        unreachable!()
    };
    assert_eq!((finished.turn, finished.attempt), (2, 1));
    match (&finished.outcome, streamed) {
        (ModelOutcome::Answered(turn), false) => {
            assert_eq!(
                turn.choice,
                [rig_core::completion::AssistantContent::text(ANSWER)]
            )
        }
        (ModelOutcome::Streamed(answer), true) => assert_eq!(
            rig_core::completion::AssistantContent::concat_text(&answer.turn.choice),
            ANSWER
        ),
        (other, _) => panic!("seq 9 is {other:?}"),
    }
}

/// The run's answer, recorded in seq 10, is the one returned.
fn check_finished(events: &[Event], response: &rig_agent::run::PromptResponse) {
    let Event::RunFinished(finished) = &events[9] else {
        unreachable!()
    };
    assert!(finished.summary.ok);
    assert_eq!(finished.summary.text, ANSWER);
    let recorded = finished.outcome.as_ref().expect("the run answered");
    assert_eq!(
        serde_json::to_value(recorded).unwrap(),
        serde_json::to_value(response).unwrap()
    );
    assert_eq!(response.output(), ANSWER);
}

fn check_tools(probe: &Probe, events: &[Event]) {
    let seen = probe.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        (seen[0].tool, &seen[0].args),
        ("search_notes", &search_args())
    );
    assert_eq!(
        (seen[1].tool, &seen[1].args),
        ("append_to_note", &append_args())
    );
    // The key's start is the one committed in `RunStarted`: 32 lowercase hex digits.
    let Event::RunStarted(started) = &events[0] else {
        panic!("the log does not begin with RunStarted")
    };
    let start = &started.start;
    assert_eq!(start.len(), 32);
    assert!(
        start
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert_eq!(
        probe.keys(),
        [format!("r1/{start}/1/0"), format!("r1/{start}/1/1")]
    );
}

/// After the run, the lease is free: another owner takes it at once.
async fn check_lease_free(storage: &MemoryStorage, id: &RunId) {
    let taken = storage
        .acquire(id, "another worker", 30_000, rig_core::now_ms(), false)
        .await
        .unwrap();
    assert!(matches!(taken, Acquired::Taken(_)), "{taken:?}");
}

#[test]
fn a_run_with_two_tool_calls_records_section_8() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::default();
        let agent = DurableAgent::new(
            section8_agent(section8_model(), &probe),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let id = RunId::new("r1").unwrap();

        let response = agent
            .start(id.clone(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap();

        let events = events(&storage, &id).await;
        check_section_8(&events, false);
        check_finished(&events, &response);
        check_tools(&probe, &events);
        // One append per event: v0 pairs events only to close an intent.
        assert_eq!(storage.appends(), 10);
        assert!(agent.open_runs().await.unwrap().is_empty());
        check_lease_free(&storage, &id).await;
    });
}

#[test]
fn the_same_run_streamed_records_streamed_answers() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::default();
        let agent = DurableAgent::new(
            section8_agent(section8_stream_model(), &probe),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let id = RunId::new("r1").unwrap();

        let progress: Vec<Progress> = agent
            .stream(id.clone(), RunInput::new(PROMPT), ToolContext::new())
            .map(Result::unwrap)
            .collect()
            .await;

        let events = events(&storage, &id).await;
        check_section_8(&events, true);
        let Some(Progress::Done(response)) = progress.last() else {
            panic!("the stream does not end with Done")
        };
        check_finished(&events, response);
        check_tools(&probe, &events);
        assert_eq!(storage.appends(), 10);
        check_lease_free(&storage, &id).await;

        // Replayed first, then each event in seq order with the stored body, provisional
        // items only inside a model call, and Done last.
        assert!(matches!(
            progress.first(),
            Some(Progress::Replayed { through }) if *through == Seq::ZERO
        ));
        let mut next = Seq::ZERO.next();
        let mut in_model_call = false;
        let mut provisional = 0;
        for item in &progress[1..progress.len() - 1] {
            match item {
                Progress::Committed { seq, event } => {
                    assert_eq!(*seq, next);
                    assert_eq!(
                        serde_json::to_value(event).unwrap(),
                        serde_json::to_value(&events[(seq.get() - 1) as usize]).unwrap()
                    );
                    next = next.next();
                    match &**event {
                        Event::ModelCallStarted(_) => in_model_call = true,
                        Event::ModelCallFinished(_) => in_model_call = false,
                        _ => {}
                    }
                }
                Progress::Provisional(_) => {
                    assert!(in_model_call, "a provisional item outside a model call");
                    provisional += 1;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(next, Seq::new(11));
        assert!(provisional > 0);
    });
}
