use std::sync::Arc;

use rig_agent::run::{TurnPolicy, prepare_request};
use rig_core::completion::{
    AssistantContent, AssistantMessage, ProviderCapabilities, ToolAnnotations, ToolDefinition,
};
use rig_core::error::ErrorKind;
use rig_core::message::{ProviderCallId, ToolName};
use rig_core::tool::{ToolErrorKind, ToolExecutionError, ToolOutput};
use serde_json::{Value, json};

use super::*;

fn spec() -> RunSpec {
    let mut spec = RunSpec::new();
    spec.preamble = Some("You keep notes.".to_owned());
    spec.max_turns = Some(3);
    spec
}

fn request() -> PreparedRequest {
    let search = ToolDefinition::new(
        ToolName::new("search_notes").unwrap(),
        "Searches notes",
        json!({"type": "object", "properties": {"query": {"type": "string"}}}),
    )
    .with_annotations(ToolAnnotations::default().with_read_only(true));
    prepare_request(
        &spec(),
        &ProviderCapabilities::new(),
        Message::user("Find my notes on Lisbon"),
        &[Arc::new(Message::assistant("Earlier answer"))],
        vec![Arc::new(search)],
        None,
        None,
    )
    .unwrap()
}

fn tool_call() -> AssistantContent {
    AssistantContent::tool_call(
        "call_1",
        ToolName::new("search_notes").unwrap(),
        json!({"query": "Lisbon"}),
    )
}

fn usage() -> Usage {
    Usage::new()
        .input_tokens(12)
        .output_tokens(3)
        .total_tokens(15)
}

fn interrupted() -> ToolResult {
    ToolResult::failed(
        ToolExecutionError::new(ToolErrorKind::Other, "interrupted").with_model_feedback(
            "The app stopped while `append_to_note` was running. It may or may not have \
             taken effect, and it was not run again. Check before trying again.",
        ),
    )
}

fn summary(ok: bool) -> RunSummary {
    RunSummary {
        ok,
        text: "Added a link to 2 notes.".to_owned(),
        input_tokens: Some(40),
        output_tokens: None,
    }
}

/// One event of every variant, and of every variant of the enums inside them.
fn samples() -> Vec<Event> {
    let identity = ResponseIdentity {
        response_id: Some("resp_1".to_owned()),
        ..ResponseIdentity::default()
    };
    let mut answered = ModelTurn::new(
        AssistantMessage::default(),
        vec![AssistantContent::text("Looking."), tool_call()],
        usage(),
        TurnPolicy::default(),
        json!({"id": "resp_1", "n": 1.5}),
    );
    answered.finish_reason = Some(FinishReason::ToolCalls);
    answered.identity = identity.clone();
    let mut options = RunOptions::default();
    options
        .tool_replay
        .insert("append_to_note".to_owned(), ToolReplay::Safe);

    vec![
        Event::RunStarted(RunStarted {
            prompt: Message::user("Find my notes on Lisbon and add a link to them in Trip plan"),
            history: vec![Message::user("Hi"), Message::assistant("Hello")],
            spec: spec(),
            options,
            model: ModelRef::new("default"),
            versions: Versions::current(),
            start: "0123456789abcdef0123456789abcdef".to_owned(),
            fork: None,
        }),
        Event::RunResumed(RunResumed {
            owner: "worker-1".to_owned(),
            epoch: 2,
        }),
        Event::RunSuspended(RunSuspended {}),
        Event::ModelCallStarted(ModelCallStarted {
            turn: 1,
            attempt: 1,
            model: ModelRef::new("default"),
            request: Some(request()),
        }),
        Event::ModelCallStarted(ModelCallStarted {
            turn: 1,
            attempt: 2,
            model: ModelRef::new("default"),
            request: None,
        }),
        Event::ModelCallFinished(ModelCallFinished {
            turn: 1,
            attempt: 1,
            outcome: ModelOutcome::Answered(answered),
        }),
        Event::ModelCallFinished(ModelCallFinished {
            turn: 2,
            attempt: 1,
            outcome: ModelOutcome::Streamed(StreamedAnswer {
                usage: usage(),
                identity,
                finish_reason: Some(FinishReason::Length),
                raw: json!({"chunks": 7}),
                turn: StreamedTurn {
                    head: AssistantMessage::default(),
                    choice: vec![AssistantContent::text("Partial"), tool_call()],
                    policy: TurnPolicy::default(),
                    cut_off: vec![1],
                },
            }),
        }),
        Event::ModelCallFinished(ModelCallFinished {
            turn: 2,
            attempt: 2,
            outcome: ModelOutcome::Failed(
                ErrorReport::new(ErrorKind::Timeout, "the model timed out").with_retryable(true),
            ),
        }),
        Event::ModelCallInterrupted(ModelCallInterrupted {
            turn: 2,
            attempt: 1,
        }),
        Event::ToolCallStarted(ToolCallStarted {
            turn: 1,
            index: 0,
            attempt: 1,
            call_id: CallId::from(ProviderCallId::new("call_1").unwrap()),
            name: "search_notes".to_owned(),
            args: r#"{"query":"Lisbon"}"#.to_owned(),
            replay: ToolReplay::Safe,
        }),
        Event::ToolCallFinished(ToolCallFinished {
            turn: 1,
            index: 0,
            attempt: 1,
            outcome: ToolOutcome::Returned(ToolResult::success(ToolOutput::json(json!([
                "Lisbon trip",
                "Lisbon food"
            ])))),
        }),
        Event::ToolCallFinished(ToolCallFinished {
            turn: 1,
            index: 1,
            attempt: 1,
            outcome: ToolOutcome::Fatal(ErrorReport::new(
                ErrorKind::HandlerUnavailable,
                "no handler for append_to_note",
            )),
        }),
        Event::ToolCallInterrupted(ToolCallInterrupted {
            turn: 1,
            index: 1,
            attempt: 1,
            answer: Some(interrupted()),
        }),
        Event::ToolCallInterrupted(ToolCallInterrupted {
            turn: 1,
            index: 1,
            attempt: 1,
            answer: None,
        }),
        Event::RunFinished(RunFinished {
            summary: summary(true),
            outcome: Ok(PromptResponse::new("Added a link to 2 notes.", usage())),
        }),
        Event::RunFinished(RunFinished {
            summary: summary(false),
            outcome: Err(RunFailure {
                kind: FailureKind::MaxTurns,
                message: "out of turns".to_owned(),
                history: vec![Message::user("Find my notes")],
            }),
        }),
        Event::ToolCallSubmitted(ToolCallSubmitted {
            turn: 1,
            index: 1,
            attempt: 1,
            handle: json!({"job": "ci-42"}),
            deadline_ms: 1_700_000_600_000,
        }),
    ]
}

/// Encodes, stores, decodes and encodes again; both encodings must be equal.
fn round_trip(event: &Event) -> Event {
    let new = event.encode(1_700_000_000_000).unwrap();
    assert_eq!(new.format, LOG_FORMAT);
    assert_eq!(new.kind, event.kind());
    assert_eq!(new.at_ms, 1_700_000_000_000);
    let body: Value = serde_json::from_str(&new.body).unwrap();
    assert_eq!(body["type"], event.kind(), "the kind is the serde tag");

    let stored = StoredEvent::from_new(Seq::new(1), &new);
    let decoded = stored.decode().unwrap();
    assert_eq!(decoded.kind(), event.kind());
    let again = decoded.encode(new.at_ms).unwrap();
    assert_eq!(again.body, new.body);
    decoded
}

#[test]
fn every_variant_round_trips() {
    let samples = samples();
    let mut seen = [false; 11];
    for event in &samples {
        // Exhaustive, so that a new variant must get a sample.
        let i = match event {
            Event::RunStarted(_) => 0,
            Event::RunResumed(_) => 1,
            Event::RunSuspended(_) => 2,
            Event::ModelCallStarted(_) => 3,
            Event::ModelCallFinished(_) => 4,
            Event::ModelCallInterrupted(_) => 5,
            Event::ToolCallStarted(_) => 6,
            Event::ToolCallFinished(_) => 7,
            Event::ToolCallInterrupted(_) => 8,
            Event::RunFinished(_) => 9,
            Event::ToolCallSubmitted(_) => 10,
        };
        seen[i] = true;
        round_trip(event);
    }
    assert!(seen.iter().all(|s| *s), "a variant has no sample: {seen:?}");
}

#[test]
fn decoded_events_keep_their_fields() {
    let samples = samples();
    let Event::RunStarted(started) = round_trip(&samples[0]) else {
        panic!()
    };
    assert_eq!(started.spec, spec());
    assert_eq!(started.versions, Versions::current());
    assert_eq!(
        started.options.tool_replay.get("append_to_note"),
        Some(&ToolReplay::Safe)
    );
    assert_eq!(started.history.len(), 2);

    let Event::ModelCallStarted(call) = round_trip(&samples[3]) else {
        panic!()
    };
    assert_eq!(call.request, Some(request()));
    assert!(
        call.request.unwrap().request.tools[0]
            .annotations
            .read_only_hint
            == Some(true)
    );

    let Event::ModelCallFinished(ModelCallFinished {
        outcome: ModelOutcome::Streamed(streamed),
        ..
    }) = round_trip(&samples[6])
    else {
        panic!()
    };
    assert_eq!(streamed.turn.cut_off, [1]);
    assert_eq!(streamed.finish_reason, Some(FinishReason::Length));

    let Event::ToolCallInterrupted(closed) = round_trip(&samples[12]) else {
        panic!()
    };
    let answer = closed.answer.unwrap();
    assert!(answer.is_error());
    assert_eq!(
        answer.error().unwrap().model_feedback(),
        interrupted().error().unwrap().model_feedback()
    );

    let Event::RunFinished(RunFinished {
        outcome: Err(failure),
        ..
    }) = round_trip(&samples[15])
    else {
        panic!()
    };
    assert_eq!(failure.kind, FailureKind::MaxTurns);
    assert_eq!(failure.history, [Message::user("Find my notes")]);
}

#[test]
fn this_crates_shapes_are_fixed() {
    // A change to any of these is a change of LOG_FORMAT.
    let cases = [
        (
            Event::RunResumed(RunResumed {
                owner: "w".to_owned(),
                epoch: 3,
            }),
            json!({"type": "run_resumed", "owner": "w", "epoch": 3}),
        ),
        (
            Event::RunSuspended(RunSuspended {}),
            json!({"type": "run_suspended"}),
        ),
        (
            Event::ModelCallInterrupted(ModelCallInterrupted {
                turn: 2,
                attempt: 1,
            }),
            json!({"type": "model_call_interrupted", "turn": 2, "attempt": 1}),
        ),
        (
            Event::ToolCallInterrupted(ToolCallInterrupted {
                turn: 1,
                index: 1,
                attempt: 1,
                answer: None,
            }),
            json!({"type": "tool_call_interrupted", "turn": 1, "index": 1, "attempt": 1, "answer": null}),
        ),
        (
            Event::ToolCallSubmitted(ToolCallSubmitted {
                turn: 1,
                index: 0,
                attempt: 2,
                handle: json!("ci-42"),
                deadline_ms: 9,
            }),
            json!({"type": "tool_call_submitted", "turn": 1, "index": 0, "attempt": 2, "handle": "ci-42", "deadline_ms": 9}),
        ),
    ];
    for (event, expected) in cases {
        let body: Value = serde_json::from_str(&event.encode(0).unwrap().body).unwrap();
        assert_eq!(body, expected);
    }
    assert_eq!(
        serde_json::to_value(RunOptions::default()).unwrap(),
        json!({
            "restart_limit": 5,
            "model_retry": {"max_attempts": 3, "base_delay_ms": 1000, "max_delay_ms": 30000},
            "tool_replay": {}
        })
    );
    assert_eq!(
        serde_json::to_value(ToolReplay::Unsafe).unwrap(),
        json!("unsafe")
    );
    assert_eq!(
        serde_json::to_value(FailureKind::RestartLimit).unwrap(),
        json!("restart_limit")
    );
    let finished: Value = serde_json::from_str(&samples()[15].encode(0).unwrap().body).unwrap();
    assert_eq!(finished["outcome"]["Err"]["kind"], "max_turns");
    assert_eq!(finished["summary"]["ok"], false);
    let fatal: Value = serde_json::from_str(&samples()[11].encode(0).unwrap().body).unwrap();
    assert_eq!(fatal["outcome"]["fatal"]["kind"], "handler_unavailable");
}

fn stored(format: u16, kind: &str, body: Value) -> StoredEvent {
    StoredEvent {
        seq: Seq::new(4),
        format,
        kind: kind.to_owned(),
        at_ms: 0,
        body: body.to_string(),
    }
}

#[test]
fn a_too_new_format_is_refused_before_decoding() {
    let event = stored(
        LOG_FORMAT + 1,
        "something_new",
        json!({"type": "something_new"}),
    );
    assert!(matches!(
        check_format(&event),
        Err(DecodeError::TooNew { seq, format }) if seq == Seq::new(4) && format == LOG_FORMAT + 1
    ));
    assert!(matches!(event.decode(), Err(DecodeError::TooNew { .. })));

    let finished = stored(LOG_FORMAT + 1, kind::RUN_FINISHED, json!({}));
    assert!(matches!(
        finished.decode_summary(),
        Err(DecodeError::TooNew { .. })
    ));
}

#[test]
fn format_zero_is_refused() {
    let event = stored(0, kind::RUN_SUSPENDED, json!({"type": "run_suspended"}));
    assert!(matches!(
        event.decode(),
        Err(DecodeError::UnknownFormat { format: 0, .. })
    ));
}

#[test]
fn unknown_fields_and_kinds_are_refused() {
    let extra = stored(
        LOG_FORMAT,
        kind::RUN_RESUMED,
        json!({"type": "run_resumed", "owner": "w", "epoch": 1, "note": "new"}),
    );
    assert!(matches!(extra.decode(), Err(DecodeError::Json { .. })));

    let nested = stored(
        LOG_FORMAT,
        kind::RUN_FINISHED,
        json!({"type": "run_finished",
               "summary": {"ok": true, "text": "", "input_tokens": null, "output_tokens": null, "cost": 1},
               "outcome": {"Err": {"kind": "other", "message": "", "history": []}}}),
    );
    assert!(matches!(nested.decode(), Err(DecodeError::Json { .. })));

    let unknown = stored(LOG_FORMAT, "run_paused", json!({"type": "run_paused"}));
    assert!(matches!(unknown.decode(), Err(DecodeError::Json { .. })));

    let missing = stored(
        LOG_FORMAT,
        kind::RUN_RESUMED,
        json!({"type": "run_resumed", "owner": "w"}),
    );
    assert!(matches!(missing.decode(), Err(DecodeError::Json { .. })));
}

#[test]
fn the_stored_kind_must_match_the_body() {
    let event = stored(
        LOG_FORMAT,
        kind::RUN_FINISHED,
        json!({"type": "run_suspended"}),
    );
    assert!(matches!(
        event.decode(),
        Err(DecodeError::KindMismatch { ref stored, body: "run_suspended", .. }) if stored == "run_finished"
    ));
}

#[test]
fn a_start_id_that_is_not_32_lowercase_hex_digits_is_refused() {
    let Some(Event::RunStarted(started)) = samples().into_iter().next() else {
        panic!("the first sample is not RunStarted")
    };
    assert!(is_start_id(&started.start));
    for bad in [
        "",
        "0123456789ABCDEF0123456789ABCDEF",
        "0123",
        "g123456789abcdef0123456789abcdef",
    ] {
        let mut event = started.clone();
        event.start = bad.to_owned();
        let stored =
            StoredEvent::from_new(Seq::new(1), &Event::RunStarted(event).encode(0).unwrap());
        assert!(
            matches!(stored.decode(), Err(DecodeError::InvalidStart { start, .. }) if start == bad),
            "{bad:?}"
        );
    }
}

#[test]
fn the_summary_is_read_without_the_outcome() {
    // An outcome that no longer decodes, as after a Rig upgrade that changed its serde.
    let event = stored(
        LOG_FORMAT,
        kind::RUN_FINISHED,
        json!({"type": "run_finished", "summary": summary(true), "outcome": {"Ok": {"renamed": 1}}}),
    );
    assert!(event.decode().is_err());
    assert_eq!(event.decode_summary().unwrap(), Some(summary(true)));

    let other = stored(
        LOG_FORMAT,
        kind::RUN_SUSPENDED,
        json!({"type": "run_suspended"}),
    );
    assert_eq!(other.decode_summary().unwrap(), None);
}

#[test]
fn versions_name_the_pinned_rig_agent() {
    let manifest = include_str!("../../Cargo.toml");
    let at = manifest
        .find("rig-agent")
        .expect("rig-agent is a dependency");
    let pin = format!("\"={RIG_AGENT_VERSION}\"");
    assert!(
        manifest[at..]
            .lines()
            .take(2)
            .any(|line| line.contains(&pin)),
        "Cargo.toml pins rig-agent to {pin}"
    );
    assert_eq!(
        Versions::current().rig_run_format,
        rig_agent::run::RUN_FORMAT
    );
}

/// The JSON of `samples()`'s `RunStarted`, as stored in `format`.
fn run_started_body() -> Value {
    serde_json::from_str(&samples()[0].encode(0).unwrap().body).unwrap()
}

#[test]
fn format_2_writes_fork_and_requires_it() {
    let mut body = run_started_body();
    assert_eq!(body["fork"], Value::Null);
    let row = stored(LOG_FORMAT, kind::RUN_STARTED, body.clone());
    let Event::RunStarted(started) = row.decode().unwrap() else {
        panic!()
    };
    assert_eq!(started.fork, None);

    // An origin round-trips.
    let origin = ForkOrigin::new(crate::RunId::new("source").unwrap(), "f".repeat(32), 2);
    body["fork"] = serde_json::to_value(&origin).unwrap();
    assert_eq!(
        body["fork"],
        json!({"run": "source", "start": "f".repeat(32), "turn": 2})
    );
    let Event::RunStarted(started) = stored(LOG_FORMAT, kind::RUN_STARTED, body.clone())
        .decode()
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(started.fork, Some(origin));

    // Format 2 always writes the key: a body without it is refused.
    body.as_object_mut().unwrap().remove("fork");
    assert!(matches!(
        stored(LOG_FORMAT, kind::RUN_STARTED, body).decode(),
        Err(DecodeError::Json { .. })
    ));
    // An origin with an unknown field is refused.
    let mut body = run_started_body();
    body["fork"] = json!({"run": "source", "start": "f".repeat(32), "turn": 2, "more": 1});
    assert!(
        stored(LOG_FORMAT, kind::RUN_STARTED, body)
            .decode()
            .is_err()
    );
}

#[test]
fn a_format_1_run_started_is_upcast_with_no_fork() {
    let mut body = run_started_body();
    body.as_object_mut().unwrap().remove("fork");
    let Event::RunStarted(started) = stored(1, kind::RUN_STARTED, body.clone()).decode().unwrap()
    else {
        panic!()
    };
    assert_eq!(started.fork, None);
    assert_eq!(started.start, "0123456789abcdef0123456789abcdef");
    // Format 1 had no `fork`: a format 1 body that holds one is refused.
    body["fork"] = Value::Null;
    assert!(matches!(
        stored(1, kind::RUN_STARTED, body).decode(),
        Err(DecodeError::Json { .. })
    ));
    // Every other kind of format 1 reads the same as in format 3.
    for event in samples().iter().skip(1) {
        if matches!(event, Event::ToolCallSubmitted(_)) {
            continue;
        }
        let new = event.encode(0).unwrap();
        let v1 = StoredEvent {
            format: 1,
            ..StoredEvent::from_new(Seq::new(4), &new)
        };
        assert_eq!(
            serde_json::to_value(v1.decode().unwrap()).unwrap(),
            serde_json::to_value(event).unwrap()
        );
    }
}

#[test]
fn every_kind_has_its_constant() {
    for event in samples() {
        assert_eq!(kind::of(event.kind()), Some(event.kind()));
    }
    assert_eq!(kind::of("run_paused"), None);
}

#[test]
fn tool_call_submitted_is_only_in_format_3() {
    let submitted = samples()
        .into_iter()
        .find(|event| matches!(event, Event::ToolCallSubmitted(_)))
        .unwrap();
    let new = submitted.encode(0).unwrap();
    assert_eq!(new.format, 3);
    for format in [1, 2] {
        let old = StoredEvent {
            format,
            ..StoredEvent::from_new(Seq::new(5), &new)
        };
        assert!(matches!(
            old.decode(),
            Err(DecodeError::NotInFormat { seq, kind, format: f })
                if seq == Seq::new(5) && kind == kind::TOOL_CALL_SUBMITTED && f == format
        ));
    }
    // Every other kind of format 2 reads as it is.
    for event in samples() {
        if matches!(event, Event::ToolCallSubmitted(_)) {
            continue;
        }
        let new = event.encode(0).unwrap();
        let v2 = StoredEvent {
            format: 2,
            ..StoredEvent::from_new(Seq::new(4), &new)
        };
        assert_eq!(
            serde_json::to_value(v2.decode().unwrap()).unwrap(),
            serde_json::to_value(&event).unwrap()
        );
    }
}
