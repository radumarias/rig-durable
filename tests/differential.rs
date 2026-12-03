//! The differential test of the design note's section 2.2: the same scripted model and
//! tools, driven by Rig's own driver (`Agent::prompt`, awaited and streamed) and by
//! `DurableAgent` (`start` and `stream`), give the same answer or failure, send the
//! model the same requests, run the same tool calls in the same order, and stream the
//! same items.
//!
//! Rig's default tool concurrency is 1, so its calls run in call order, as rig-durable's
//! do, and comparing the order is valid.

mod common;

use common::*;
use futures::StreamExt;
use futures::executor::block_on;
use rig_agent::agent::MultiTurnStreamItem;
use rig_agent::run::{OutputMode, PromptError, PromptResponse};
use rig_agent::test_utils::{
    MockCompletionModel, MockStreamEvent, MockToolIndex, MockTurn, mock_final,
};
use rig_agent::tool::ToolSet;
use rig_agent::{Agent, AgentBuilder};
use rig_core::completion::{AssistantContent, FinishReason, Message, Usage};
use rig_core::message::{ToolCall, ToolFunction, ToolName};
use rig_core::operation::Finish;
use rig_core::streaming::{Item, StreamEvent};
use rig_core::structured_output::OUTPUT_TOOL_NAME;
use rig_core::tool::ToolContext;
use rig_durable::{
    AppendFault, DurableAgent, DurableOptions, Event, FailureKind, MemoryStorage, Progress,
    RunError, RunId, RunInput,
};
use serde_json::{Value, json};

/// What one drive of a script gave.
#[derive(Debug, PartialEq)]
struct Drive {
    /// The answer as JSON, or the failure.
    outcome: Result<Value, Failure>,
    /// `PromptResponse::output_tool_calls`, compared for unary drives only: Rig's
    /// streamed final response always reports 0.
    output_tool_calls: Option<usize>,
    /// Every request the model received, as JSON.
    requests: Vec<Value>,
    /// Every tool call, in order.
    tools: Vec<(&'static str, Value)>,
    /// The streamed reply items shown to the consumer.
    items: Vec<Item<StreamEvent>>,
}

/// A failed run: its message, and the history Rig gives with `MaxTurns` and `Cancelled`.
#[derive(Debug, PartialEq)]
struct Failure {
    message: String,
    history: Option<Value>,
}

impl Failure {
    fn of_rig(error: &PromptError) -> Self {
        let history = match error {
            PromptError::MaxTurns { chat_history, .. }
            | PromptError::Cancelled { chat_history, .. } => {
                Some(serde_json::to_value(chat_history).unwrap())
            }
            _ => None,
        };
        Self {
            message: error.to_string(),
            history,
        }
    }

    fn of_durable(error: RunError) -> Self {
        let RunError::Failed(failure) = error else {
            panic!("a host error: {error}")
        };
        let history = matches!(failure.kind, FailureKind::MaxTurns | FailureKind::Cancelled)
            .then(|| serde_json::to_value(&failure.history).unwrap());
        Self {
            message: failure.message,
            history,
        }
    }
}

/// A scripted model and an agent over it.
struct Script {
    name: &'static str,
    model: fn() -> MockCompletionModel,
    agent: fn(MockCompletionModel, &Probe) -> Agent,
    input: fn() -> RunInput,
}

fn requests(model: &MockCompletionModel) -> Vec<Value> {
    model
        .requests()
        .iter()
        .map(|request| serde_json::to_value(request).unwrap())
        .collect()
}

fn tools(probe: &Probe) -> Vec<(&'static str, Value)> {
    probe
        .seen()
        .into_iter()
        .map(|seen| (seen.tool, seen.args))
        .collect()
}

fn answer(response: &PromptResponse) -> Value {
    serde_json::to_value(response).unwrap()
}

async fn rig_unary(script: &Script) -> Drive {
    let (model, probe) = ((script.model)(), Probe::default());
    let agent = (script.agent)(model.clone(), &probe);
    let input = (script.input)();
    let result = agent.prompt(input.prompt).history(input.history).await;
    Drive {
        output_tool_calls: result.as_ref().ok().map(PromptResponse::output_tool_calls),
        outcome: result.as_ref().map(answer).map_err(Failure::of_rig),
        requests: requests(&model),
        tools: tools(&probe),
        items: Vec::new(),
    }
}

async fn durable_unary(script: &Script) -> (Drive, MemoryStorage) {
    let (model, probe, storage) = ((script.model)(), Probe::default(), MemoryStorage::new());
    let agent = DurableAgent::new(
        (script.agent)(model.clone(), &probe),
        storage.clone(),
        DurableOptions::default(),
    )
    .unwrap();
    let result = agent
        .start(run_id(), (script.input)(), ToolContext::new())
        .await;
    let drive = Drive {
        output_tool_calls: result.as_ref().ok().map(PromptResponse::output_tool_calls),
        outcome: match result {
            Ok(response) => Ok(answer(&response)),
            Err(error) => Err(Failure::of_durable(error)),
        },
        requests: requests(&model),
        tools: tools(&probe),
        items: Vec::new(),
    };
    (drive, storage)
}

async fn rig_streamed(script: &Script) -> Drive {
    let (model, probe) = ((script.model)(), Probe::default());
    let agent = (script.agent)(model.clone(), &probe);
    let input = (script.input)();
    let mut stream = agent.prompt(input.prompt).history(input.history).stream();
    let mut items = Vec::new();
    let mut outcome = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(MultiTurnStreamItem::StreamAssistantItem(item)) => items.push(item),
            Ok(MultiTurnStreamItem::FinalResponse(response)) => {
                outcome = Some(Ok(answer(&response)))
            }
            Ok(_) => {}
            Err(error) => outcome = Some(Err(Failure::of_rig(&error))),
        }
    }
    Drive {
        outcome: outcome.expect("Rig's stream ended without an outcome"),
        output_tool_calls: None,
        requests: requests(&model),
        tools: tools(&probe),
        items,
    }
}

async fn durable_streamed(script: &Script) -> (Drive, MemoryStorage) {
    let (model, probe, storage) = ((script.model)(), Probe::default(), MemoryStorage::new());
    let agent = DurableAgent::new(
        (script.agent)(model.clone(), &probe),
        storage.clone(),
        DurableOptions::default(),
    )
    .unwrap();
    let mut stream = agent.stream(run_id(), (script.input)(), ToolContext::new());
    let mut items = Vec::new();
    let mut outcome = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(Progress::Provisional(item)) => items.push(item),
            Ok(Progress::Done(response)) => outcome = Some(Ok(answer(&response))),
            Ok(_) => {}
            Err(error) => outcome = Some(Err(Failure::of_durable(error))),
        }
    }
    let drive = Drive {
        outcome: outcome.expect("the durable stream ended without an outcome"),
        output_tool_calls: None,
        requests: requests(&model),
        tools: tools(&probe),
        items,
    };
    (drive, storage)
}

fn run_id() -> RunId {
    RunId::new("d").unwrap()
}

/// Drives `script` unary both ways and compares, then replays rig-durable's run whole.
/// Returns rig-durable's storage.
fn unary(script: &Script) -> (Drive, MemoryStorage) {
    block_on(async {
        let rig = rig_unary(script).await;
        let (durable, storage) = durable_unary(script).await;
        assert_eq!(rig, durable, "unary script `{}`", script.name);
        replayed(script, false, &durable, &storage).await;
        (durable, storage)
    })
}

/// Drives `script` streamed both ways and compares, then replays rig-durable's run
/// whole. Returns rig-durable's storage.
fn streamed(script: &Script) -> (Drive, MemoryStorage) {
    block_on(async {
        let rig = rig_streamed(script).await;
        let (durable, storage) = durable_streamed(script).await;
        assert_eq!(rig, durable, "streamed script `{}`", script.name);
        replayed(script, true, &durable, &storage).await;
        (durable, storage)
    })
}

/// Drives `script` again with the run's last append failing before it commits, then
/// resumes it with another `DurableAgent` value: every step is replayed from the log,
/// and the run ends as the unbroken one did (`unbroken`, whose events are in
/// `storage`), with no request sent and no tool run again.
///
/// A run whose last append also closes an open model call, with `RunFinished`, would
/// send that call again; the kill tests cover it.
async fn replayed(script: &Script, streamed: bool, unbroken: &Drive, storage: &MemoryStorage) {
    let stored = common::events(storage, &run_id()).await;
    if matches!(stored[stored.len() - 2], Event::ModelCallInterrupted(_)) {
        return;
    }
    let (model, probe, cut) = ((script.model)(), Probe::default(), MemoryStorage::new());
    cut.fail_append(storage.appends(), AppendFault::BeforeCommit);
    let take = |cut: &MemoryStorage| {
        DurableAgent::new(
            (script.agent)(model.clone(), &probe),
            cut.clone(),
            DurableOptions::default(),
        )
        .unwrap()
    };
    let agent = take(&cut);
    let first = if streamed {
        let progress: Vec<_> = agent
            .stream(run_id(), (script.input)(), ToolContext::new())
            .collect()
            .await;
        progress.into_iter().find_map(Result::err)
    } else {
        agent
            .start(run_id(), (script.input)(), ToolContext::new())
            .await
            .err()
    };
    assert!(
        matches!(first, Some(RunError::Storage(_))),
        "script `{}`: {first:?}",
        script.name
    );
    let (requests, tools) = (model.request_count(), probe.seen().len());
    let agent = take(&cut);
    let outcome = if streamed {
        let mut outcome = None;
        let mut progress = agent.resume_stream(run_id(), ToolContext::new());
        while let Some(item) = progress.next().await {
            match item {
                Ok(Progress::Done(response)) => outcome = Some(Ok(answer(&response))),
                Ok(_) => {}
                Err(error) => outcome = Some(Err(Failure::of_durable(error))),
            }
        }
        outcome.unwrap()
    } else {
        match agent.resume(&run_id(), ToolContext::new()).await {
            Ok(response) => Ok(answer(&response)),
            Err(error) => Err(Failure::of_durable(error)),
        }
    };
    assert_eq!(
        outcome, unbroken.outcome,
        "script `{}` replayed",
        script.name
    );
    assert_eq!(
        (model.request_count(), probe.seen().len()),
        (requests, tools),
        "script `{}` replayed: a request or a tool call again",
        script.name
    );
    let resumed = common::events(&cut, &run_id()).await;
    assert_eq!(
        kinds(&resumed),
        [
            &kinds(&stored)[..stored.len() - 1],
            &["run_resumed", "run_finished"]
        ]
        .concat(),
        "script `{}` replayed",
        script.name
    );
}

fn prompt() -> RunInput {
    RunInput::new(PROMPT)
}

fn tool_agent(model: MockCompletionModel, probe: &Probe) -> Agent {
    section8_agent(model, probe)
}

fn text_turns() -> MockCompletionModel {
    MockCompletionModel::from_turns([MockTurn::text(ANSWER)])
}

fn text_stream() -> MockCompletionModel {
    MockCompletionModel::from_stream_turns([vec![
        MockStreamEvent::text("I added "),
        MockStreamEvent::reasoning("thinking"),
        MockStreamEvent::text("a link."),
        MockStreamEvent::final_response({
            let mut usage = Usage::default();
            usage.input_tokens = Some(12);
            usage.output_tokens = Some(5);
            usage
        }),
    ]])
}

#[test]
fn section_8() {
    let script = Script {
        name: "section 8",
        model: section8_model,
        agent: tool_agent,
        input: prompt,
    };
    let (drive, _) = unary(&script);
    assert!(drive.outcome.is_ok());
    assert_eq!(drive.tools.len(), 2);
    let script = Script {
        model: section8_stream_model,
        ..script
    };
    let (drive, _) = streamed(&script);
    assert!(!drive.items.is_empty());
}

#[test]
fn text_only() {
    unary(&Script {
        name: "text only",
        model: text_turns,
        agent: tool_agent,
        input: prompt,
    });
    streamed(&Script {
        name: "text only",
        model: text_stream,
        agent: tool_agent,
        input: prompt,
    });
}

#[test]
fn with_history() {
    fn input() -> RunInput {
        RunInput::new("And now?").with_history([
            Message::user("Hi"),
            Message::assistant("Hello, how can I help?"),
        ])
    }
    unary(&Script {
        name: "with history",
        model: section8_model,
        agent: tool_agent,
        input,
    });
    streamed(&Script {
        name: "with history",
        model: section8_stream_model,
        agent: tool_agent,
        input,
    });
}

#[test]
fn malformed_arguments() {
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([AssistantContent::ToolCall(ToolCall::from_wire(
                "call-1",
                ToolFunction::parse(ToolName::new("search_notes").unwrap(), "{\"query\": "),
            ))]),
            MockTurn::text(ANSWER),
        ])
    }
    fn stream() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([
            vec![
                MockStreamEvent::tool_call_name_delta("call-1", "search_notes"),
                MockStreamEvent::tool_call_arguments_delta("call-1", "{\"query\": "),
                MockStreamEvent::tool_call_end("call-1"),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::text(ANSWER),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ])
    }
    let (drive, _) = unary(&Script {
        name: "malformed arguments",
        model: turns,
        agent: tool_agent,
        input: prompt,
    });
    assert!(drive.tools.is_empty(), "a malformed call never runs");
    streamed(&Script {
        name: "malformed arguments",
        model: stream,
        agent: tool_agent,
        input: prompt,
    });
}

#[test]
fn a_tool_that_fails() {
    fn agent(model: MockCompletionModel, _probe: &Probe) -> Agent {
        AgentBuilder::new(model)
            .tool(Broken)
            .default_max_turns(2)
            .build()
    }
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([call("call-1", "broken", json!({}))]),
            MockTurn::text("It failed."),
        ])
    }
    let (drive, _) = unary(&Script {
        name: "a tool that fails",
        model: turns,
        agent,
        input: prompt,
    });
    let turn_2 = drive.requests[1].to_string();
    assert!(turn_2.contains("the disk is full"), "{turn_2}");
}

#[test]
fn a_streamed_reply_cut_off_at_the_output_limit() {
    fn cut(name: &'static str) -> Vec<MockStreamEvent> {
        vec![
            MockStreamEvent::tool_call_name_delta("call-1", name),
            MockStreamEvent::tool_call_arguments_delta("call-1", "{\"query\": \"Lis"),
            MockStreamEvent::FinalResponse(Finish {
                reason: Some(FinishReason::Length),
                ..mock_final(Usage::default())
            }),
        ]
    }
    fn then_text() -> Vec<MockStreamEvent> {
        vec![
            MockStreamEvent::text("Shorter, then."),
            MockStreamEvent::final_response_with_default_usage(),
        ]
    }
    fn allowed() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([cut("search_notes"), then_text()])
    }
    // A garbled name is an invalid call, kept as cut off by the read-ahead.
    fn garbled() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([cut("search_no"), then_text()])
    }
    for (name, model) in [
        (
            "cut off in an allowed call",
            allowed as fn() -> MockCompletionModel,
        ),
        ("cut off in a garbled call", garbled),
    ] {
        let (drive, storage) = streamed(&Script {
            name,
            model,
            agent: tool_agent,
            input: prompt,
        });
        assert!(drive.outcome.is_ok(), "{name}: {:?}", drive.outcome);
        assert!(drive.tools.is_empty(), "{name}: a cut-off call never runs");
        let events = block_on(common::events(&storage, &run_id()));
        let Event::ModelCallFinished(finished) = &events[2] else {
            panic!("{name}: {:?}", kinds(&events))
        };
        let rig_durable::ModelOutcome::Streamed(answer) = &finished.outcome else {
            panic!("{name}: not streamed")
        };
        assert_eq!(answer.turn.cut_off, [0], "{name}");
    }
}

fn city_schema() -> rig_core::schemars::Schema {
    serde_json::from_value(json!({
        "type": "object",
        "properties": {"city": {"type": "string"}},
        "required": ["city"]
    }))
    .unwrap()
}

#[test]
fn output_schema() {
    fn agent(model: MockCompletionModel, _probe: &Probe) -> Agent {
        AgentBuilder::new(model)
            .output_schema_raw(city_schema())
            .build()
    }
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([MockTurn::text(r#"{"city": "Lisbon"}"#)])
    }
    fn stream() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::text(r#"{"city": "#),
            MockStreamEvent::text(r#""Lisbon"}"#),
            MockStreamEvent::final_response_with_default_usage(),
        ]])
    }
    let script = Script {
        name: "output schema",
        model: turns,
        agent,
        input: prompt,
    };
    unary(&script);
    streamed(&Script {
        model: stream,
        ..script
    });
}

#[test]
fn output_tool() {
    fn agent(model: MockCompletionModel, probe: &Probe) -> Agent {
        AgentBuilder::new(model)
            .tool(SearchNotes(probe.clone()))
            .output_schema_raw(city_schema())
            .output_mode(OutputMode::Tool)
            .default_max_turns(3)
            .build()
    }
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([call("call-1", "search_notes", search_args())]),
            MockTurn::from_contents([call("call-2", OUTPUT_TOOL_NAME, json!({"city": "Lisbon"}))]),
        ])
    }
    let (drive, _) = unary(&Script {
        name: "output tool",
        model: turns,
        agent,
        input: prompt,
    });
    assert_eq!(drive.output_tool_calls, Some(1));
}

#[test]
fn max_turns() {
    fn agent(model: MockCompletionModel, probe: &Probe) -> Agent {
        AgentBuilder::new(model)
            .tool(SearchNotes(probe.clone()))
            .tool(AppendToNote(probe.clone()))
            .default_max_turns(1)
            .build()
    }
    let script = Script {
        name: "max turns",
        model: section8_model,
        agent,
        input: prompt,
    };
    let (drive, storage) = unary(&script);
    let failure = drive.outcome.unwrap_err();
    assert!(failure.history.is_some());
    let events = block_on(common::events(&storage, &run_id()));
    let Some(Event::RunFinished(finished)) = events.last() else {
        panic!("{:?}", kinds(&events))
    };
    assert_eq!(
        finished.outcome.as_ref().unwrap_err().kind,
        FailureKind::MaxTurns
    );
    streamed(&Script {
        model: section8_stream_model,
        ..script
    });
}

#[test]
fn retrieved_tools_with_a_prompt_that_has_no_text() {
    // Turn 2's prompt holds only tool results, so the retrieval searches with the
    // latest history text, Rig's `retrieval_query`; without it, `append_to_note`
    // would not be offered on turn 2.
    fn agent(model: MockCompletionModel, probe: &Probe) -> Agent {
        AgentBuilder::new(model)
            .tool(SearchNotes(probe.clone()))
            .retrieved_tools(
                1,
                MockToolIndex::new(["append_to_note"]),
                ToolSet::from_tools(vec![AppendToNote(probe.clone())]),
            )
            .default_max_turns(3)
            .build()
    }
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([call("call-1", "search_notes", search_args())]),
            MockTurn::from_contents([call("call-2", "append_to_note", append_args())]),
            MockTurn::text(ANSWER),
        ])
    }
    let (drive, _) = unary(&Script {
        name: "retrieved tools",
        model: turns,
        agent,
        input: prompt,
    });
    assert_eq!(drive.tools.len(), 2);
    let turn_2 = &drive.requests[1]["tools"];
    assert!(turn_2.to_string().contains("append_to_note"), "{turn_2}");
}

#[test]
fn an_unknown_tool_under_the_default_policy() {
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([MockTurn::from_contents([call(
            "call-1",
            "delete_everything",
            json!({}),
        )])])
    }
    fn stream() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::text("Sure. "),
            MockStreamEvent::tool_call("call-1", "delete_everything", json!({})),
            MockStreamEvent::final_response_with_default_usage(),
        ]])
    }
    let script = Script {
        name: "unknown tool",
        model: turns,
        agent: tool_agent,
        input: prompt,
    };
    let (drive, storage) = unary(&script);
    assert!(drive.outcome.is_err());
    let events = block_on(common::events(&storage, &run_id()));
    assert_eq!(
        kinds(&events),
        [
            "run_started",
            "model_call_started",
            "model_call_finished",
            "run_finished"
        ]
    );

    // Streamed, the call fails the run mid-stream, before the model call has an
    // outcome: `finish` closes it, in the transaction of `RunFinished`.
    let (drive, storage) = streamed(&Script {
        model: stream,
        ..script
    });
    assert!(drive.outcome.is_err());
    let stored = block_on(common::events(&storage, &run_id()));
    assert_eq!(
        kinds(&stored),
        [
            "run_started",
            "model_call_started",
            "model_call_interrupted",
            "run_finished"
        ]
    );
    assert_eq!(storage.appends(), 3);
    let Some(Event::RunFinished(finished)) = stored.last() else {
        unreachable!()
    };
    assert_eq!(
        finished.outcome.as_ref().unwrap_err().kind,
        FailureKind::InvalidToolCall
    );
}
