//! Unit tests of the driver, through `DurableAgent`: differentials against Rig for the
//! settings that only a run's spec carries, which `AgentBuilder` cannot give an agent
//! (design note, section 2.2). `drive_new` and `stream_new` record the spec they are
//! given, as `start` and `stream` record the agent's.

use std::future::IntoFuture;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use futures::executor::block_on;
use rig_agent::agent::{AgentRunner, MultiTurnStreamItem};
use rig_agent::extractor::ExtractorBuilder;
use rig_agent::run::{OutputMode, UnhandledInvalidToolCall};
use rig_agent::test_utils::{MockCompletionModel, MockStreamEvent, MockTurn};
use rig_agent::{Agent, AgentBuilder};
use rig_core::completion::{AssistantContent, ProviderCapabilities};
use rig_core::message::{ToolCall, ToolChoice, ToolFunction, ToolName};
use rig_core::schemars::JsonSchema;
use rig_core::streaming::{Item, StreamEvent};
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_core::wire::Capabilities;
use serde::Deserialize;
use serde_json::{Value, json};

use super::*;
use crate::memory::MemoryStorage;

const PROMPT: &str = "Find my notes on Lisbon";

/// The arguments of every `search_notes` call, in order. Clones share them.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Value>>>);

impl Calls {
    fn all(&self) -> Vec<Value> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Clone)]
struct SearchNotes(Calls);

impl Tool for SearchNotes {
    const NAME: &'static str = "search_notes";
    type Args = Value;
    type Output = Vec<String>;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Search the notes".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        args: Value,
    ) -> Result<Vec<String>, ToolExecutionError> {
        self.0.0.lock().unwrap().push(args);
        Ok(vec!["Lisbon trip".into()])
    }
}

fn agent(model: MockCompletionModel, calls: &Calls) -> Agent {
    AgentBuilder::new(model)
        .tool(SearchNotes(calls.clone()))
        .default_max_turns(3)
        .build()
}

fn call(id: &str, name: &str, args: Value) -> AssistantContent {
    AssistantContent::ToolCall(ToolCall::from_wire(
        id,
        ToolFunction::new(ToolName::new(name).unwrap(), args),
    ))
}

fn malformed(id: &str) -> AssistantContent {
    AssistantContent::ToolCall(ToolCall::from_wire(
        id,
        ToolFunction::parse(ToolName::new("search_notes").unwrap(), "{\"query\": "),
    ))
}

fn requests(model: &MockCompletionModel) -> Vec<Value> {
    model
        .requests()
        .iter()
        .map(|request| serde_json::to_value(request).unwrap())
        .collect()
}

fn run_id() -> RunId {
    RunId::new("u").unwrap()
}

/// A per-run setting of Rig's prompt request, and the same setting in a spec.
#[derive(Clone, Copy, Debug)]
enum Setting {
    /// `unhandled_invalid_tool_call(Ignore)`.
    Ignore,
    /// `max_consecutive_malformed_tool_calls(n)`.
    MalformedLimit(usize),
}

impl Setting {
    fn runner(self, runner: AgentRunner) -> AgentRunner {
        match self {
            Self::Ignore => runner.unhandled_invalid_tool_call(UnhandledInvalidToolCall::Ignore),
            Self::MalformedLimit(n) => runner.max_consecutive_malformed_tool_calls(n),
        }
    }

    fn spec(self, spec: &mut RunSpec) {
        match self {
            Self::Ignore => spec.unhandled_invalid_tool_call = UnhandledInvalidToolCall::Ignore,
            Self::MalformedLimit(n) => spec.max_consecutive_malformed_tool_calls = Some(n),
        }
    }
}

/// What one drive gave: the answer as JSON or the failure's message, the model's
/// requests, the tool calls, and the streamed items.
#[derive(Debug, PartialEq)]
struct Drive {
    outcome: Result<Value, String>,
    requests: Vec<Value>,
    calls: Vec<Value>,
    items: Vec<Item<StreamEvent>>,
}

fn durable_outcome(result: Result<PromptResponse, RunError>) -> Result<Value, String> {
    match result {
        Ok(response) => Ok(serde_json::to_value(&response).unwrap()),
        Err(RunError::Failed(failure)) => Err(failure.message),
        Err(error) => panic!("a host error: {error}"),
    }
}

async fn rig_drive(model: fn() -> MockCompletionModel, setting: Setting, streamed: bool) -> Drive {
    let (model, calls) = (model(), Calls::default());
    let agent = agent(model.clone(), &calls);
    let runner = setting.runner(agent.prompt(PROMPT));
    let mut items = Vec::new();
    let outcome = if streamed {
        let mut stream = runner.stream();
        let mut outcome = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(MultiTurnStreamItem::StreamAssistantItem(item)) => items.push(item),
                Ok(MultiTurnStreamItem::FinalResponse(response)) => {
                    outcome = Some(Ok(serde_json::to_value(&response).unwrap()));
                }
                Ok(_) => {}
                Err(error) => outcome = Some(Err(error.to_string())),
            }
        }
        outcome.expect("Rig's stream ended without an outcome")
    } else {
        runner
            .await
            .map(|response| serde_json::to_value(&response).unwrap())
            .map_err(|error| error.to_string())
    };
    Drive {
        outcome,
        requests: requests(&model),
        calls: calls.all(),
        items,
    }
}

async fn durable_drive(
    model: fn() -> MockCompletionModel,
    setting: Setting,
    streamed: bool,
) -> (Drive, MemoryStorage) {
    let (model, calls, storage) = (model(), Calls::default(), MemoryStorage::new());
    let durable = DurableAgent::new(
        agent(model.clone(), &calls),
        storage.clone(),
        DurableOptions::default(),
    )
    .unwrap();
    let mut spec = durable.agent().run_spec();
    setting.spec(&mut spec);
    let mut items = Vec::new();
    let outcome = if streamed {
        let mut stream =
            durable.stream_new(run_id(), RunInput::new(PROMPT), ToolContext::new(), spec);
        let mut outcome = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(Progress::Provisional(item)) => items.push(item),
                Ok(Progress::Done(response)) => outcome = Some(Ok(response)),
                Ok(_) => {}
                Err(error) => outcome = Some(Err(error)),
            }
        }
        durable_outcome(outcome.expect("the durable stream ended without an outcome"))
    } else {
        durable_outcome(
            durable
                .drive_new(
                    run_id(),
                    RunInput::new(PROMPT),
                    ToolContext::new(),
                    spec,
                    None,
                )
                .await,
        )
    };
    let drive = Drive {
        outcome,
        requests: requests(&model),
        calls: calls.all(),
        items,
    };
    (drive, storage)
}

/// Drives `model` with `setting` both ways, unary or streamed, and compares.
fn compare(model: fn() -> MockCompletionModel, setting: Setting, streamed: bool) -> Drive {
    block_on(async {
        let rig = rig_drive(model, setting, streamed).await;
        let (durable, storage) = durable_drive(model, setting, streamed).await;
        assert_eq!(rig, durable, "{setting:?}, streamed: {streamed}");
        // The setting is recorded, so a resumed run keeps it.
        let stored = storage.load(&run_id(), Seq::ZERO).await.unwrap();
        let Event::RunStarted(started) = stored[0].decode().unwrap() else {
            panic!("the first event is not `RunStarted`")
        };
        match setting {
            Setting::Ignore => assert!(matches!(
                started.spec.unhandled_invalid_tool_call,
                UnhandledInvalidToolCall::Ignore
            )),
            Setting::MalformedLimit(n) => {
                assert_eq!(started.spec.max_consecutive_malformed_tool_calls, Some(n))
            }
        }
        durable
    })
}

#[test]
fn an_unknown_tool_under_ignore_matches_rig() {
    // Turn 1 holds text, a call to a tool the agent does not have, and a valid call.
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([
                AssistantContent::text("Let me look."),
                call("call-1", "delete_everything", json!({})),
                call("call-2", "search_notes", json!({"query": "Lisbon"})),
            ]),
            MockTurn::text("You have a note called Lisbon trip."),
        ])
    }
    fn stream() -> MockCompletionModel {
        MockCompletionModel::from_stream_turns([
            vec![
                MockStreamEvent::text("Let me look. "),
                MockStreamEvent::tool_call("call-1", "delete_everything", json!({})),
                MockStreamEvent::tool_call("call-2", "search_notes", json!({"query": "Lisbon"})),
                MockStreamEvent::final_response_with_default_usage(),
            ],
            vec![
                MockStreamEvent::text("You have a note called Lisbon trip."),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ])
    }
    for (model, streamed) in [
        (turns as fn() -> MockCompletionModel, false),
        (stream, true),
    ] {
        let drive = compare(model, Setting::Ignore, streamed);
        assert!(drive.outcome.is_ok(), "{:?}", drive.outcome);
        assert_eq!(drive.calls, [json!({"query": "Lisbon"})]);
        assert_eq!(drive.requests.len(), 2);
    }
}

#[test]
fn a_malformed_call_limit_matches_rig() {
    fn turns() -> MockCompletionModel {
        MockCompletionModel::from_turns([
            MockTurn::from_contents([malformed("call-1")]),
            MockTurn::from_contents([malformed("call-2")]),
            MockTurn::text("Sorry."),
        ])
    }
    fn stream() -> MockCompletionModel {
        let malformed = |id: &str| {
            vec![
                MockStreamEvent::tool_call_name_delta(id, "search_notes"),
                MockStreamEvent::tool_call_arguments_delta(id, "{\"query\": "),
                MockStreamEvent::tool_call_end(id),
                MockStreamEvent::final_response_with_default_usage(),
            ]
        };
        MockCompletionModel::from_stream_turns([
            malformed("call-1"),
            malformed("call-2"),
            vec![
                MockStreamEvent::text("Sorry."),
                MockStreamEvent::final_response_with_default_usage(),
            ],
        ])
    }
    for (model, streamed) in [
        (turns as fn() -> MockCompletionModel, false),
        (stream, true),
    ] {
        // With a limit of 1 the second malformed call in a row ends the run; with the
        // default the model gets a third turn and answers.
        let limited = compare(model, Setting::MalformedLimit(1), streamed);
        let roomy = compare(model, Setting::MalformedLimit(5), streamed);
        assert!(limited.outcome.is_err(), "{:?}", limited.outcome);
        assert!(roomy.outcome.is_ok(), "{:?}", roomy.outcome);
        assert!(limited.calls.is_empty() && roomy.calls.is_empty());
    }
}

/// The data the extractor extracts.
#[derive(Debug, Deserialize, JsonSchema)]
#[schemars(crate = "rig_core::schemars")]
struct City {
    city: String,
}

/// The preamble `ExtractorBuilder` gives its agent, byte for byte.
const EXTRACTOR_PREAMBLE: &str = "You are an AI assistant whose purpose is to extract structured data from the provided text.\n\
    You will have access to a `submit` function that defines the structure of the data to extract from the provided text.\n\
    Use the `submit` function to submit the structured data.\n\
    Be sure to fill out every field and ALWAYS CALL THE `submit` function, even with default values!!!.\n                ";

/// A model that answers `reply` and reports the two capabilities `unforce_output_tool`
/// reads.
fn capable(reply: &MockTurn, rejects_forced: bool, native: bool) -> MockCompletionModel {
    let mut model = MockCompletionModel::from_turns([reply.clone()]);
    model.wire = model
        .wire
        .clone()
        .with_capabilities(Capabilities::completion(
            ProviderCapabilities::new()
                .with_forced_tool_choice_rejected(rejects_forced)
                .with_native_output_tool_composition(native),
        ));
    model
}

/// Rig's extractor and a durable run with the extractor's spec send the same requests,
/// and both read the same city from the reply.
fn extract_both_ways(reply: MockTurn, rejects_forced: bool, native: bool) -> Vec<Value> {
    let model = capable(&reply, rejects_forced, native);
    let extractor = ExtractorBuilder::<City>::new(model.clone()).build();
    let extracted = block_on(extractor.extract(PROMPT).into_future())
        .unwrap()
        .output;
    let rig = requests(&model);

    let model = capable(&reply, rejects_forced, native);
    let durable = DurableAgent::new(
        AgentBuilder::new(model.clone())
            .preamble(EXTRACTOR_PREAMBLE)
            .output_schema::<City>()
            .tool_choice(ToolChoice::Required)
            .output_mode(OutputMode::Tool)
            .build(),
        MemoryStorage::new(),
        DurableOptions::default(),
    )
    .unwrap();
    // What `Extractor::extract` sets on its run.
    let mut spec = durable.agent().run_spec();
    spec.max_turns = Some(1);
    spec.output_tool_name = Some("submit".into());
    spec.output_tool_description =
        Some("Submit the structured data you extracted from the provided text.".into());
    spec.augment_output_preamble = false;
    spec.unhandled_invalid_tool_call = UnhandledInvalidToolCall::Ignore;
    let response = block_on(durable.drive_new(
        run_id(),
        RunInput::new(PROMPT),
        ToolContext::new(),
        spec,
        None,
    ))
    .unwrap();
    let city: City = serde_json::from_str(&response.output()).unwrap();

    assert_eq!(rig, requests(&model));
    assert_eq!(
        (extracted.city.as_str(), city.city.as_str()),
        ("Lisbon", "Lisbon")
    );
    rig
}

fn submit() -> MockTurn {
    MockTurn::from_contents([call("call-1", "submit", json!({"city": "Lisbon"}))])
}

#[test]
fn the_output_tool_is_unforced_as_rig_unforces_it() {
    // A model that composes native output with tools: native output, no output tool.
    let native = extract_both_ways(MockTurn::text(r#"{"city": "Lisbon"}"#), true, true);
    assert_eq!(native[0]["tool_choice"], Value::Null);
    assert!(
        native[0]
            .to_string()
            .contains("Reply with only the JSON object")
    );

    // One that does not: the output tool, at `auto`.
    let auto = extract_both_ways(submit(), true, false);
    assert_eq!(auto[0]["tool_choice"], Value::Null);
    assert!(auto[0].to_string().contains("Call the `submit` tool"));

    // A model that takes a forced choice keeps it.
    let forced = extract_both_ways(submit(), false, false);
    assert_ne!(forced[0]["tool_choice"], Value::Null);
}
