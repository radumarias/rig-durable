//! MCP tools in durable runs (row D-13, design note, section 28): a run whose tools are
//! an MCP server's, reached through `rig-rmcp` over an in-memory transport, is killed at
//! every append, as in the kill tests, and resumed by a new process on a new
//! connection to the same server. No call reaches the server twice unless the host
//! trusts the server's hints, and then only under the same idempotency key.

#![cfg(all(feature = "mcp", not(target_arch = "wasm32")))]

mod common;

use std::sync::{Arc, Mutex};

use common::world::{NOT_CONFIRMED, Responder, Shape};
use common::*;
use rig_agent::test_utils::MockScript;
use rig_agent::{Agent, AgentBuilder};
use rig_core::driver::Model;
use rig_core::tool::{DynamicTool, ToolContext};
use rig_durable::mcp::rig_rmcp::rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorData,
    Implementation, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
    Tool, ToolAnnotations,
};
use rig_durable::mcp::rig_rmcp::rmcp::service::RequestContext;
use rig_durable::mcp::rig_rmcp::rmcp::{RoleServer, ServerHandler, ServiceExt};
use rig_durable::mcp::rig_rmcp::{McpClientHandler, McpConnection};
use rig_durable::mcp::{self, FENCING_TOKEN_META, Hints, IDEMPOTENCY_KEY_META, ToolSink};
use rig_durable::{
    AppendFault, DurableAgent, DurableOptions, Event, MemoryStorage, RunError, RunId, RunInput,
    ToolOutcome, ToolReplay,
};
use serde_json::{Value, json};

const FAULTS: [AppendFault; 2] = [AppendFault::BeforeCommit, AppendFault::AfterCommit];

/// One call that reached the server: the tool's name, its arguments and the request's
/// `_meta`.
#[derive(Clone, Debug)]
struct Call {
    tool: String,
    args: Value,
    meta: Value,
}

/// An MCP server with section 8's tools: `search_notes`, which says it only reads, and
/// `append_to_note`, which says nothing. Clones share the calls it served, so that each
/// connection's server is the same server.
#[derive(Clone, Default)]
struct NotesServer {
    calls: Arc<Mutex<Vec<Call>>>,
}

impl NotesServer {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    fn count(&self, tool: &str) -> usize {
        self.calls().iter().filter(|call| call.tool == tool).count()
    }

    /// A new client connection to this server, over an in-memory duplex.
    async fn connect(&self) -> McpConnection {
        // The server's task ends with the connection.
        let (client, _server) = self.transport();
        McpConnection::new(
            rig_durable::mcp::rig_rmcp::client_config("rig-durable-test", "1.0")
                .serve(client)
                .await
                .unwrap(),
        )
    }

    /// The client's and the server's ends of a new connection, the server served.
    fn transport(&self) -> (Duplex, ServerTask) {
        let (client_to_server, server_from_client) = tokio::io::duplex(1 << 16);
        let (server_to_client, client_from_server) = tokio::io::duplex(1 << 16);
        let server = self.clone();
        let task = tokio::spawn(async move {
            if let Ok(running) = server.serve((server_from_client, server_to_client)).await {
                let _ = running.waiting().await;
            }
        });
        ((client_from_server, client_to_server), task)
    }
}

type Duplex = (tokio::io::DuplexStream, tokio::io::DuplexStream);
type ServerTask = tokio::task::JoinHandle<()>;

fn schema(value: Value) -> Arc<serde_json::Map<String, Value>> {
    match value {
        Value::Object(map) => Arc::new(map),
        _ => unreachable!(),
    }
}

impl ServerHandler for NotesServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("notes", "1.0"))
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![
            Tool::new(
                "search_notes",
                "Search the notes",
                schema(json!({
                    "type": "object",
                    "properties": {"query": {"type": "string"}},
                    "required": ["query"]
                })),
            )
            .with_annotations(ToolAnnotations::new().read_only(true)),
            Tool::new(
                "append_to_note",
                "Append text to a note",
                schema(json!({
                    "type": "object",
                    "properties": {"note": {"type": "string"}, "text": {"type": "string"}},
                    "required": ["note", "text"]
                })),
            ),
        ]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.calls.lock().unwrap().push(Call {
            tool: request.name.to_string(),
            args: Value::Object(request.arguments.clone().unwrap_or_default()),
            meta: serde_json::to_value(&context.meta).unwrap(),
        });
        let text = match &*request.name {
            "search_notes" => "Lisbon trip\nLisbon food",
            _ => "ok",
        };
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into())
    }
}

fn run_id() -> RunId {
    RunId::new("mcp").unwrap()
}

/// A process's agent: section 8's model, and `tools`.
fn agent(responder: &Responder, tools: Vec<DynamicTool>) -> Agent {
    AgentBuilder::new(Model::new(MockScript::default(), responder.clone()))
        .preamble("You keep the user's notes.")
        .dynamic_tools(tools)
        .default_max_turns(4)
        .build()
}

/// A process: a new connection to `server`, its tools with their hints as `hints` says,
/// over `storage`.
async fn process(
    server: &NotesServer,
    responder: &Responder,
    storage: &MemoryStorage,
    hints: Hints,
) -> DurableAgent<MemoryStorage> {
    let tools = server
        .connect()
        .await
        .tools()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| mcp::tool(tool, hints).unwrap())
        .collect();
    let options = DurableOptions::default().with_clock(TestClock::at(0));
    DurableAgent::new(agent(responder, tools), storage.clone(), options).unwrap()
}

/// What one killed and resumed run did.
struct Killed {
    server: NotesServer,
    events: Vec<Event>,
    output: String,
    /// What the run's log held when the first process was killed.
    at_kill: Vec<Event>,
}

/// Runs section 8 with `fault` at the `n`-th append, then resumes it in a new process.
/// With no fault, the unbroken run.
async fn killed(fault: Option<(u64, AppendFault)>, hints: Hints) -> Killed {
    let server = NotesServer::default();
    let responder = Responder::new(Shape::Section8, false);
    let storage = MemoryStorage::new();
    if let Some((n, fault)) = fault {
        storage.fail_append(n, fault);
    }
    let first = process(&server, &responder, &storage, hints).await;
    let started = first
        .start(run_id(), RunInput::new(PROMPT), ToolContext::new())
        .await;
    let at_kill = events(&storage, &run_id()).await;
    let output = match (fault, started) {
        (None, Ok(response)) => response.output().to_owned(),
        (Some(_), Err(RunError::Storage(_))) => {
            // The process is gone, and its connection with it.
            drop(first);
            let second = process(&server, &responder, &storage, hints).await;
            match second.resume(run_id(), ToolContext::new()).await {
                Ok(response) => response.output().to_owned(),
                // Killed before `RunStarted` was committed: started again.
                Err(RunError::NotFound) => second
                    .start(run_id(), RunInput::new(PROMPT), ToolContext::new())
                    .await
                    .unwrap()
                    .output()
                    .to_owned(),
                Err(error) => panic!("{fault:?}: the resume failed: {error}"),
            }
        }
        (fault, started) => panic!("{fault:?}: the first take ended with {started:?}"),
    };
    Killed {
        events: events(&storage, &run_id()).await,
        server,
        output,
        at_kill,
    }
}

/// The recorded intents of calls to `tool`.
fn intents<'a>(events: &'a [Event], tool: &str) -> Vec<&'a rig_durable::ToolCallStarted> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallStarted(started) if started.name == tool => Some(started),
            _ => None,
        })
        .collect()
}

/// Whether `events` hold a returned result of a call to `tool`.
fn finished(events: &[Event], tool: &str) -> bool {
    let Some(started) = intents(events, tool)
        .first()
        .map(|started| (started.turn, started.index))
    else {
        return false;
    };
    events.iter().any(|event| {
        matches!(event, Event::ToolCallFinished(done)
            if (done.turn, done.index) == started && matches!(done.outcome, ToolOutcome::Returned(_)))
    })
}

/// The answers the model was given for calls cut off, by tool.
fn interrupted<'a>(events: &'a [Event], tool: &str) -> Vec<&'a rig_durable::ToolCallInterrupted> {
    let Some(at) = intents(events, tool)
        .first()
        .map(|started| (started.turn, started.index))
    else {
        return Vec::new();
    };
    events
        .iter()
        .filter_map(|event| match event {
            Event::ToolCallInterrupted(cut) if (cut.turn, cut.index) == at => Some(cut),
            _ => None,
        })
        .collect()
}

/// The idempotency key in a call's `_meta`.
fn key(call: &Call) -> &str {
    call.meta[IDEMPOTENCY_KEY_META].as_str().unwrap()
}

/// The appends of an unbroken run, counted on a storage of its own.
async fn appends(hints: Hints) -> u64 {
    let storage = MemoryStorage::new();
    let server = NotesServer::default();
    let responder = Responder::new(Shape::Section8, false);
    process(&server, &responder, &storage, hints)
        .await
        .start(run_id(), RunInput::new(PROMPT), ToolContext::new())
        .await
        .unwrap();
    storage.appends()
}

#[tokio::test]
async fn an_unbroken_run_records_mcp_calls_as_unsafe_and_sends_their_keys() {
    let run = killed(None, Hints::Untrusted).await;
    assert_eq!(run.output, ANSWER);
    let calls = run.server.calls();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.tool.as_str())
            .collect::<Vec<_>>(),
        ["search_notes", "append_to_note"]
    );
    assert_eq!(calls[0].args, search_args());
    assert_eq!(calls[1].args, append_args());
    // Each request carries its call's key and token, as the tools' contexts do.
    let starts: Vec<_> = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::RunStarted(started) => Some(started.start.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(key(&calls[0]), format!("mcp/{}/1/0", starts[0]));
    assert_eq!(key(&calls[1]), format!("mcp/{}/1/1", starts[0]));
    assert_eq!(calls[1].meta[FENCING_TOKEN_META]["run"], json!("mcp"));
    assert!(calls[1].meta[FENCING_TOKEN_META]["epoch"].is_u64());
    // The server says `search_notes` only reads; untrusted, it is not safe to repeat.
    for tool in ["search_notes", "append_to_note"] {
        let started = intents(&run.events, tool);
        assert_eq!(started.len(), 1);
        assert_eq!(started[0].replay, ToolReplay::Unsafe, "{tool}");
    }
}

#[tokio::test]
async fn an_mcp_run_killed_at_any_append_resumes_without_calling_a_tool_twice() {
    let unbroken = killed(None, Hints::Untrusted).await;
    let appends = appends(Hints::Untrusted).await;
    assert!(appends >= 6, "{appends} appends");
    assert_eq!(unbroken.server.calls().len(), 2);

    // Kills after `append_to_note`'s result was recorded, and kills while it ran.
    let (mut after_result, mut told) = (0, 0);
    for n in 1..=appends {
        for fault in FAULTS {
            let run = killed(Some((n, fault)), Hints::Untrusted).await;
            let case = format!("{fault:?} at append {n}");
            for tool in ["search_notes", "append_to_note"] {
                assert!(run.server.count(tool) <= 1, "{case}: {tool} ran twice");
                // A call recorded is answered from the log, or reported cut off.
                if !intents(&run.events, tool).is_empty() {
                    assert!(
                        finished(&run.events, tool) || !interrupted(&run.events, tool).is_empty(),
                        "{case}: {tool} has no answer"
                    );
                }
            }
            let cut = ["search_notes", "append_to_note"]
                .iter()
                .any(|tool| !interrupted(&run.events, tool).is_empty());
            assert_eq!(
                run.output,
                if cut { NOT_CONFIRMED } else { ANSWER },
                "{case}"
            );
            if finished(&run.at_kill, "append_to_note") {
                // Killed after the call was recorded: it is not called again.
                after_result += 1;
                assert_eq!(run.server.count("append_to_note"), 1, "{case}");
                assert_eq!(run.output, ANSWER, "{case}");
            }
            told += usize::from(cut);
        }
    }
    assert!(after_result > 0 && told > 0, "{after_result} {told}");
}

#[tokio::test]
async fn an_unsafe_mcp_call_cut_off_before_its_result_is_recorded_is_reported_interrupted() {
    let mut found = 0;
    for n in 1..=appends(Hints::Untrusted).await {
        let run = killed(Some((n, AppendFault::BeforeCommit)), Hints::Untrusted).await;
        // The kill that lost `append_to_note`'s result: the server ran it, the log holds
        // only its intent.
        let ran_unrecorded = run.server.count("append_to_note") == 1
            && !intents(&run.at_kill, "append_to_note").is_empty()
            && !finished(&run.at_kill, "append_to_note");
        if !ran_unrecorded {
            continue;
        }
        found += 1;
        let cut = interrupted(&run.events, "append_to_note");
        assert_eq!(cut.len(), 1, "append {n}");
        let answer = cut[0].answer.as_ref().expect("answered, not run again");
        let text = serde_json::to_string(answer).unwrap();
        assert!(text.contains("may or may not have taken effect"), "{text}");
        assert!(!finished(&run.events, "append_to_note"));
        assert_eq!(run.server.count("append_to_note"), 1, "not called again");
        assert_eq!(run.output, NOT_CONFIRMED);
    }
    assert_eq!(found, 1);
}

#[tokio::test]
async fn trusted_hints_run_a_read_only_call_again_under_the_same_key() {
    let mut found = 0;
    for n in 1..=appends(Hints::Trusted).await {
        let run = killed(Some((n, AppendFault::BeforeCommit)), Hints::Trusted).await;
        let search = intents(&run.events, "search_notes");
        assert!(
            search
                .iter()
                .all(|started| started.replay == ToolReplay::Safe)
        );
        assert!(run.server.count("append_to_note") <= 1, "append {n}");
        if run.server.count("search_notes") < 2 {
            continue;
        }
        // Cut off while it ran: run again, as the next attempt of the same call.
        found += 1;
        assert_eq!(run.server.count("search_notes"), 2, "append {n}");
        let keys: Vec<_> = run
            .server
            .calls()
            .iter()
            .filter(|call| call.tool == "search_notes")
            .map(|call| key(call).to_owned())
            .collect();
        assert_eq!(keys[0], keys[1]);
        assert_eq!(search.len(), 2);
        assert_eq!(run.output, ANSWER);
    }
    assert!(found > 0);
}

#[tokio::test]
async fn a_client_handler_registers_through_the_sink_with_hints_cleared() {
    let server = NotesServer::default();
    let responder = Responder::new(Shape::Section8, false);
    let storage = MemoryStorage::new();
    let options = DurableOptions::default().with_clock(TestClock::at(0));
    let durable =
        DurableAgent::new(agent(&responder, Vec::new()), storage.clone(), options).unwrap();
    let sink = ToolSink::new(
        durable.agent().tool_server_handle().clone(),
        Hints::Untrusted,
    );
    let (transport, _task) = server.transport();
    let config = rig_durable::mcp::rig_rmcp::client_config("rig-durable-test", "1.0");
    let _connection = McpClientHandler::new(config, sink)
        .connect(transport)
        .await
        .unwrap();
    let response = durable
        .start(run_id(), RunInput::new(PROMPT), ToolContext::new())
        .await
        .unwrap();
    assert_eq!(response.output(), ANSWER);
    let events = events(&storage, &run_id()).await;
    let search = intents(&events, "search_notes");
    assert_eq!(search.len(), 1);
    assert_eq!(search[0].replay, ToolReplay::Unsafe);
    assert_eq!(server.calls().len(), 2);
}
