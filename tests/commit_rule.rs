//! The commit rule (design note, section 5): an effect starts only after its intent is
//! durable, a result is used only after its outcome is durable, and an event that could
//! not be read back is never written.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use futures::executor::block_on;
use futures::{FutureExt, StreamExt};
use rig_agent::AgentBuilder;
use rig_agent::test_utils::{MockFrame, MockRuntime, MockScript, MockTurn};
use rig_core::completion::{CompletionRequest, Message};
use rig_core::driver::{Exchange, Model, Opening, Transport};
use rig_core::message::UserContent;
use rig_core::tool::{Tool, ToolContext, ToolExecutionError};
use rig_durable::{
    AppendFault, DurableAgent, DurableOptions, Event, FailureKind, MemoryStorage, Progress,
    RunError, RunId, RunInput, Seq, Storage, StorageError,
};
use serde_json::{Value, json};

/// The effects of section 8's run that follow each event: the model calls and tool calls
/// whose intent has seq below `k`.
fn effects_before(k: u64) -> (usize, usize) {
    // Seqs of the intents: model calls at 2 and 8, tool calls at 4 and 6.
    let model = [2, 8].iter().filter(|&&seq| seq < k).count();
    let tools = [4, 6].iter().filter(|&&seq| seq < k).count();
    (model, tools)
}

fn is_injected(error: &RunError) -> bool {
    matches!(error, RunError::Storage(StorageError::Backend(_)))
}

#[test]
fn a_failed_append_stops_the_run_before_the_next_effect() {
    for k in 1..=10 {
        for fault in [AppendFault::BeforeCommit, AppendFault::AfterCommit] {
            block_on(async {
                let storage = MemoryStorage::new();
                storage.fail_append(k, fault);
                let probe = Probe::default();
                let model = section8_model();
                let agent = DurableAgent::new(
                    section8_agent(model.clone(), &probe),
                    storage.clone(),
                    DurableOptions::default(),
                )
                .unwrap();
                let id = RunId::new("r1").unwrap();

                let error = agent
                    .start(id.clone(), RunInput::new(PROMPT), ToolContext::new())
                    .await
                    .expect_err("the run returns the append's error, not its answer");
                assert!(is_injected(&error), "append {k} {fault:?}: {error}");

                let (model_calls, tool_calls) = effects_before(k);
                assert_eq!(model.request_count(), model_calls, "append {k} {fault:?}");
                assert_eq!(probe.seen().len(), tool_calls, "append {k} {fault:?}");
                // Nothing is appended after the failed append.
                assert_eq!(storage.appends(), k, "append {k} {fault:?}");
                let stored = storage.load(&id, Seq::ZERO).await.unwrap().len() as u64;
                let expected = if fault == AppendFault::AfterCommit {
                    k
                } else {
                    k - 1
                };
                assert_eq!(stored, expected, "append {k} {fault:?}");
                // The run stays open (unless its `RunFinished` committed, or nothing
                // did), and its lease is released.
                let finished = k == 10 && fault == AppendFault::AfterCommit;
                let open = if stored == 0 || finished {
                    vec![]
                } else {
                    vec![id.clone()]
                };
                assert_eq!(
                    agent.open_runs().await.unwrap(),
                    open,
                    "append {k} {fault:?}"
                );
                assert!(matches!(
                    storage
                        .acquire(&id, "another worker", 1, rig_core::now_ms(), false)
                        .await
                        .unwrap(),
                    rig_durable::Acquired::Taken(_)
                ));
            });
        }
    }
}

#[test]
fn a_failed_append_is_never_shown_as_committed() {
    for k in 1..=10 {
        for fault in [AppendFault::BeforeCommit, AppendFault::AfterCommit] {
            block_on(async {
                let storage = MemoryStorage::new();
                storage.fail_append(k, fault);
                let probe = Probe::default();
                let model = section8_stream_model();
                let agent = DurableAgent::new(
                    section8_agent(model.clone(), &probe),
                    storage.clone(),
                    DurableOptions::default(),
                )
                .unwrap();
                let id = RunId::new("r1").unwrap();

                let items: Vec<_> = agent
                    .stream(id, RunInput::new(PROMPT), ToolContext::new())
                    .collect()
                    .await;
                let (last, before) = items.split_last().unwrap();
                assert!(
                    matches!(last, Err(error) if is_injected(error)),
                    "append {k} {fault:?}: {last:?}"
                );
                let committed: Vec<u64> = before
                    .iter()
                    .filter_map(|item| match item {
                        Ok(Progress::Committed { seq, .. }) => Some(seq.get()),
                        Ok(Progress::Done(_)) => panic!("append {k} {fault:?}: Done"),
                        Err(error) => panic!("append {k} {fault:?}: {error}"),
                        Ok(_) => None,
                    })
                    .collect();
                assert_eq!(
                    committed,
                    (1..k).collect::<Vec<_>>(),
                    "append {k} {fault:?}"
                );
                let (model_calls, tool_calls) = effects_before(k);
                assert_eq!(model.request_count(), model_calls, "append {k} {fault:?}");
                assert_eq!(probe.seen().len(), tool_calls, "append {k} {fault:?}");
            });
        }
    }
}

#[test]
fn a_tool_runs_after_its_intent_is_stored() {
    block_on(async {
        let storage = MemoryStorage::new();
        let probe = Probe::looking_in(&storage);
        let agent = DurableAgent::new(
            section8_agent(section8_model(), &probe),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        agent
            .start(
                RunId::new("r1").unwrap(),
                RunInput::new(PROMPT),
                ToolContext::new(),
            )
            .await
            .unwrap();

        let seen = probe.seen();
        assert_eq!(seen.len(), 2);
        for (seen, (seq, index)) in seen.iter().zip([(4, 0), (6, 1)]) {
            let Some((at, Event::ToolCallStarted(started))) = &seen.last_event else {
                panic!("{} ran after {:?}", seen.tool, seen.last_event)
            };
            assert_eq!(at.get(), seq);
            assert_eq!(
                (started.turn, started.index, started.name.as_str()),
                (1, index, seen.tool)
            );
            assert_eq!(
                serde_json::from_str::<Value>(&started.args).unwrap(),
                seen.args
            );
        }
    });
}

/// A transport that, at each send, reads the run's last stored event, then answers from
/// the script.
#[derive(Clone)]
struct Inspecting {
    inner: MockRuntime,
    storage: MemoryStorage,
    run: RunId,
    seen: Arc<Mutex<Vec<(Seq, Event, CompletionRequest)>>>,
}

impl Transport<MockScript> for Inspecting {
    fn send(&self, request: CompletionRequest, exchange: Exchange) -> Opening<MockFrame> {
        let stored = self
            .storage
            .load(&self.run, Seq::ZERO)
            .now_or_never()
            .expect("the memory storage answers at once")
            .unwrap();
        let last = stored.last().expect("an event before any model call");
        self.seen
            .lock()
            .unwrap()
            .push((last.seq, last.decode().unwrap(), request.clone()));
        self.inner.send(request, exchange)
    }
}

#[test]
fn a_model_is_called_after_its_intent_is_stored() {
    for streamed in [false, true] {
        block_on(async {
            let storage = MemoryStorage::new();
            let id = RunId::new("r1").unwrap();
            let script = if streamed {
                section8_stream_model()
            } else {
                section8_model()
            };
            let inspecting = Inspecting {
                inner: script.transport.clone(),
                storage: storage.clone(),
                run: id.clone(),
                seen: Arc::default(),
            };
            let model = Model::new(script.wire.clone(), inspecting.clone());
            let probe = Probe::default();
            let agent = AgentBuilder::new(model)
                .preamble("You keep the user's notes.")
                .tool(SearchNotes(probe.clone()))
                .tool(AppendToNote(probe.clone()))
                .default_max_turns(3)
                .build();
            let agent =
                DurableAgent::new(agent, storage.clone(), DurableOptions::default()).unwrap();
            if streamed {
                let items: Vec<_> = agent
                    .stream(id.clone(), RunInput::new(PROMPT), ToolContext::new())
                    .collect()
                    .await;
                assert!(matches!(items.last(), Some(Ok(Progress::Done(_)))));
            } else {
                agent
                    .start(id.clone(), RunInput::new(PROMPT), ToolContext::new())
                    .await
                    .unwrap();
            }

            let seen = inspecting.seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 2);
            for ((seq, event, received), (at, turn)) in seen.iter().zip([(2, 1), (8, 2)]) {
                assert_eq!(seq.get(), at);
                let Event::ModelCallStarted(started) = event else {
                    panic!("the model was called after {}", event.kind())
                };
                assert_eq!((started.turn, started.attempt), (turn, 1));
                let recorded = &started.request.as_ref().unwrap().request;
                // The wire names its model in what it sends.
                let mut received = received.clone();
                assert_eq!(received.model.take().as_deref(), Some("mock-model"));
                assert_eq!(
                    serde_json::to_value(recorded).unwrap(),
                    serde_json::to_value(&received).unwrap(),
                    "the model received the recorded request"
                );
            }
        });
    }
}

/// A JSON value nested deeper than `serde_json` reads back (128 levels), though it
/// writes it.
fn too_deep() -> Value {
    let mut value = json!("bottom");
    for _ in 0..200 {
        value = json!([value]);
    }
    value
}

/// A tool whose output encodes but does not decode.
#[derive(Clone)]
struct Deep;

impl Tool for Deep {
    const NAME: &'static str = "deep";
    type Args = Value;
    type Output = Value;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Answers with a deep value".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        _context: &mut ToolContext,
        _args: Value,
    ) -> Result<Value, ToolExecutionError> {
        Ok(too_deep())
    }
}

#[test]
fn an_outcome_that_cannot_be_read_back_ends_the_run_unwritten() {
    block_on(async {
        let storage = MemoryStorage::new();
        let model = rig_agent::test_utils::MockCompletionModel::from_turns([
            MockTurn::from_contents([call("call-1", "deep", json!({}))]),
            MockTurn::text("never asked"),
        ]);
        let agent = AgentBuilder::new(model.clone())
            .tool(Deep)
            .default_max_turns(2)
            .build();
        let agent = DurableAgent::new(agent, storage.clone(), DurableOptions::default()).unwrap();
        let id = RunId::new("r1").unwrap();

        let error = agent
            .start(id.clone(), RunInput::new(PROMPT), ToolContext::new())
            .await
            .unwrap_err();
        let RunError::Failed(failure) = error else {
            panic!("{error}")
        };
        assert_eq!(failure.kind, FailureKind::Other);
        assert!(
            failure.message.contains("tool_call_finished"),
            "{}",
            failure.message
        );
        // The serde error, a source of the decode error, is in the message.
        assert!(
            failure.message.contains("recursion limit exceeded"),
            "{}",
            failure.message
        );
        assert_eq!(model.request_count(), 1);

        // Every stored event decodes. The tool ran but its result was never written, so
        // its call is closed as interrupted, with `RunFinished`.
        let events = events(&storage, &id).await;
        assert_eq!(
            kinds(&events),
            [
                "run_started",
                "model_call_started",
                "model_call_finished",
                "tool_call_started",
                "tool_call_interrupted",
                "run_finished"
            ]
        );
        let Event::ToolCallInterrupted(closed) = &events[4] else {
            unreachable!()
        };
        assert!(closed.answer.as_ref().is_some_and(|answer| {
            serde_json::to_string(answer)
                .unwrap()
                .contains("It may or may not have taken effect")
        }));
        assert_eq!(storage.appends(), 5);
        // And so is it in the recorded failure.
        let Event::RunFinished(finished) = &events[5] else {
            unreachable!()
        };
        assert!(matches!(&finished.outcome, Err(recorded) if recorded.message == failure.message));
    });
}

#[test]
fn a_run_whose_start_cannot_be_read_back_is_not_started() {
    block_on(async {
        let storage = MemoryStorage::new();
        let model = rig_agent::test_utils::MockCompletionModel::from_turns([MockTurn::text("hi")]);
        let agent = DurableAgent::new(
            AgentBuilder::new(model.clone()).build(),
            storage.clone(),
            DurableOptions::default(),
        )
        .unwrap();
        let id = RunId::new("r1").unwrap();
        // As text, a deep value reads back; inside a tool result it does not.
        let text = Message::user(too_deep().to_string());
        let call = rig_core::message::ToolCall::from_wire(
            "call-0",
            rig_core::message::ToolFunction::new(
                rig_core::message::ToolName::new("deep").unwrap(),
                json!({}),
            ),
        );
        let result = call.answer(&rig_core::tool::ToolResult::success(
            rig_core::tool::ToolOutput::json(too_deep()),
        ));
        let history = vec![
            text,
            Message::User {
                content: vec![UserContent::ToolResult(result)],
            },
        ];

        let error = agent
            .start(
                id.clone(),
                RunInput::new(PROMPT).with_history(history),
                ToolContext::new(),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RunError::Decode(_)), "{error}");
        assert_eq!(storage.appends(), 0);
        assert!(storage.load(&id, Seq::ZERO).await.unwrap().is_empty());
        assert_eq!(model.request_count(), 0);
    });
}
