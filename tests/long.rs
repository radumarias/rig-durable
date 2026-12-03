//! Long tool calls (design note, section 31).

#[allow(dead_code, unused_imports)]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rig_agent::AgentBuilder;
use rig_agent::test_utils::{MockCompletionModel, MockTurn};
use rig_core::effect::{EffectId, EffectKind};
use rig_core::serve::{BeforeServe, Intercept};
use rig_core::tool::{ContextValue, Tool, ToolContext, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// A value a tool publishes in its result context.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Published(u32);

impl ContextValue for Published {
    const KEY: &'static str = "test.published";
}

/// A tool that counts its runs and publishes [`Published`].
#[derive(Clone, Default)]
struct Publishing(Arc<AtomicUsize>);

impl Tool for Publishing {
    const NAME: &'static str = "publishing";
    type Args = Value;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Publishes a value".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object"})
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        _args: Value,
    ) -> Result<String, ToolExecutionError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        context
            .insert_result(Published(7))
            .map_err(|error| ToolExecutionError::provider(error.to_string()))?;
        Ok("placeholder".into())
    }
}

/// A layer that proceeds or denies every dispatch.
struct Gate {
    deny: bool,
    seen: Arc<AtomicUsize>,
}

impl Intercept for Gate {
    fn name(&self) -> String {
        "test.gate".into()
    }

    async fn before(&self, _id: EffectId, _kind: &EffectKind) -> BeforeServe {
        self.seen.fetch_add(1, Ordering::SeqCst);
        if self.deny {
            BeforeServe::deny("not approved")
        } else {
            BeforeServe::Proceed
        }
    }
}

/// An agent with [`Publishing`], whose handler-table entry is wrapped in a [`Gate`],
/// through Rig's public API: the registration's handler, `layered`, and
/// `register_erased` under the same key.
fn gated(deny: bool) -> (rig_agent::Agent, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let runs = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    let agent = AgentBuilder::new(MockCompletionModel::from_turns([MockTurn::text("hi")]))
        .tool(Publishing(runs.clone()))
        .build();
    let catalog = agent.tool_server_handle().snapshot();
    let tool = catalog.get(Publishing::NAME).expect("registered");
    let layered = tool.handler().clone().layered(Gate {
        deny,
        seen: seen.clone(),
    });
    agent
        .handlers()
        .register_erased(tool.key().clone(), layered)
        .expect("registered again");
    (agent, runs, seen)
}

/// The handler-table entry of [`Publishing`], called as the driver calls it.
async fn dispatch(
    agent: &rig_agent::Agent,
) -> Result<rig_agent::handlers::ToolAnswer, rig_core::error::ErrorReport> {
    let catalog = agent.tool_server_handle().snapshot();
    let key = catalog
        .get(Publishing::NAME)
        .expect("registered")
        .key()
        .clone();
    let handle = agent.handlers().bind(&key).expect("bound");
    handle
        .call(Publishing::NAME, "{}", ToolContext::new())
        .await
}

#[test]
fn a_proceeding_layer_passes_the_published_context_on() {
    let (agent, runs, seen) = gated(false);
    let answer = futures::executor::block_on(dispatch(&agent)).expect("answered");
    assert_eq!(seen.load(Ordering::SeqCst), 1, "the layer saw the call");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the tool ran");
    assert_eq!(
        answer.context.result::<Published>().unwrap(),
        Some(Published(7))
    );
}

#[test]
fn a_denying_layer_stops_the_tool() {
    let (agent, runs, seen) = gated(true);
    let report = futures::executor::block_on(dispatch(&agent)).expect_err("denied");
    assert_eq!(report.kind, rig_core::error::ErrorKind::Denied);
    assert_eq!(seen.load(Ordering::SeqCst), 1, "the layer saw the call");
    assert_eq!(runs.load(Ordering::SeqCst), 0, "the tool did not run");
}
