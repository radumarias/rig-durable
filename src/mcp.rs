//! MCP tools in durable runs (feature `mcp`, native targets only; design note, section
//! 29).
//!
//! An MCP server's tools reach a Rig agent through [`rig_rmcp`] as
//! [`DynamicTool`]s, and a [`DurableAgent`](crate::DurableAgent) records and replays
//! their calls like any other tool's: the intent before the call, the result before the
//! model sees it, the same [`IdempotencyKey`] on every attempt.
//! This module adds two things.
//!
//! - **What a server says is not trusted.** The replay class of a call is fixed from its
//!   tool's annotations: a tool annotated read-only or idempotent is run again after a
//!   crash. An MCP server's `readOnlyHint` and `idempotentHint` are the server's word,
//!   which the MCP specification says a client must treat as untrusted unless the
//!   server is trusted, and a wrong "read-only" would repeat a side effect. So
//!   [`tool`] and [`ToolSink`] clear those two hints by default: every call of an MCP
//!   tool is [`ToolReplay::Unsafe`](crate::ToolReplay::Unsafe), answered "interrupted"
//!   and never run again when a crash cut it off. [`Hints::Trusted`] keeps them, for a
//!   server the host vouches for, and
//!   [`RunOptions::with_tool_replay`](crate::RunOptions::with_tool_replay) sets the
//!   class of one tool by name, either way.
//! - **The key reaches the server.** Every tool call's MCP request carries its
//!   idempotency key and fencing token in `_meta`, under [`IDEMPOTENCY_KEY_META`] and
//!   [`FENCING_TOKEN_META`], beside any [`McpMeta`] the host put in
//!   the `ToolContext`. A server that deduplicates or fences can use them.
//!
//! An MCP tool registered without this module, straight from [`rig_rmcp`], is recorded
//! and replayed all the same and its requests carry the key, but its server's hints
//! are then trusted as if the host had written them.
//!
//! [`rig_rmcp`] needs a Tokio runtime: drive the runs of an agent with MCP tools on one.
//!
//! ```no_run
//! use rig_durable::mcp::{self, Hints, ToolSink, rig_rmcp};
//! use rig_durable::rig_agent::Agent;
//! use rig_rmcp::McpClientHandler;
//! use rig_rmcp::rmcp::{RoleClient, transport::IntoTransport};
//!
//! # async fn connect<T, E, A>(agent: &Agent, transport: T) -> Result<(), Box<dyn std::error::Error>>
//! # where
//! #     T: IntoTransport<RoleClient, E, A>,
//! #     E: std::error::Error + Send + Sync + 'static,
//! # {
//! // Keep the agent's tools in step with the server's list, its hints not trusted.
//! let sink = ToolSink::new(agent.tool_server_handle().clone(), Hints::Untrusted);
//! let config = rig_rmcp::client_config("my-app", "1.0");
//! let connection = McpClientHandler::new(config, sink).connect(transport).await?;
//! // Or take the tools one at a time, for `AgentBuilder::dynamic_tool` on another agent.
//! let tools = connection
//!     .tools()
//!     .await?
//!     .into_iter()
//!     .map(|tool| mcp::tool(tool, Hints::Untrusted))
//!     .collect::<Result<Vec<_>, _>>()?;
//! # Ok(())
//! # }
//! ```

use std::collections::HashMap;

use rig_core::completion::ToolAnnotations;
use rig_core::message::EmptyToolName;
use rig_core::tool::{
    DynamicTool, ManagedToolSink, ManagedToolToken, ToolContext, ToolContextError,
};
use rig_rmcp::McpMeta;

/// The `rig-rmcp` crate this build pins, and through it `rmcp`
/// (`rig_rmcp::rmcp`).
pub use rig_rmcp;

use crate::id::{FencingToken, IdempotencyKey};

/// The request `_meta` key of a call's [`IdempotencyKey`], as its Display form
/// (`{run}/{start}/{turn}/{index}`). **Stable.**
pub const IDEMPOTENCY_KEY_META: &str = "rig-durable/idempotency-key";

/// The request `_meta` key of a call's [`FencingToken`], as its JSON form
/// (`{"run", "start", "epoch"}`). **Stable.**
pub const FENCING_TOKEN_META: &str = "rig-durable/fencing-token";

/// Whether an MCP server's `readOnlyHint` and `idempotentHint` decide the replay
/// class of its tools' calls.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Hints {
    /// Cleared: every call is [`Unsafe`](crate::ToolReplay::Unsafe) unless the run's
    /// options say otherwise. The default.
    #[default]
    Untrusted,
    /// Kept, as if the host had written them: a tool the server calls read-only or
    /// idempotent is [`Safe`](crate::ToolReplay::Safe) and runs again after a crash,
    /// under the same idempotency key.
    Trusted,
}

impl Hints {
    /// `tool` with its annotations as this says.
    fn apply(self, tool: DynamicTool) -> DynamicTool {
        match self {
            Self::Trusted => tool,
            Self::Untrusted => {
                let annotations = untrusted(tool.definition().annotations);
                tool.with_annotations(annotations)
            }
        }
    }
}

/// `annotations` without the hints that would make a call run again: the title and the
/// destructive and open-world hints stay, for the host's own policies.
fn untrusted(annotations: ToolAnnotations) -> ToolAnnotations {
    ToolAnnotations {
        read_only_hint: None,
        idempotent_hint: None,
        ..annotations
    }
}

/// `tool` as a [`DynamicTool`] to register on an agent, with its server's hints as
/// `hints` says.
///
/// # Errors
///
/// [`EmptyToolName`] when the tool has no name.
pub fn tool(tool: rig_rmcp::McpTool, hints: Hints) -> Result<DynamicTool, EmptyToolName> {
    DynamicTool::try_from(tool).map(|tool| hints.apply(tool))
}

/// A [`ManagedToolSink`] that registers MCP tools in `S` with their server's hints as
/// its [`Hints`] say. Give it to [`McpClientHandler`](rig_rmcp::McpClientHandler) in
/// place of the agent's `ToolServerHandle`, and every tool the handler registers, at
/// first and after each list change, gets the same treatment.
#[derive(Clone, Debug)]
pub struct ToolSink<S> {
    sink: S,
    hints: Hints,
}

impl<S> ToolSink<S> {
    /// Registers into `sink`, with the servers' hints as `hints` says.
    pub fn new(sink: S, hints: Hints) -> Self {
        Self { sink, hints }
    }

    /// The sink tools are registered into.
    pub fn inner(&self) -> &S {
        &self.sink
    }

    fn apply(&self, tools: Vec<DynamicTool>) -> Vec<DynamicTool> {
        tools
            .into_iter()
            .map(|tool| self.hints.apply(tool))
            .collect()
    }
}

impl<S: ManagedToolSink> ManagedToolSink for ToolSink<S> {
    fn add_managed_tools(&self, tools: Vec<DynamicTool>) -> HashMap<String, ManagedToolToken> {
        self.sink.add_managed_tools(self.apply(tools))
    }

    fn reconcile_managed_tools(
        &self,
        expected: HashMap<String, ManagedToolToken>,
        tools: Vec<DynamicTool>,
    ) -> HashMap<String, ManagedToolToken> {
        self.sink
            .reconcile_managed_tools(expected, self.apply(tools))
    }
}

/// Puts `key` and `token` into the request `_meta` that `rig-rmcp` sends with an MCP
/// tool call, over the [`McpMeta`] the host put in `context`.
pub(crate) fn put_meta(
    context: &mut ToolContext,
    key: &IdempotencyKey,
    token: &FencingToken,
) -> Result<(), ToolContextError> {
    let mut meta = context.get::<McpMeta>()?.unwrap_or_default();
    meta.0.insert(
        IDEMPOTENCY_KEY_META.to_owned(),
        serde_json::Value::String(key.to_string()),
    );
    let token = serde_json::to_value(token).map_err(|source| ToolContextError::Encode {
        key: FENCING_TOKEN_META,
        source,
    })?;
    meta.0.insert(FENCING_TOKEN_META.to_owned(), token);
    context.insert(meta).map(drop)
}

#[cfg(test)]
mod tests {
    use rig_core::message::ToolName;
    use serde_json::json;

    use super::*;
    use crate::id::RunId;

    fn hinted() -> DynamicTool {
        let tool = DynamicTool::new(
            ToolName::new("lookup").unwrap(),
            "",
            json!({"type": "object"}),
            |_| Box::pin(async { Ok(rig_core::tool::ToolOutput::text("")) }),
        );
        tool.with_annotations(ToolAnnotations {
            title: Some("Look up".into()),
            read_only_hint: Some(true),
            destructive_hint: Some(false),
            idempotent_hint: Some(true),
            open_world_hint: Some(false),
        })
    }

    #[test]
    fn untrusted_hints_are_cleared_and_the_rest_kept() {
        let annotations = Hints::Untrusted.apply(hinted()).definition().annotations;
        assert!(!annotations.idempotent());
        assert_eq!(annotations.read_only_hint, None);
        assert_eq!(annotations.idempotent_hint, None);
        assert_eq!(annotations.title.as_deref(), Some("Look up"));
        assert_eq!(annotations.destructive_hint, Some(false));
        assert_eq!(annotations.open_world_hint, Some(false));

        let trusted = Hints::Trusted.apply(hinted()).definition().annotations;
        assert_eq!(trusted, hinted().definition().annotations);
        assert_eq!(Hints::default(), Hints::Untrusted);
    }

    #[test]
    fn the_key_and_the_token_go_over_the_hosts_meta() {
        let run = RunId::new("r1").unwrap();
        let key = IdempotencyKey::new(run.clone(), "s", 1, 0);
        let token = FencingToken::new(run, "s", 2);
        let mut context = ToolContext::new();
        let mut host = rig_rmcp::rmcp::model::RequestMetaObject::new();
        host.insert("trace".into(), json!("t-1"));
        host.insert(IDEMPOTENCY_KEY_META.into(), json!("forged"));
        context.insert(McpMeta(host)).unwrap();
        put_meta(&mut context, &key, &token).unwrap();
        let meta = context.get::<McpMeta>().unwrap().unwrap().0;
        assert_eq!(meta.get("trace"), Some(&json!("t-1")));
        assert_eq!(meta.get(IDEMPOTENCY_KEY_META), Some(&json!("r1/s/1/0")));
        assert_eq!(
            meta.get(FENCING_TOKEN_META),
            Some(&serde_json::to_value(&token).unwrap())
        );
    }
}
