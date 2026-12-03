//! Long tool calls (design note, section 31): a tool that starts work which outlives
//! the call publishes a [`Submitted`] handle, and a [`LongPoll`] registered for the
//! tool's name reads the work's state until it is done.

use rig_core::tool::{ContextValue, ToolContext, ToolResult};
use rig_core::wasm_compat::{WasmBoxedFuture, WasmCompatSend, WasmCompatSync};
use serde::{Deserialize, Serialize};

/// Published by a tool, with `ToolContext::insert_result`, when it started work that
/// outlives the call: a CI job, a long conversion, a request for a person's approval.
///
/// The tool is an ordinary Rig tool, dispatched through the agent's handler table, so
/// its layers see it and a refusal stops it before anything is submitted. When it
/// publishes `Submitted`, the result it returns is ignored: the driver records the
/// handle in a `ToolCallSubmitted` event and polls the work with the
/// [`LongPoll`] registered for the tool's name
/// ([`DurableAgent::with_long_poll`](crate::DurableAgent::with_long_poll)). The model
/// gets the result the poll ends with. Publish it only with a result that is not
/// failed: a failed result is recorded as it is, and the work is cancelled.
///
/// A tool that is not safe to run again is killed between its return and the commit of
/// its handle like any other: it is answered "interrupted". A long tool that finds its
/// work again by its [`IdempotencyKey`](crate::IdempotencyKey) avoids that, and should
/// declare itself idempotent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Submitted {
    /// Finds the work again. Recorded as it is, and given to [`LongPoll::poll`] and
    /// [`LongPoll::cancel`].
    pub handle: serde_json::Value,
    /// When the run stops waiting for the work: Unix milliseconds, on the scale of
    /// [`Clock::now_ms`](crate::Clock::now_ms). It is recorded, and it bounds a poll
    /// that never ends; it is also the only bound on a poll that crashes the app
    /// fewer than [`DurableOptions::pending_restart_limit`](crate::DurableOptions::pending_restart_limit)
    /// times in a row. For an MCP task, its TTL.
    pub deadline_ms: u64,
}

impl Submitted {
    /// Work found by `handle`, given up at `deadline_ms`.
    pub fn new(handle: serde_json::Value, deadline_ms: u64) -> Self {
        Self {
            handle,
            deadline_ms,
        }
    }
}

impl ContextValue for Submitted {
    const KEY: &'static str = "rig_durable.submitted";
}

/// What a poll found.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Polled {
    /// The work is not done. It is polled again after `retry_after_ms`, or the run
    /// parks when that is longer than
    /// [`DurableOptions::park_after_ms`](crate::DurableOptions::park_after_ms).
    Pending {
        /// When to poll again.
        retry_after_ms: u64,
        /// Shown on the stream as [`Progress::Polled`](crate::Progress::Polled), for
        /// example "waiting for approval". Not recorded.
        status: Option<String>,
    },
    /// The work is done: what the model is told. A work that failed, was cancelled or
    /// whose handle expired is a failed result here, never `Pending` forever.
    Done(ToolResult),
}

/// Reads the state of the work a long tool submitted, registered beside the tool with
/// [`DurableAgent::with_long_poll`](crate::DurableAgent::with_long_poll).
///
/// The contract:
///
/// - `poll` has no side effect. It is called again after every restart, for a tool not
///   safe to run again too, so it must only read. For an MCP task, `tasks/get` is the
///   only request it may send; `tasks/update` and `tasks/cancel` never.
/// - `Done` is repeatable until it is committed: a crash between a `Done` and its
///   commit polls again, and must get the same answer.
/// - A frozen worker and the worker that took its run over may poll one handle at the
///   same time.
/// - `context` holds the host's inbound tool context with the call's
///   [`IdempotencyKey`](crate::IdempotencyKey) and a
///   [`FencingToken`](crate::FencingToken) of the polling take. `abandon` takes no
///   context, so its `cancel` gets only the key and the token: a poller that needs
///   credentials holds them itself.
/// - Each call must return, or fail after a timeout, as storage calls must.
pub trait LongPoll: WasmCompatSend + WasmCompatSync {
    /// Reads the state of the work found by `handle`. Must have no side effect.
    fn poll<'a>(
        &'a self,
        handle: &'a serde_json::Value,
        context: &'a ToolContext,
    ) -> WasmBoxedFuture<'a, Polled>;

    /// Best effort: stops the work, when the run gives it up at the deadline, by
    /// `abandon`, at a restart limit or at any other end of the run while the work is
    /// pending. Called only after the event that closes the call is committed, so a
    /// worker that lost its run never cancels work the new owner waits for. It is
    /// given up to `suspend_grace_ms` on the clock. By default it does nothing.
    fn cancel<'a>(
        &'a self,
        handle: &'a serde_json::Value,
        context: &'a ToolContext,
    ) -> WasmBoxedFuture<'a, ()> {
        let _ = (handle, context);
        Box::pin(async {})
    }
}
