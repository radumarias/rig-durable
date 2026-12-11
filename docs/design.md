# rig-durable design

This note fixes the design that rows D-03 to D-09 build. It covers the events, the rule
that an event is committed before its effect happens, replay, idempotency keys for tool
calls, leases, log versioning, how Rig is wrapped without a fork, and the async model on
Wasm. It ends with what is taken from Pi Durable and what differs, the decisions left to
the owner, and the review of this note.

Sources read for this note, on 2026-12-03:

- Rig 0.47.2, the current release on crates.io (`rig-core`, `rig-agent`, `rig-http` and
  `rig-cassette`, all 0.47.2, minimum Rust 1.97.1). The source was read from the
  published crates. Every Rig name below exists in that release.
- Pi Durable: the package `@earendil-works/pi-durable` (npm, latest 1.7.0 of
  2026-11-27, MIT), in the `earendil-works/pi` monorepo under `packages/durable`. The
  primary sources are its
  [README](https://github.com/earendil-works/pi/blob/main/packages/durable/README.md)
  and its normative
  [specification](https://github.com/earendil-works/pi/blob/main/packages/durable/docs/spec.md).
  Pi Durable is a TypeScript "durable agent harness" for the Pi coding agent. Where
  this note says what Pi Durable does, it cites a section of one of those two files.

## 1. What a run is, and what is promised

A run is one Rig agent run: one user prompt, then model calls and tool calls, until a
final answer or a failure. A chat is a sequence of runs, each given the history of the
ones before it. Each run has its own append-only event log.

The crate promises three things:

1. **Nothing committed is lost.** Every model answer and every tool result is in the
   log before anything is done with it. After a restart, `resume` rebuilds the run from
   its log and continues from where it stopped. Two things never reach the log and are
   lost in a crash: streamed text shown as provisional (section 5), and the result of an
   `Unsafe` tool that returned just before the crash, before its result was committed
   (section 10).
2. **A tool with side effects is started at most once per call.** A tool call is
   started again after a crash only if the tool is declared safe to run again
   (section 7). Every other interrupted call is answered "interrupted, may or may not
   have taken effect" and is never run a second time. This holds even when two workers
   race for one run, and it does not depend on clocks or lease timing (section 11).
3. **Replay is exact or it stops.** A resumed run either reaches exactly the state the
   log describes or stops with a divergence error. It never guesses. At every model
   call the history the machine rebuilt is compared with the history the log recorded
   (section 6).

"Exactly once" in the task plan means promise 2: at most once for a tool that is not
safe to repeat, and for a safe tool, possibly again but with the same idempotency key.

## 2. How Rig is wrapped

### 2.1 What Rig 0.47 offers

In Rig 0.47 the agent is no longer in `rig-core`. `rig-core` holds the contracts
(messages, completion requests, tools, effects, handlers) and `rig-agent` holds the
agent runtime (`rig_agent::Agent`, `AgentBuilder`). The `rig` facade crate re-exports
both. rig-durable depends on `rig-core` and on `rig-agent` with default features off, not
on the facade, which pulls in an HTTP client and a CLI by default.

`rig-agent` splits the agent loop in two:

- `rig_agent::run::AgentRun` is a serializable state machine that does no I/O. A driver
  calls `next_step()` and acts on the `AgentRunStep` it returns: `CallModel { prompt,
  history, turn }`, `CallTools { calls }` or `Done(PromptResponse)`. It feeds results
  back with `model_response(ModelTurn)` (or the streamed pair of section 5) and
  `answer(ToolAnswer)`. `rig-agent`'s README names hosts that drive runs themselves
  (an ECS schedule, a job system) as users of it.
- The stock driver (`AgentRunner`, behind `Agent::prompt`) runs that machine, runs the
  agent's hooks (`AgentHook`), and dispatches every effect through a handler table
  (`rig_agent::handlers::Handlers`).

### 2.2 The decision: rig-durable is a driver of `AgentRun`

`DurableAgent` takes a built `rig_agent::Agent` and drives `AgentRun` itself. It uses
only public Rig API. The Rig items it uses:

| Rig item | What rig-durable does with it |
|---|---|
| `Agent::run_spec() -> RunSpec` | Recorded in `RunStarted`; the run is built from it |
| `AgentRun::from_spec(&spec, prompt, history)` | Builds the machine, live and on replay |
| `AgentRun::next_step()` | The only source of what to do next |
| `Agent::tool_definitions(query)` | The tools offered for a turn. `query` is the one Rig's own driver uses: the prompt's `Message::rag_text()`, else that of the latest history message that has one |
| `run::prepare_request(spec, capabilities, prompt, history, tools, output_tool, None)` | Builds the request for a model call (pure) |
| `AgentRun::advertise_tools(turn, defs)`, `set_previous_model(label)` | Called before each model answer is fed, live and on replay |
| `Agent::handlers().bind(agent.model_key())` → `ModelHandle` | The run's model. Its `label()` must equal the label recorded in `RunStarted` |
| `ModelHandle::call` → `ModelTurn::from_policy(&response, prepared.policy)` → `AgentRun::model_response` | An unstreamed model call |
| `ModelHandle::stream` → `run::streamed::StreamedTurnAssembler` → `AgentRun::record_streamed_completion_call` and `AgentRun::streamed_turn` | A streamed model call (section 5) |
| `ModelTurnOutcome::NeedsResolution` | Settled with `resolve_unhandled_invalid_tool_call()`, repeated until the outcome is `Continue` or `TurnRetried` |
| `PendingToolCall::{Execute(ExecCall), Malformed(MalformedCall)}` | `ExecCall` is run; `MalformedCall::answer(None)` answers without running |
| `Agent::tool_server_handle().snapshot_with_dynamic(&names)` → `ToolCatalog::get(name)` → `RegisteredTool::key()` → `Handlers::bind(key)` → `ToolHandle::call(name, args, ToolContext)` | Runs a tool through the handler table. `names` are the tools of the turn's recorded request; `snapshot()` alone would miss retrieved tools. Rig's own driver does the same on resume |
| `ToolContext::insert::<IdempotencyKey>(..)` | Gives the tool its idempotency key |
| `ToolDefinition::annotations` (`read_only_hint`, `idempotent_hint`) | Decides whether a tool may run again after a crash |
| `ExecCall::answer(ToolResult)` → `AgentRun::answer` | Feeds a tool result |
| `rig_core::json_utils::to_canonical_string` | Compares JSON on replay (section 6) |
| `rig_core::wasm_compat::{WasmCompatSend, WasmCompatSync, WasmBoxedFuture, sleep}`, `rig_core::now_ms()` | The async bounds, and the default timer and clock, on both targets |

Because effects go through the agent's `Handlers`, Rig's handler layers
(`ErasedHandler::layered`, for example an approval gate) and a `Recorder` installed with
`Handlers::record_to` still see every model and tool call.

`rig-core` and `rig-agent` are pinned to an exact version (`=0.47.2`). The driver
protocol of `AgentRun` changes between Rig releases (`advertise_tools` and
`set_previous_model` are recent, and `RUN_FORMAT` is already 7). D-05 therefore has a
differential test: one scripted model and one set of tools, run through `Agent::prompt`
and through `DurableAgent`, streamed and unstreamed, must give equal `PromptResponse`s.
A Rig upgrade must pass it.

### 2.3 Why not the other ways in

Each of these was checked in the 0.47.2 source and rejected:

- **The stock driver with `Agent::resume(run)`.** The stock driver never hands out the
  `AgentRun` between steps, so there is no point at which to save it. Its documentation
  also says that on resume "unanswered tool calls re-execute ... (at least once)", which
  breaks promise 2.
- **A `Recorder`** (`rig_core::serve::Recorder`, attached with `Handlers::record_to`).
  Its methods are synchronous (`begin`, `resolve`): it is told of a dispatch, it cannot
  hold the dispatch until a commit is durable.
- **A handler layer or a hook** (`Intercept::before`, `AgentHook::on_dispatch`). Both
  can proceed, patch or deny an effect. Neither can answer it with a recorded result, so
  neither can replay.
- **Wrapping the handlers in the agent's table.** The stock driver runs a tool call on
  the registration its turn's tool catalog pinned, not on the table entry, so a wrapped
  table entry never sees the tool calls. A tool registry also re-registers its tools in
  every attached table when the tools change, which would remove the wrappers.
- **Wrapping the effects the stock driver pins, and replaying by running it again.**
  This is possible with public API: register a wrapping model handler with
  `Handlers::register_erased(model_key, ..)`, and build each tool's registration with
  `RegisteredTool::from_handler(..)` around a wrapper, so that the catalog pins the
  wrapper. The stock driver then runs unchanged, with hooks, dynamic context, memory,
  its streaming assembler and its telemetry, and each wrapper commits an intent before it
  passes the call on. Replay runs the whole stock driver again from the start, the
  wrappers answering from the log. Rejected because replay would then be exact only if
  every hook and the driver itself make the same choices again, which nothing checks;
  effects could be matched to the log only by the order of their dispatch; there is no
  turn and index at the handler, so no stable idempotency key; and the memory save is a
  side effect outside the handlers that every replay makes again. It stays the way to
  support hooks if the upstream changes of section 2.4 never come.

`rig-cassette`, Rig's own record and replay crate, records after the fact and replays
for tests. It is prior art for the shape of a recorded effect (`EffectRecord`) but not a
write-ahead log.

### 2.4 What this costs, and what would need Rig changes

The stock driver does things that an outside driver cannot do, or loses, with public API:

1. **Hooks.** `AgentHook`s run only inside the stock driver. An outside driver cannot
   run a `HookStack`, because `HookContext::new` is crate-private, and `Agent` does not
   expose its hook stack. v0 refuses an agent that has hooks rather than skip them
   silently. It finds them as `Agent::program_names()` minus the layer names in
   `Handlers::descriptors()`.
2. **Dynamic context** (`AgentBuilder::dynamic_context`, retrieval that adds documents
   to each request). The stock driver does it in a crate-private function. v0 refuses an
   agent that has it: those are the `Retrieve` entries of `Agent::required_row()` that
   are not in `ToolServerHandle::retrieval_keys()`. Retrieved tools are supported:
   `Agent::tool_definitions` does that retrieval publicly, the result is recorded in the
   request, and the tools are resolved with `snapshot_with_dynamic` (section 2.2).
3. **Conversation memory** (`AgentBuilder::memory`). The stock driver loads and saves a
   rig-memory store. `Agent` does not expose it, so v0 cannot detect it: rig-durable
   ignores it, and the caller passes history explicitly. The README must say so.
4. **Structured output on a model that rejects a forced tool choice.** The stock driver
   then drops the force (`unforce_output_tool`, crate-private). That function is pure,
   about 30 lines, over the public `RunSpec` and `ProviderCapabilities`. rig-durable
   carries a copy, and the differential test of section 2.2 keeps it in step.
5. **The inbound tool context.** The stock runner takes one per run
   (`AgentRunner::tool_context`). `DurableAgent::start` and `resume` take it as a
   parameter. It is never recorded, as it may hold credentials, so the host gives it
   again after a restart.
6. **Lost:** the stock driver's GenAI telemetry spans, model routes and runner
   overrides. The retrieval for retrieved tools runs inline on the registry's handlers
   (`ToolServerHandle::tool_defs`), where the stock driver dispatches it through the
   handler table, so a `Recorder` does not see it.

None of this needs a fork for v0. Small additive upstream changes would lift limits 1,
2 and 4: a public `HookContext` constructor with an `Agent::hooks()` accessor, a public
per-turn request preparation that includes dynamic context, and a public
`unforce_output_tool`. If hooks are supported later, every hook decision that changes
the run (a request patch, a model choice, an invalid-call resolution, a turn retry) must
be recorded as an event, so that replay does not depend on hooks being deterministic.

### 2.5 The surface D-05 builds

```rust
pub struct DurableOptions {
    pub owner: Option<String>,    // lease owner id; None: a fresh id per process (section 11)
    pub reclaim_own_leases: bool, // only with a stable `owner`; default false (section 11)
    pub lease_ttl_ms: u64,        // default 30_000
    pub suspend_grace_ms: u64,    // default 5_000; how long a running tool may go on after suspend
    pub clock: Arc<dyn Clock>,    // default: rig_core::now_ms and wasm_compat::sleep
    pub run: RunOptions,          // copied into each new run's RunStarted (section 4)
}

pub trait Clock: WasmCompatSend + WasmCompatSync {
    fn now_ms(&self) -> u64;
    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()>;
}

pub struct RunInput { pub prompt: Message, pub history: Vec<Message> }

impl<S: Storage> DurableAgent<S> {
    /// Refuses an agent with hooks or dynamic context (section 2.4).
    pub fn new(agent: rig_agent::Agent, storage: S, options: DurableOptions) -> Result<Self, BuildError>;
    /// Starts run `id`. If its log exists with the same prompt and history, resumes it
    /// instead; with another input, fails with `RunError::RunIdReused`.
    pub async fn start(&self, id: RunId, input: RunInput, context: ToolContext)
        -> Result<PromptResponse, RunError>;
    pub async fn resume(&self, id: &RunId, context: ToolContext) -> Result<PromptResponse, RunError>;
    /// `start` with the model's text streamed. The steps replayed from the log yield one
    /// `Progress::Replayed { through: Seq }`; after it come provisional text deltas and
    /// each event as it is committed.
    pub fn stream(&self, id: RunId, input: RunInput, context: ToolContext)
        -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend;
    /// `resume` streamed as `stream` is (added by D-06, section 25): a host that resumes
    /// the runs `open_runs` lists has no input to pass to `stream`.
    pub fn resume_stream(&self, id: RunId, context: ToolContext)
        -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend;
    /// Stops a run being driven by this value, cleanly (section 14).
    pub async fn suspend(&self, id: &RunId) -> Result<(), RunError>;
    /// Ends a run that cannot go on: appends `RunFinished` with `Abandoned`. Refuses a
    /// run this build cannot read (`LogTooNew`), whose log stays untouched.
    pub async fn abandon(&self, id: &RunId, reason: impl Into<String>) -> Result<(), RunError>;
    /// Deletes a finished run's events (section 12).
    pub async fn delete(&self, id: &RunId) -> Result<(), RunError>;
    /// Runs without `RunFinished`, for the host to resume at start-up.
    pub async fn open_runs(&self) -> Result<Vec<RunId>, RunError>;
}
```

The turn budget is Rig's: `RunSpec::max_turns`, which defaults to one model call. An
agent that uses tools needs at least two.

## 3. Identity types

```rust
/// Names one run. Chosen by the caller, so that a retried "start" finds the same run.
/// 1 to 128 bytes, no '/'.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RunId(String);

/// Position of an event in its run's log: 1, 2, 3, ... with no gaps.
/// `Seq::ZERO` means "before the first event".
pub struct Seq(u64);

/// Given to every tool call, and the same for every attempt of that call.
/// Display form: "{run}/{start}/{turn}/{index}" (D-11, section 27).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IdempotencyKey {
    pub run: RunId,
    pub start: String, // the run's random start id, from its RunStarted (D-11)
    pub turn: u32,  // AgentRunStep::CallModel.turn of the reply that made the call
    pub index: u32, // position of the call in the CallTools list of one next_step()
}
impl rig_core::tool::ContextValue for IdempotencyKey { // requires Serialize + DeserializeOwned
    const KEY: &'static str = "rig_durable.idempotency_key";
}
```

The index, not the provider's call id, names a call: Rig documents that calls in one
reply may share an id. Rig's own turn and index for a call are private fields of
`ExecCall`, so the index is the call's position in the `CallTools` list. That position is
stable only because the driver answers every call of the list before it calls
`next_step()` again: called in the middle of a batch, `next_step()` returns only the
calls still pending, and the positions shift. This holds for parallel tool calls too
(section 17): one `next_step()` per batch.

## 4. Events

One enum, serialised as JSON with serde. Every event struct has
`#[serde(deny_unknown_fields)]`. Rig types are stored with Rig's own serde.

```rust
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    RunStarted(RunStarted),
    RunResumed(RunResumed),
    RunSuspended(RunSuspended),
    ModelCallStarted(ModelCallStarted),
    ModelCallFinished(ModelCallFinished),
    ModelCallInterrupted(ModelCallInterrupted),
    ToolCallStarted(ToolCallStarted),
    ToolCallFinished(ToolCallFinished),
    ToolCallInterrupted(ToolCallInterrupted),
    RunFinished(RunFinished),
}

pub struct RunStarted {
    pub prompt: rig_core::completion::Message,
    pub history: Vec<rig_core::completion::Message>,
    pub spec: rig_agent::run::RunSpec,  // the run's own copy: authoritative on resume
    pub options: RunOptions,
    pub model: rig_core::completion::ModelRef, // every model call of the run goes to it
    pub versions: Versions,
    pub start: String, // 32 lowercase hex digits, drawn when the run starts (D-11)
}
pub struct Versions {
    pub rig_durable: String,   // this crate's version
    pub rig_agent: String,     // the exact rig-agent version this build pins
    pub rig_run_format: u32,   // rig_agent::run::RUN_FORMAT
}

/// Everything that steers decisions, recorded so that every resume of the run decides
/// the same way, whatever the host's options are by then.
pub struct RunOptions {
    pub restart_limit: u32,          // restarts in a row (section 6); default 5
    pub model_retry: RetryPolicy,    // for model errors Rig marks retryable
    pub tool_replay: BTreeMap<String, ToolReplay>, // overrides by tool name
}
pub struct RetryPolicy { pub max_attempts: u32, pub base_delay_ms: u64, pub max_delay_ms: u64 }

/// Written first by every driver that takes over a run with no RunFinished.
pub struct RunResumed { pub owner: String, pub epoch: u64 }

/// Written last by `suspend`: the run was stopped on purpose.
pub struct RunSuspended {}

pub struct ModelCallStarted {          // the intent of a model call
    pub turn: u32,
    pub attempt: u32,                  // 1, 2, ... within the turn
    pub model: rig_core::completion::ModelRef,
    /// The exact request. `Some` on attempt 1; `None` on a later attempt, which
    /// sends attempt 1's request again.
    pub request: Option<rig_agent::run::PreparedRequest>,
}

pub struct ModelCallFinished {         // the model call returned
    pub turn: u32,
    pub attempt: u32,
    pub outcome: ModelOutcome,
}
pub enum ModelOutcome {
    /// A whole reply, fed to AgentRun::model_response.
    Answered(rig_agent::run::ModelTurn),
    /// A streamed reply, fed to record_streamed_completion_call, then streamed_turn.
    Streamed(StreamedAnswer),
    /// The call returned an error.
    Failed(rig_core::error::ErrorReport),
}
pub struct StreamedAnswer {
    pub usage: rig_core::completion::Usage,
    pub identity: rig_core::completion::ResponseIdentity,
    pub finish_reason: Option<rig_core::completion::FinishReason>,
    pub raw: serde_json::Value,
    pub turn: rig_agent::run::streamed::StreamedTurn, // carries `cut_off`
}

/// Closes a model call that did not return: the process stopped during it (written by
/// resume), or `suspend` stopped it.
pub struct ModelCallInterrupted { pub turn: u32, pub attempt: u32 }

pub struct ToolCallStarted {           // the intent of a tool call
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    pub call_id: rig_core::message::CallId,
    pub name: String,
    pub args: String,                  // raw JSON arguments, as dispatched
    pub replay: ToolReplay,            // decided at attempt 1, never changed after
}

pub struct ToolCallFinished {          // the tool call returned
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    pub outcome: ToolOutcome,
}
pub enum ToolOutcome {
    /// What the model is told: the tool's result, or the failed result made of a
    /// dispatch error (section 7).
    Returned(rig_core::tool::ToolResult),
    /// A dispatch error that ends the run (section 7). RunFinished follows in the
    /// same transaction.
    Fatal(rig_core::error::ErrorReport),
}

/// Closes a tool call that did not return, or that was never run.
pub struct ToolCallInterrupted {
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    /// `Some`: the call is answered with this result and never run again.
    /// `None`: it runs again; attempt + 1's ToolCallStarted is in the same transaction.
    pub answer: Option<rig_core::tool::ToolResult>,
}

pub enum ToolReplay { Safe, Unsafe }

pub struct RunFinished {
    pub summary: RunSummary,  // no Rig types: readable after any Rig upgrade
    pub outcome: Result<rig_agent::run::PromptResponse, RunFailure>,
}
pub struct RunSummary { pub ok: bool, pub text: String,
                        pub input_tokens: Option<u64>, pub output_tokens: Option<u64> }
pub struct RunFailure {
    pub kind: FailureKind,
    pub message: String,
    /// The run's history when it failed, from PromptError::MaxTurns and Cancelled,
    /// so that a chat can go on from it. Empty when Rig gives none.
    pub history: Vec<rig_core::completion::Message>,
}
pub enum FailureKind {
    Model, MaxTurns, InvalidToolCall, OutputSchema, ToolDispatch, Cancelled,
    RestartLimit, Abandoned, Other,
}
```

Each stored event also carries its `seq`, its log format (section 13) and `at_ms`, the
wall-clock time from the clock. The time is for people. No decision reads it.

Invariants a reader can check:

- The first event is `RunStarted`; `RunFinished`, if present, is the last.
- Every `*CallStarted` is closed by exactly one `*CallFinished` or `*CallInterrupted`
  with the same turn, index and attempt. While tools run one at a time, an open intent
  can be followed only by `RunResumed` events.
- `RunResumed` and `RunSuspended` come only between steps, apart from the `RunResumed`
  events after an open intent.
- Attempts of one step are numbered 1, 2, 3 without gaps.

## 5. The commit rule

> An effect starts only after its intent event is durable. An effect's result is
> used only after its outcome event is durable.

In detail:

1. **Intent before effect.** A model call or tool call starts only after `append` of its
   `*CallStarted` event returned `Ok`. `Ok` means the transaction is durable
   (section 12).
2. **Outcome before use.** A model answer or tool result is fed to `AgentRun`, shown as
   committed, or followed by the next effect only after its `*CallFinished` event is
   durable. The final answer is returned to the caller only after `RunFinished` is
   durable.
3. **Outside inputs are events.** A decision that depends on anything outside the log
   (the current tool registry, the current options, the clock, a takeover) is written as
   an event before it takes effect. The tool replay class is fixed in
   `ToolCallStarted`, the request in `ModelCallStarted`, the options, model and versions
   in `RunStarted`, a takeover in `RunResumed`, and a tool found missing in
   `ToolCallInterrupted` (section 7).
4. **Only the lease holder appends** (section 11).

**Streaming.** Streamed text from the model is shown to the user as it arrives, marked
provisional, and is not recorded. If the run crashes mid-stream, that text is lost and
the call is made again. When the stream ends, the assembled turn is recorded as
`Streamed`, with the calls the reply was cut off in the middle of
(`StreamedTurn::cut_off`), and fed through Rig's streamed API,
`record_streamed_completion_call` and then `streamed_turn`. A whole reply is recorded as
`Answered` and fed through `model_response`. The two are not interchangeable:
`model_response` assumes no call was cut off, while a streamed reply that hit its output
limit can end in a call whose arguments are cut short and may still parse. The streamed
path answers such a call as cut off and never runs it. Small output limits on on-device
models make this a real case. So a streamed and an unstreamed run give different events,
and replay always feeds an answer through the path it was recorded from.

Without hooks, a tool call that the assembler rejects mid-stream is handled as in Rig's
own driver (rig-agent, `agent/engine.rs`). First, if the stream has ended and the call
is one the reply was cut off in (`cut_off_calls()`), it is kept with
`StreamedTurnAssembler::keep_pending_cut_off()` and answered as cut off; without this
check a cut-off call with a garbled name would fail the run. Otherwise the run's policy
settles it, read from the public field `RunStarted.spec.unhandled_invalid_tool_call`
(`AgentRun`'s own accessor is crate-private). `Ignore` drops the call from the turn: the
recorded `StreamedTurn` does not hold it, and `ignore_streamed_invalid_tool_call` changes
nothing in the machine, so replay need not repeat it. `Fail` resolves it with
`resolve_streamed_invalid_tool_call(&partial, &invalid, InvalidToolCallAction::fail())`,
which ends the run before the model call has an outcome; `finish` then closes the open
`ModelCallStarted` (section 6).

**Pure work** is not an effect. Building a request with `prepare_request` or asking
`next_step()` happens in memory and may happen before the previous outcome is durable,
as long as nothing is sent or shown. v0 appends one event per transaction, except where
this note pairs two: the close of an interrupted attempt with the next attempt's intent,
a missing tool's intent with its "unavailable" answer (section 7), a fatal outcome with
`RunFinished`, the close of an open call with `RunFinished` (section 6), and the close of
a model call that `suspend` dropped with `RunSuspended` (section 14). A later
optimisation may commit an outcome and the next intent together too.

**Reads made to build a request** are not effects either: `Agent::tool_definitions`,
and the retrieval it runs for retrieved tools, change nothing, and what they returned is
recorded in the request.

## 6. Replay

Replay and live running are one code path. The driver always starts from
`AgentRun::from_spec` and asks `next_step()`. At every effect it first looks at the log:
if the log holds the outcome, it uses it; if the log is exhausted, it performs the effect
under the commit rule. The machine is pure and the driver reads no other input, so the
same log always gives the same state.

`start` of a new run takes the lease, appends `RunStarted` and goes straight to `steps`.
Every other take of a run goes through `drive`:

```rust
async fn drive(&self, id: &RunId, context: ToolContext) -> Result<PromptResponse, RunError> {
    let _busy = self.busy.enter(id)?;               // RunError::Busy; a drop guard leaves
    let lease = self.acquire(id).await?;            // section 11; renewed while driving
    let result = self.drive_leased(&lease, id, &context).await;
    self.release(&lease).await;                     // on every return path, host errors too
    result
}

async fn drive_leased(&self, lease: &Lease, id: &RunId, context: &ToolContext)
    -> Result<PromptResponse, RunError>
{
    let mut raw = self.storage.load(id, Seq::ZERO).await?;
    if let Some(done) = finished(&raw)? { return done; } // decodes RunFinished only
    check_formats(&raw)?;                           // RunError::LogTooNew; decodes nothing
    let start = decode_run_started(&raw)?;          // upcast if older
    self.check_model(&start.model)?;                // RunError::ModelChanged
    // Nothing is written before this point, so a refused log is left untouched.
    self.append_resumed(lease, &mut raw).await?;    // RunResumed, pushed onto raw
    if restarts_in_a_row(&raw) >= start.options.restart_limit { // from event kinds
        return self.finish(lease, &raw, Err(RunFailure::restart_limit())).await;
    }
    let mut log = Log::decode(raw)?;                // upcast, check invariants
    let history = start.history.iter().cloned().map(Arc::new).collect();
    let mut run = AgentRun::from_spec(&start.spec, start.prompt.clone(), Some(history));
    match self.steps(&mut log, &mut run, context).await {
        Ok(response) => self.finish(lease, &log, Ok(response)).await,
        Err(Stop::Run(failure)) => self.finish(lease, &log, Err(failure)).await,
        Err(Stop::Host(error)) => Err(error),       // no RunFinished: the run stays open
    }
}

async fn steps(&self, log: &mut Log, run: &mut AgentRun, context: &ToolContext)
    -> Result<PromptResponse, Stop>
{
    loop {
        match run.next_step().map_err(Stop::run)? {
            AgentRunStep::Done(response) => return Ok(response),
            AgentRunStep::CallModel { prompt, history, turn } => {
                self.model_step(log, run, turn, prompt, history).await?
            }
            AgentRunStep::CallTools { calls } => {
                // every call of the list is answered before next_step() runs again
                for (index, call) in calls.into_iter().enumerate() {
                    match call {
                        PendingToolCall::Execute(call) => {
                            let result = self.tool_step(log, index, &call, context).await?;
                            run.answer(call.answer(result)).map_err(Stop::run)?;
                        }
                        PendingToolCall::Malformed(call) => {
                            run.answer(call.answer(None)).map_err(Stop::run)?
                        }
                        _ => return Err(Stop::Host(RunError::UnknownRigStep)), // non_exhaustive
                    }
                }
            }
        }
    }
}
```

**How a run ends.** `Stop::run` turns a `PromptError` into a `RunFailure`, keeping the
history that `MaxTurns` and `Cancelled` carry. Every error the machine returns, from
`next_step`, `model_response`, `resolve_unhandled_invalid_tool_call`, `streamed_turn`
or `answer`, ends the run with `RunFinished { Err }`, and every later resume returns
that. So does an error building a request (`prepare_request`, or the retrieval for
retrieved tools), and a fatal tool dispatch error (section 7), as in Rig's own driver.
`finish` first closes any open intent, in the same transaction as `RunFinished`: a model
call with `ModelCallInterrupted`, a tool call with
`ToolCallInterrupted { answer: Some(interrupted result) }`. That covers a run that fails
while a streamed reply is read, and a run stopped at the restart limit. Only errors about
the host return without `RunFinished`: storage errors, a lost lease, a divergence,
`Incompatible`, `LogTooNew`, `ModelChanged`, `Busy` and an unknown Rig step. The run
stays open, and the host can resume it once the cause is fixed, or abandon it. `drive`
releases the lease on every return path.

`model_step` for turn `t`:

1. Read the recorded attempts of turn `t` from the log, in order. If there are any,
   check the machine against attempt 1's request: its `chat_history`, after the
   preamble message `prepare_request` puts first, must equal the `history` and then the
   `prompt` that `next_step()` gave, compared as canonical JSON.
2. If the last attempt finished with an answer (`Answered` or `Streamed`): call
   `advertise_tools(t, request.tools)` and `set_previous_model(model)` with attempt 1's
   recorded request and the run's model. Then feed the answer through the API it was
   recorded from, and settle `NeedsResolution` with `resolve_unhandled_invalid_tool_call`
   until the outcome is `Continue` or `TurnRetried`. Return. Nothing is sent.
3. If the last attempt `Failed`: if Rig marked the error not retryable, or the turn's
   `Failed` attempts number `model_retry.max_attempts`, finish the run with `Model`.
   Crashes are not counted here; they are counted when the run is opened (below).
4. Otherwise run attempt `n + 1` live. If the last attempt `Failed`, wait out its
   backoff on the clock first. On attempt 1, get the turn's tool definitions and build
   the request with `prepare_request` for the run's model. Append `ModelCallStarted`; if
   the last attempt is open (the process stopped during it), its `ModelCallInterrupted`
   goes in the same transaction, before it. Send the request (attempt 1's on a later
   attempt), stream it or not, append `ModelCallFinished`, and go to step 2.

`tool_step` reads the call's recorded attempts in the same way and follows section 7. A
recorded `Returned` result, or the answer of a `ToolCallInterrupted`, is fed back as it
is, and nothing runs. A `Fatal` outcome is always followed by `RunFinished`, so it is
never replayed.

**Divergence.** At every step the driver checks the log against the machine. The next
recorded intent must be the one the machine asks for: a `ModelCallStarted` with the turn
`next_step()` returned and, on attempt 1, the history check of step 1; or a
`ToolCallStarted` whose index and name match the call at that index and whose arguments
are equal as canonical JSON (`to_canonical_string` on both sides, so that a change in
key order, for example from the `preserve_order` feature of `serde_json`, is not a
divergence). The history check is what makes promise 3 hold: `AgentRun` writes messages
of its own (feedback on malformed calls, "not executed" results, closures), and a Rig
version that writes them differently is caught at the next model call. `RunResumed` and
`RunSuspended` events between steps are skipped. Events left over after `Done` are also
a divergence. On a divergence the driver appends nothing more (the take's `RunResumed`
is already written) and returns `RunError::Divergence { seq, expected, found }`. The host can then leave the run or
abandon it. A divergence means the log is damaged, or the run was written by a version
of Rig or of this crate whose machine behaves differently (section 13).

**Crash loops.** Every take through `drive` that passes the format and model checks
appends `RunResumed` before it decodes the rest of the log. The restarts in a row are the
`RunResumed` events since the last `RunStarted`, `ModelCallFinished` or
`ToolCallFinished`, not counting a `RunResumed` that directly follows a `RunSuspended`.
They are counted from the stored event kinds, so a crash anywhere after the checks
counts, also one while the log is decoded or before any intent is written. A crash while
`RunStarted` itself is decoded is not counted; that is one small struct every build must
read anyway. When the restarts reach `restart_limit`, the run ends instead of running
again: `finish` closes any open intent and appends `RunFinished { Err(RestartLimit) }`,
in one transaction. A committed outcome starts the count over, as in Pi Durable (README,
"Failures and Recovery"). A `ToolCallInterrupted { answer: Some(..) }` answers a call too
but does not start the count over: on purpose, only an effect that returned does, which
keeps the count a matter of event kinds. A model call that was interrupted is sent again
at once and counts only as a restart, not against `model_retry`.

A take that stops with a divergence or as `Incompatible` has written its `RunResumed`,
so it counts: a host that keeps retrying such a run ends it with `RestartLimit` after
`restart_limit` tries. One exception: while a submitted call is pending (section 31.8),
such a take is not a restart, and it is `DurableOptions::pending_restart_limit` that
ends the run. A take refused as `LogTooNew` or `ModelChanged` writes nothing and
does not count, so a host that opens before its on-device model is registered does not
use up the run's restarts.

**What is not replayed.** A finished run is never replayed; its `RunFinished` is the
answer. A run is never replayed from a saved `AgentRun`: Rig refuses a saved run of
another `RUN_FORMAT`, while the events can still be read. A snapshot of the `AgentRun`
to shorten replay is a later optimisation (D-14, log compaction). v0 runs are short.

## 7. Tool calls: replay classes and idempotency keys

When a tool call's intent is first written, its replay class is fixed:

- What the run's `options.tool_replay` says for the tool, when it names it. The
  override wins both ways: `Safe` for a tool that states nothing, and `Unsafe` for one
  whose annotations the host does not trust (section 17).
- Else `Safe` if the tool's advertised `ToolDefinition` (recorded in the turn's request)
  says `read_only_hint: true` or `idempotent_hint: true`. These are Rig's tool
  annotations, which follow MCP's. Rig's own `Touches::Reads` reads the same way: "run
  again after a restart".
- Else `Unsafe`, including when nothing is stated.

Every attempt of a call gets the same `IdempotencyKey` in its `ToolContext`, beside the
host's inbound context. A tool that changes something outside the app passes the key on
(for example as an HTTP `Idempotency-Key`), or records the keys it has applied, and only
then declares `idempotent_hint: true`. The declaration is the tool's promise that a
second call with the same key and arguments has no further effect. Attempts of a `Safe`
call may also overlap: a dropped future does not stop work a tool spawned, and a frozen
worker may run a call that a new worker runs again (section 11). The promise must hold
for calls with the same key that run at the same time, not only one after another.

**Running a call.** The tool is resolved in the turn's catalog (section 2.2). If it is
not registered now, it is not run: the call is answered with an "unavailable" failed
result, recorded as `ToolCallInterrupted { answer: Some(unavailable) }`, with a
`ToolCallStarted` in the same transaction when no attempt was started yet. A durable run
can outlive an app update that removes a tool, and the model can work around a missing
tool. Otherwise the driver appends `ToolCallStarted` and calls the tool.
`ToolHandle::call` returns `Result<ToolAnswer, ErrorReport>`. An `Err` is mapped as
Rig's own driver maps it (rig-agent, `agent/engine.rs`):

| `ErrorReport::kind` | Recorded as | The run |
|---|---|---|
| `Denied` (a layer refused the call) | `Returned(ToolResult::failed(report.refused().into()))` | goes on; the model sees a refusal |
| `HandlerUnavailable`, `Divergence` | `Fatal(report)` | ends, `ToolDispatch` |
| `Cancelled` | `Fatal(report)` | ends, `Cancelled` |
| any other | `Returned(ToolResult::failed(report.into()))` | goes on; the model sees a failure |

So two missing-tool cases differ, as they do in Rig's own driver: a tool missing from the
turn's catalog is answered "unavailable" and the run goes on, while a tool in the catalog
whose handler is missing from the handler table fails at dispatch with
`HandlerUnavailable`, which ends the run.

A tool that returns a failed `ToolResult` is not a crash either: it is recorded as
`Returned` and the model sees it, as in a run without rig-durable. What a tool publishes
into its context (`ToolAnswer::context`) is not recorded: `ExecCall::answer` takes only
the result, and without hooks nothing reads it.

On resume, an open tool intent is closed like this:

| Class | Tool registered now | What resume appends | Then |
|---|---|---|---|
| `Safe` | yes | `ToolCallInterrupted { answer: None }` and `ToolCallStarted { attempt + 1 }`, in one transaction | The tool runs again with the same key |
| `Unsafe` | either | `ToolCallInterrupted { answer: Some(interrupted result) }` | The model gets the result; the call is not run again |
| `Safe` | no | `ToolCallInterrupted { answer: Some(unavailable result) }` | The model gets the result |

A `Safe` tool that crashes the app every time is stopped by the restart count of
section 6, like any other crash loop.

The interrupted result is a failed `ToolResult` the model sees:

```rust
ToolResult::failed(
    ToolExecutionError::new(ToolErrorKind::Other, "interrupted").with_model_feedback(
        "The app stopped while `append_to_note` was running. It may or may not have \
         taken effect, and it was not run again. Check before trying again.",
    ),
)
```

It is written into the log once, so a later change to the wording does not change the
history of runs already written. The unavailable result is built the same way.

Model calls have no idempotency key. A model call has no side effect outside the run, so
it is always safe to send again. On-device models make that cheap; a paid API would
charge again for the repeated call.

## 8. The events of a run with two tool calls

This is the sequence the D-05 check compares against. The agent has two tools, both
registered with `AgentBuilder` as Rig tools:

- `search_notes(query)`, annotated `read_only_hint: true`;
- `append_to_note(note, text)`, with no annotations.

The prompt is "Find my notes on Lisbon and add a link to them in Trip plan". The model
calls both tools in its first reply and answers in its second. Tools run one at a time,
in the order of the reply. The run is started with `start`, so the model calls are not
streamed. Run id `r1`.

| seq | Event | Fields that matter |
|---|---|---|
| 1 | `RunStarted` | prompt, history `[]`, spec (with `max_turns: Some(3)`), options, model `default`, versions |
| 2 | `ModelCallStarted` | turn 1, attempt 1, request with both tool definitions |
| 3 | `ModelCallFinished` | turn 1, attempt 1, `Answered`: two tool calls |
| 4 | `ToolCallStarted` | turn 1, index 0, attempt 1, `search_notes`, `{"query":"Lisbon"}`, `Safe` |
| 5 | `ToolCallFinished` | turn 1, index 0, attempt 1, `Returned`: two note names |
| 6 | `ToolCallStarted` | turn 1, index 1, attempt 1, `append_to_note`, `{"note":"Trip plan","text":"..."}`, `Unsafe` |
| 7 | `ToolCallFinished` | turn 1, index 1, attempt 1, `Returned`: ok |
| 8 | `ModelCallStarted` | turn 2, attempt 1, request ending in the two tool results |
| 9 | `ModelCallFinished` | turn 2, attempt 1, `Answered`: text |
| 10 | `RunFinished` | summary, `Ok(PromptResponse)` |

The idempotency keys are `r1/1/0` and `r1/1/1`. Started with `stream`, the same run
records `Streamed` in place of `Answered` at seq 3 and 9.

## 9. Worked example: a crash during a model call

Same run as section 8. The on-device model runs out of memory during the turn 2 call and
the operating system kills the app. The log on disk:

| seq | Event |
|---|---|
| 1-7 | as in section 8 |
| 8 | `ModelCallStarted { turn: 2, attempt: 1, request: Some(..) }` |

The app restarts. It asks `open_runs()`, finds `r1`, and calls `resume(r1, context)`:

1. `acquire(r1)` takes the lease. With a fresh owner id per process, the default, the
   restarted app has a new id and waits until the dead process's lease expires (at most
   `ttl`, 30 s). A browser app whose OPFS database admits one tab can use a stable id
   with `reclaim_own_leases` and takes the lease back at once (section 11). Either way
   the epoch goes up by one.
2. `load(r1, Seq::ZERO)` returns events 1 to 8. No `RunFinished`, every event's format
   is one this build reads, and the run's model `default` is still registered. The
   driver appends `RunResumed { owner, epoch }` as event 9. Restarts in a row: one
   (event 9; the last outcome is event 7). The limit is 5.
3. The log is decoded and `AgentRun::from_spec` builds the machine from event 1.
4. `next_step()` returns `CallModel { turn: 1 }`. The log holds attempt 1 of turn 1,
   `Answered` (events 2, 3), and its request's history matches the machine's. The
   driver calls `advertise_tools`, `set_previous_model` and `model_response` with the
   recorded data. Nothing is sent.
5. `next_step()` returns `CallTools` with two calls. Index 0 matches event 4 and is
   answered with event 5's result. Index 1 matches event 6 and is answered with event
   7's result. No tool runs.
6. `next_step()` returns `CallModel { turn: 2 }`. Event 8 matches, its history check
   passes, and it is open. The driver appends, in one transaction,
   `ModelCallInterrupted { turn: 2, attempt: 1 }` as event 10 and
   `ModelCallStarted { turn: 2, attempt: 2, request: None }` as event 11. It sends
   attempt 1's request again and on the answer appends
   `ModelCallFinished { turn: 2, attempt: 2, Answered }` as event 12. `model_response`
   is called.
7. `next_step()` returns `Done`. `RunFinished` is appended as event 13 and the answer is
   returned. The lease is released.

If the model crashes the app on that request every time, each start appends a
`RunResumed`, closes the open attempt and starts the next, and no outcome is committed in
between. At the fifth start in a row the count reaches the limit: the driver closes
the open attempt and appends `RunFinished { Err(RestartLimit) }` instead of sending the
request again. The user sees an error, not an app that dies at every start.

If the host had called `suspend(r1)` when the app left the foreground, the call would
have been closed with `ModelCallInterrupted` and `RunSuspended` appended. The next
`RunResumed` follows a `RunSuspended` and is not counted. A suspended run is not running,
so a kill of the app in the background interrupts nothing.

## 10. Worked example: a crash during a tool call

Same run. This time the app is killed while `append_to_note` runs. The log on disk:

| seq | Event |
|---|---|
| 1-5 | as in section 8 |
| 6 | `ToolCallStarted { turn: 1, index: 1, attempt: 1, name: "append_to_note", replay: Unsafe }` |

`resume(r1, context)` appends `RunResumed` as event 7, then replays events 1 to 5 as in
section 9: the model's first reply and the `search_notes` result come from the log, and
`search_notes` does not run again. Then the `CallTools` step reaches index 1, which
matches event 6, and event 6 is open.

**`append_to_note` is `Unsafe`.** The text may already be in the note. The driver
appends:

| seq | Event |
|---|---|
| 8 | `ToolCallInterrupted { turn: 1, index: 1, attempt: 1, answer: Some(interrupted result) }` |

and answers the call with that result. The tool does not run again. The driver goes on
live: event 9 is `ModelCallStarted { turn: 2 }`, and the model reads that the append was
interrupted. It can read the note and decide whether to append again, which would be a
new call with a new key. From event 9 on, the run goes on as in section 8.

**If the tool were declared idempotent.** Say the tool is
`set_note_property(note, key, value)` instead, annotated `idempotent_hint: true`, so
event 6 says `replay: Safe`. The driver appends, in one transaction:

| seq | Event |
|---|---|
| 8 | `ToolCallInterrupted { turn: 1, index: 1, attempt: 1, answer: None }` |
| 9 | `ToolCallStarted { turn: 1, index: 1, attempt: 2, ... }` |

and runs the tool again with the same key `r1/1/1`. Setting a property to the same value
twice leaves the note as setting it once. Event 10 is `ToolCallFinished { attempt: 2,
Returned }`, and the run goes on from `ModelCallStarted { turn: 2 }`.

**If the app is killed after the tool returned, before its outcome was written.** The
log on disk is again events 1 to 6, so resume cannot tell this case from the first. That
is why an unsafe tool is never run again: here the note already has the text, and the
model is told "may or may not have taken effect". The tool's own result is lost; for a
tool that creates something, the model may have to look for it.

## 11. Leases

A lease says which worker drives a run. It is a row next to the log, not an event.

```rust
pub struct Fence { pub owner: String, pub epoch: u64 }
pub struct Lease { pub run: RunId, pub fence: Fence, pub expires_at_ms: u64 }
pub enum Acquired { Taken(Lease), Held { owner: String, expires_at_ms: u64 } }
```

- `acquire(run, owner, ttl, now, reclaim)` takes the lease when there is none, when it
  has expired or was released, or, only when `reclaim` is true, when `owner` already
  holds it. Every take raises the epoch by one.
- `renew(lease, ttl, now)` extends the lease if the row still holds its owner and epoch.
  It succeeds after expiry as long as nobody took the lease meanwhile.
- `release(lease)` ends the lease and keeps the row with its epoch.
- `append` checks, in the same transaction as the insert, that the row still holds the
  caller's owner and epoch. A worker whose lease was taken over gets `Fenced` and stops.
  Expiry is never checked at append: only a takeover fences, and a takeover always
  changes the epoch.

**The epoch of a run never decreases.** A lease row is never deleted, not by `release`
and not by `delete` (section 12). If it were, the next take would be epoch 1 again, and a
frozen worker holding an old `Fence { owner, epoch: 1 }` would pass the fence check.
D-04 tests this across release, a new take, and delete.

**Safety never depends on clocks.** The clock and the `ttl` decide only when a waiting
worker may take a run over. Whether an append is accepted depends only on the epoch and
the last seq, both read in the append's own transaction. Promise 2 depends on neither
(below).

While a run is driven, the driver renews every `ttl / 3`. Renewal runs beside the
whole take (`futures::future::select`, the take polled first), with the clock's `sleep`
as the timer (section 26). If a renewal finds the lease taken, the driver drops the take
where it is and returns `RunError::LeaseLost`; a renewal that fails is tried again until
the lease expires. A worker waiting for a held lease asks again at its expiry or after a
third of the TTL. Default `ttl`: 30 s. A step that blocks its thread, such as inference
in the same thread or a slow fsync, delays renewal, and the lease may expire. That is
safe: expiry is not checked at append, so the worker goes on until another one takes
the run, and from then on it is fenced.

**Owner ids.** By default (`DurableOptions::owner: None`) each process uses a fresh
random owner id, and the driver always passes `reclaim = true`. That is always safe: no
other process has the id, and inside the process the set of runs being driven, kept with
a drop guard, answers a second `resume` of the same run with `RunError::Busy`. So a run
whose future was dropped can be resumed in the same process at once, and a lease
excludes every other process, including a second copy of the app. After a crash the
restarted process has a new id and waits out the dead process's lease, at most `ttl`,
before it resumes.

A host may instead give a stable owner id, for example one per installation. It then
sets `reclaim_own_leases` only if it knows no other process can use the database: after a
crash, the restarted app takes its own lease back at once, with a new epoch that fences
anything the old process might still write. That knowledge must come from a lock. In a
browser it comes from the OPFS database itself, where the sync-access-handle VFS lets
only one worker open the database (D-09 confirmed it, section 23), or from a Web
Lock, as Pi Durable advises for IndexedDB. Natively it comes from SQLite's `locking_mode = EXCLUSIVE` or a
lock file. Without such a lock, two processes with one id would take the run from each
other at every step: promise 2 would still hold, but each in-flight `Unsafe` call would be
answered "interrupted".

**Why leases do not carry promise 2.** Promise 2 rests on the commit rule and on never
running an `Unsafe` call again, not on lease timing. Take worker A, frozen by the
operating system between appending a tool's intent and running it. Its lease expires and
worker B takes the run. B finds the open intent and, for an `Unsafe` call, closes it as
interrupted without running it. When A wakes, it runs the tool once and then fails to
append (`Fenced`). The tool ran once, and the log says "may or may not have taken
effect", which is true. For a `Safe` call both may run it, with the same key, possibly at
the same time (section 7). Leases keep two workers from doing the same work and keep the
log in one order. Fencing keeps a late worker out of the log.

## 12. Storage

Storage stores encoded events and lease rows. It does not decode events: decoding and
upcasting happen once, in the crate. This replaces the sketch in TASKS.md: `append` is
fenced and checked against the last `Seq`, the clock is passed in so tests can control
time, finished runs can be deleted, and the futures are `Send` on native targets
(section 14).

```rust
use rig_core::wasm_compat::{WasmBoxedFuture as BoxFuture, WasmCompatSend, WasmCompatSync};

pub struct NewEvent { pub format: u16, pub kind: &'static str, pub at_ms: u64, pub body: String }
pub struct StoredEvent { pub seq: Seq, pub format: u16, pub kind: String, pub at_ms: u64, pub body: String }

pub trait Storage: WasmCompatSend + WasmCompatSync {
    /// Appends `events` as `after + 1 ..` in one transaction, if the lease row holds
    /// `fence` and the run's last seq is `after`. When this returns Ok, the events are
    /// durable. Returns the last seq.
    fn append<'a>(&'a self, run: &'a RunId, fence: &'a Fence, after: Seq, events: &'a [NewEvent])
        -> BoxFuture<'a, Result<Seq, StorageError>>;
    /// The events after `after`, in seq order.
    fn load<'a>(&'a self, run: &'a RunId, after: Seq) -> BoxFuture<'a, Result<Vec<StoredEvent>, StorageError>>;
    fn acquire<'a>(&'a self, run: &'a RunId, owner: &'a str, ttl_ms: u64, now_ms: u64, reclaim: bool)
        -> BoxFuture<'a, Result<Acquired, StorageError>>;
    /// `None` when the lease was taken by someone else.
    fn renew<'a>(&'a self, lease: &'a Lease, ttl_ms: u64, now_ms: u64)
        -> BoxFuture<'a, Result<Option<Lease>, StorageError>>;
    /// Ends the lease; keeps the row and its epoch.
    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Deletes the events of a run whose last event is `run_finished`, and refuses any
    /// other run with `NotFinished`. Ok for an unknown run. Keeps its lease row.
    fn delete<'a>(&'a self, run: &'a RunId) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Runs whose last event is not `run_finished`.
    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>>;
}

pub enum StorageError {
    Fenced,                    // the lease row holds another owner or epoch
    Conflict { last: Seq },    // `after` was not the last seq
    NotFinished,               // `delete` of a run without RunFinished
    Backend(Box<dyn std::error::Error + Send + Sync>),
}
```

On Wasm a JavaScript error is neither `Send` nor an `Error`, so the browser backend puts
its text into `Backend` (a note for D-09).

The SQLite backends share one schema:

```sql
CREATE TABLE events (
  run TEXT NOT NULL, seq INTEGER NOT NULL, format INTEGER NOT NULL,
  kind TEXT NOT NULL, at_ms INTEGER NOT NULL, body TEXT NOT NULL,
  PRIMARY KEY (run, seq)) WITHOUT ROWID;
CREATE TABLE leases (            -- rows are never deleted (section 11)
  run TEXT PRIMARY KEY, owner TEXT NOT NULL, epoch INTEGER NOT NULL,
  expires_at_ms INTEGER NOT NULL) WITHOUT ROWID;  -- release sets expires_at_ms to 0
```

`append` is one `BEGIN IMMEDIATE ... COMMIT`: read the lease row and `max(seq)`, check
both, insert. `PRAGMA user_version` holds the schema version, and each backend migrates
its own tables.

**Durability is per backend.** Every backend must return `Ok` from `append` only after a
durable commit. The native backend uses `journal_mode = WAL` with `synchronous = FULL`,
so an event survives a power cut as well as a process crash. The browser backend sets
the journal mode its VFS supports. WAL needs shared memory, which the OPFS VFSs of
SQLite on Wasm lack outside exclusive locking mode, so it may use a rollback journal
instead; this is from the SQLite documentation and is not yet checked against
`sqlite-wasm-rs`. Whether an OPFS commit survives a power cut, and not only a crash of
the tab, depends on how the browser flushes the file. D-09 tests what it can and the
README states the result. This note makes no power-cut claim for the browser.

A storage error during a run stops the run (`RunError::Storage`). The driver does not
retry: everything committed is consistent, and `resume` continues from it. Pi Durable
treats storage errors the same way (README, "Errors", rule 1).

The log holds prompts, note text and tool results in plain text, as Rig's own saved runs
do. It stays on the device and is never synced. Protecting the database file at rest is
the host's job, and so is deciding when a finished run is deleted, for example when its
chat is deleted. A `RunId` finds its run only until then: a `start` with the id of a
deleted run starts a new run from the beginning. Inbound `ToolContext` values, which may hold credentials, are never
recorded.

## 13. Log versioning

Three things have versions.

**rig-durable's own event structs.** `LOG_FORMAT: u16`, 1 at first, is stored on every
event. It changes whenever one of this crate's event structs changes in any way. Readers
refuse unknown event kinds and unknown fields in these structs. On reading an event:

| Stored format | What the reader does |
|---|---|
| equal to `LOG_FORMAT` | decode |
| older | decode with that format's structs, then upcast in memory, one version at a time, to the current structs |
| newer | refuse the run (`RunError::LogTooNew`) before writing anything, and leave it untouched; `abandon` refuses it too |

Stored events are never rewritten. A run refused as too new stays as it is, so a newer
build can still read it. This is Pi Durable's rule for documents and tasks (spec 3.6 and
5.1), applied to events.

**Rig's types inside events.** `Message`, `RunSpec`, `PreparedRequest`, `ModelTurn`,
`StreamedTurn`, `ToolResult`, `ErrorReport` and `PromptResponse` are stored with Rig's
serde, which can change when Rig changes. Only one Rig version is linked into a build,
so these parts cannot be decoded with an older version's types and upcast, and
`LOG_FORMAT` does not cover them. `RunStarted.versions` records the rig-durable and
rig-agent versions and Rig's `RUN_FORMAT`. `RUN_FORMAT` alone would not be enough: it
versions Rig's saved `AgentRun`, which the log never holds, and Rig's serde can change
without it. `RunSpec` even fills missing fields with defaults, so it decodes silently
across versions. The rules:

- An unfinished run written with another rig-agent version is still resumed from its
  events. If they decode and replay without divergence, including the history check of
  section 6, it continues; if not, it stops with `RunError::Incompatible` and the host
  may abandon it.
- A finished run is read from `RunFinished.summary`, which holds no Rig types and stays
  readable after any upgrade. Its `outcome` is decoded only when asked for.
- Upgrading Rig is a decision for a release. CI keeps logs written by the previous
  release as fixtures (finished and unfinished, streamed and not) and a test decodes and
  resumes them, so it fails on a Rig upgrade that changes the encoding of a stored Rig
  type. The release then either keeps its Rig version, or ships knowing that unfinished
  runs of the old version will stop as `Incompatible`, and says so in its changelog.

**The table schema.** `PRAGMA user_version`, per backend, as in section 12.

## 14. The async model on Wasm

The crate has one code path for native and for `wasm32-unknown-unknown`. It uses Rig's
own bounds, so its bounds always match Rig's:

- `WasmCompatSend` and `WasmCompatSync` are `Send` and `Sync` on native targets and
  empty on `target_family = "wasm"`. `WasmBoxedFuture` is `Send` on native only.
  `rig-http` refuses threaded Wasm (`+atomics`) at compile time, so rig-durable does
  too.
- `Storage` returns `WasmBoxedFuture`, and `stream()` returns a `Stream` that is
  `WasmCompatSend`. Natively, `DurableAgent::resume(..)` is a `Send` future that a host
  can `tokio::spawn`, mixing freely with Rig's handler futures, which are `Send`
  natively. The TASKS.md sketch used `#[async_trait(?Send)]` everywhere, which would
  make the run future `!Send` on native targets too and force native hosts onto a local
  executor. Boxed futures also keep `dyn Storage` usable.
- In the browser nothing is `Send`. A backend may hold `Rc<RefCell<..>>`; a run is
  started with `wasm_bindgen_futures::spawn_local`.
- **In the browser everything runs in one dedicated worker**: the `DurableAgent`, the
  agent with its model and tools, and the storage. The OPFS VFS needs a worker, because
  OPFS sync access handles exist only there, and with everything in one worker a storage
  call is a plain function call. A host that keeps the agent on the main thread would
  need a `Storage` that forwards calls to the worker by messages; v0 does not offer one.
- No executor is required. The timer and the clock come from `DurableOptions::clock`,
  by default `rig_core::wasm_compat::sleep` (a timer thread natively, `setTimeout` in a
  browser) and `rig_core::now_ms()`, because `std::time::SystemTime::now()` panics on
  `wasm32-unknown-unknown`. Tests pass their own clock to drive lease expiry and
  backoff.
- Inside one run, work is concurrent but not parallel: lease renewal and the current
  step are polled together with `futures::future::select`. Nothing is spawned.
- SQLite calls are synchronous and short. Natively the backend keeps
  `Mutex<rusqlite::Connection>` (a `Connection` is `Send` but not `Sync`) and never holds
  the guard across an `.await`. A transaction runs inside one poll, so two runs' futures
  can never interleave inside a transaction on either target. With
  `synchronous = FULL` a commit waits for an fsync, which can block the executor's
  thread for milliseconds. There are a few commits per step, next to model calls that
  take seconds, so v0 makes them inline; a native host that minds can wrap the backend
  to run them with `spawn_blocking`, which the boxed futures allow.
- Never hold a `RefCell` borrow or a mutex guard across an `.await`.
- Dropping a run's future drops the effect in flight, and Rig cancels a dispatch when
  its future is dropped. The outcome is not committed, so a drop is the same as a crash
  at that point, and `resume` handles it. `suspend` is the clean stop: it lets a running
  tool finish, closes a running model call with `ModelCallInterrupted`, appends
  `RunSuspended`, and releases the lease. A tool still running after a grace period is
  dropped, nothing more is written, and the stop then counts as a crash at that point.

## 15. Where the kill tests cut a run

D-06 and D-07 kill a run at every boundary. A kill drops the run's future and the
in-memory state, then calls `resume` on the same storage. Dropping a future can cut only
between appends; it cannot make an append fail. So the in-memory backend of D-03 takes
faults to inject: an append that fails without committing, and an append that commits
and then returns an error. Each effect has three cut points:

- **K1**, during the append of its intent, which then does not commit (an injected
  fault). Resume sees no intent and runs the step as new.
- **K2**, after the intent committed and before the effect starts. Resume finds an open
  intent: a model call or `Safe` tool runs again, an `Unsafe` tool is answered
  "interrupted" though it never ran.
- **K3**, after the effect and before its outcome commits. Resume cannot tell K3 from
  K2, which is the case promise 2 is built for.

The tests also cut before and after `RunStarted`, after `RunResumed`, inside each
two-event transaction (which must leave both events or neither), between an outcome and
the next intent, before and after `RunFinished`, and during `suspend`. An append that
commits and then reports an error must resume to the same state as one that reported
`Ok`.

The tests count each tool's executions. They pass when every killed run ends with the
same `PromptResponse` as an unbroken run, except where an `Unsafe` call was interrupted
(the model is told) or the restart limit was reached; when no `Unsafe` tool ever ran
twice; and when every rerun of a `Safe` tool had the same key.

## 16. What is taken from Pi Durable, and what differs

Taken:

| Pi Durable | Where | rig-durable |
|---|---|---|
| Commit intent, perform the effect, commit the outcome ("effect sandwich") | spec 5.2 | Section 5 |
| Nothing is shown before its commit is stored | README "Concepts"; spec 1 | Section 5, rule 2 |
| A tool call's intent is committed before `execute()`; after a crash it reruns only if declared `replay: "safe"`, otherwise the model gets an `interrupted` error result | README "Tools"; spec 8.4 | Section 7, with the safe declaration read from Rig's tool annotations |
| A request stopped by a close is sent again with the same committed messages and the same pinned model and settings | README "Failures and Recovery"; spec 8.3 | `ModelCallStarted.request`, sent again unchanged after `suspend`, and after a crash too (section 9) |
| A crash loop is capped: each open of work a crash cut off is counted, a newly committed state starts the count over, and at `restartLimit` the work ends | README "Failures and Recovery"; spec 5.4 | `RunResumed` counted since the last outcome, `restart_limit` (section 6) |
| A close is not a crash and is not counted | README "Failures and Recovery"; spec 5.4 | `RunSuspended` |
| Tool idempotency keys, kept stable across reruns, for external calls | README "Tools that park"; spec 12 | `IdempotencyKey` (section 7) |
| Nested calls are found again by position or explicit key after a rerun | README "Calling tools from tools" | Calls are named by turn and index |
| Retried submissions with the same `requestId` find the same submission | README "Persist and Resume" | A caller-chosen `RunId`; `start` of an existing run resumes it |
| Stored version older than the code: migrate; newer: refuse and leave it | spec 3.6, 5.1 | Section 13 |
| A storage error fails the session; reopening recovers from what was committed | README "Errors" | Section 12 |
| One conformance suite that every storage backend runs | README "Storage" | D-04 |

Differs:

| Pi Durable | rig-durable | Why |
|---|---|---|
| Commits whole task records with checkpoints, documents and transcript entries; its spec lists "a semantic event journal" as a non-goal (spec 13) | An append-only event log; state is rebuilt by feeding the log to Rig's pure `AgentRun` | Rig already has the pure machine, so the log only has to hold its inputs |
| A full harness: conversations, tasks, sleep and signals, parked tools, subagents, compaction, forks, extensions, code mode | One agent run, model and tool calls only | v0 scope; forks, compaction and long tool calls are D-14 items |
| One process writes a storage; no cross-process locking (README "Storage") | A lease per run with an epoch that fences `append` | The task plan asks that a second worker cannot take a leased run |
| SQLite in WAL mode with `synchronous = NORMAL`; the newest commits may be lost on power failure (README "Storage") | `synchronous = FULL` natively | With `NORMAL` a power cut can lose an intent whose tool already ran, and the tool would run again |
| A model request the host died during is a failed attempt under `settings.retry`; after the backoff the retry prepares the request again (README "Failures and Recovery"; spec 8.3) | Attempt 1's request is sent again at once, unchanged; counted only as a restart, not against `model_retry` | A crashed on-device model usually ran out of memory, which waiting does not fix, and the restart count already caps the loop. One request per turn keeps replay simple |
| Commits throttled partial model output, so a crash keeps it as an aborted entry (spec 8.3) | Streamed text is never recorded | Simpler, and the repeated call produces it again |
| A tool declares `replay: "safe"` in its own definition | Read from Rig's `read_only_hint` and `idempotent_hint`, with per-run overrides | Rig and MCP tools already carry these annotations |
| A tool mints its own idempotency key and memoizes it (`api.memo`, first writer wins) | The driver derives the key from run, turn and index and hands it to the tool | Derived keys need no extra write before the external call |
| The restart count is a field on the task record | Counted from the `RunResumed` events in the log | The log stays self-describing |
| Group commit of many commits per storage call | One transaction per event in v0, two where section 5 pairs them | Simplicity first; batching is an optimisation |

## 17. Not in v0

- Rig agent hooks, dynamic context and conversation memory (section 2.4).
- Parallel tool calls. The design allows them: the intents of a batch, from one
  `next_step()` (section 3), are appended in one transaction, the calls run together,
  and each outcome is appended when it comes. Answers are keyed by index, so the order
  they arrive in does not matter.
- Snapshots of the `AgentRun` and log compaction (D-14).
- Storing the inputs of a request instead of the whole request. Today every turn's
  `ModelCallStarted` holds the full history, so a log grows with the square of the
  turns. For runs of tens of turns with on-device context windows this is a few
  megabytes at most. D-14 can store the cut-off and the pinned inputs instead, as Pi
  Durable does (spec 8.3), and rebuild the request with `prepare_request`.
- A `Storage` that forwards calls from the main thread to a worker (section 14).
- MCP tools (D-13). They go through the same tool path; their annotations come from the
  MCP server, so a host may want to trust `idempotent_hint` only for servers it knows. Done in
  D-13: section 29.

## 18. Decisions for the owner

1. **Hooks, dynamic context and memory.** v0 drives `AgentRun` itself, so it refuses
   agents with `AgentHook`s or dynamic context and ignores conversation memory. The
   other way that keeps them, wrapping the effects the stock driver pins (section 2.3),
   makes replay depend on hooks choosing the same way again and has no stable
   idempotency key. **Recommendation:** refuse them in v0; propose the upstream changes
   of section 2.4 to Rig; support hooks once they land, recording each hook decision as
   an event.
2. **Default `restart_limit`.** Only restarts with no committed outcome between them
   count, and a resume after `suspend` does not. A long run that makes progress between
   kills is therefore never ended by them, but one long on-device generation killed
   `restart_limit` times in a row is. **Recommendation:** 5, Pi Durable's default, and
   the README tells mobile hosts to call `suspend` when the app leaves the foreground, so
   that the operating system's kills of background apps are not counted.
3. **`synchronous = FULL` natively.** One fsync per transaction, a few per step.
   **Recommendation:** keep it. It costs little next to on-device inference, and with
   `NORMAL` a power cut can lose a committed intent whose `Unsafe` tool already ran,
   which would then run again. Browser durability is measured in D-09, not promised.

## 19. Review

The note was reviewed once by the advisor before merge. Each point and what was done:

| # | Point | Done |
|---|---|---|
| 1 | Blocking. `snapshot()` holds only always-exposed tools, so retrieved tools cannot be dispatched; the retrieval query must match Rig's driver | Fixed: `snapshot_with_dynamic` with the turn's recorded tool names, and Rig's retrieval query (sections 2.2, 2.4) |
| 2 | Blocking. `model_response` drops cut-off calls; streamed replies need the streamed API, and the events must carry it | Fixed: `ModelOutcome::Streamed(StreamedAnswer)` replayed through `record_streamed_completion_call` and `streamed_turn`; the "same events" claim is gone; mid-stream invalid calls follow the run's policy (sections 4, 5) |
| 3 | Blocking. `release` must keep the epoch; one stable owner id lets two processes hijack a run; say that safety does not depend on clocks | Fixed: rows never deleted, the epoch never decreases; per-process owner ids by default, `reclaim` only with a lock; stated (sections 11, 12) |
| 4 | Blocking. Machine errors other than from `next_step` leave a run open forever; `NeedsResolution` must loop; dispatch errors have no place | Fixed: every machine error ends in `RunFinished { Err }`, only host errors do not; the loop; `ToolOutcome::Fatal` and Rig's mapping table; missing tools and request-building errors specified (sections 4, 6, 7) |
| 5 | Promise 2 holds in every window tried | No change |
| 6 | Promise 1 overclaims | Fixed: "Nothing committed is lost", naming what is lost (section 1) |
| 7 | Promise 3 is not checked by the divergence test | Fixed: the history of every model call is compared with the recorded request (section 6) |
| 8 | Compare tool arguments as JSON values | Fixed: canonical JSON with `to_canonical_string` (section 6) |
| 9 | State between resume's close of a `Safe` call and the next attempt | Fixed: the close and the next intent are one transaction, for tools and for model calls (sections 6, 7) |
| 10 | Crashes before an intent or during load are not counted; mobile kills; `Suspended` and the count | Fixed: `RunResumed` before decoding, counted from kinds, reset by an outcome, not counted after `RunSuspended`. Default changed to 5; owner decision 2 (sections 6, 18) |
| 11 | `Safe` attempts may overlap | Fixed: the tool contract covers concurrent calls (section 7) |
| 12 | The index is stable only with one `next_step()` per batch | Fixed: invariant stated (section 3) |
| 13 | The stock-driver alternative is a false dichotomy | Fixed: the third way is described and rejected; decision 1 reworded (sections 2.3, 18) |
| 14 | Missing costs: unforced output tool, per-run tool context, telemetry, retrieval not seen by a `Recorder` | Fixed: listed; `unforce_output_tool` copied; `ToolContext` is a parameter of `start` and `resume` (sections 2.4, 2.5) |
| 15 | Drift between Rig releases | Fixed: exact pin and a differential test in D-05 (section 2.2) |
| 16 | Resuming with a different agent | Fixed: the run's model label must still be bound, else `ModelChanged`; every attempt goes to the run's model (section 6) |
| 17 | `RUN_FORMAT` is a weak proxy | Fixed: `RunStarted.versions` records rig-durable and rig-agent versions (sections 4, 13) |
| 18 | Embedded Rig types cannot be upcast | Fixed: `LOG_FORMAT` covers only this crate's structs; Rig compatibility is shown by a fixture test in CI (section 13) |
| 19 | A finished run may become unreadable after a Rig upgrade | Fixed: `RunSummary` without Rig types (sections 4, 13) |
| 20 | `RunFailure` drops partial history | Fixed: `RunFailure.history` (section 4) |
| 21 | TASKS.md still says "`?Send`" for D-02 | Fixed in TASKS.md; issue #2 to be updated |
| 22 | WAL is likely unavailable on OPFS; power-cut claim unverified there | Fixed: journal mode per backend, requirement stated as "durable on `Ok`", no browser power-cut claim (section 12) |
| 23 | Where `DurableAgent` runs in the browser | Fixed: everything in one dedicated worker (section 14) |
| 24 | JS errors in `Backend` | Noted for D-09 (section 12) |
| 25 | Renewal starved by blocking steps; blocking fsyncs | Fixed: both stated, with why they are safe (sections 11, 14) |
| 26 | No injectable clock | Fixed: `DurableOptions::clock` (sections 2.5, 14) |
| 27 | The worked examples check out | No change beyond the new events |
| 28 | Pi treats an interrupted model request as a failed attempt with backoff | Fixed: moved to "Differs" with the reason; the "Taken" row now names what Pi resends unchanged, a request stopped by a close (section 16) |
| 29 | `Storage` has no delete; serde on keys; `stream()` bound | Fixed: `delete` for finished runs; derives; `WasmCompatSend` (sections 2.5, 3, 12, 14) |
| 30 | Fault injection; missing kill boundaries; `Busy` drop guard | Fixed: the in-memory backend injects faults; boundaries listed; drop guard (sections 6, 11, 15) |
| 31 | D-06 "Done when" and the TASKS.md intro contradict the note | Fixed in TASKS.md; issue #6 to be updated |
| 32 | `RunIdReused` checks only the prompt; `stream` on replay; nothing reads `published` | Fixed: prompt and history compared; `Progress::Replayed`; `published` is not recorded (sections 2.5, 7) |

No point was declined.

**Second review.** The advisor checked the revised note and found blocking points 1 to 4
resolved. Its further points:

| # | Point | Done |
|---|---|---|
| 2a | `AgentRun::unhandled_invalid_tool_call()` is crate-private | Fixed: the policy is read from `RunStarted.spec.unhandled_invalid_tool_call` (section 5) |
| 2b | `Fail` mid-stream ends the run with a `ModelCallStarted` still open | Fixed: `finish` closes any open intent in the same transaction (sections 5, 6) |
| 2c | A cut-off call must be kept with `keep_pending_cut_off()` before the invalid-call policy | Fixed (section 5) |
| 5 | Blocking. `RunResumed` was appended before the format and model checks: a too-new log was written to, and host errors used up restarts | Fixed: formats checked and the model bound before anything is written; divergence and `Incompatible` takes count, `LogTooNew` and `ModelChanged` do not; the "appends nothing" sentence corrected (section 6) |
| 6 | At the restart limit an open tool intent must close with `answer: Some` | Fixed: `finish` closes it with the interrupted result (section 6) |
| 7 | A dropped run future leaves its lease held, so the same process waits a full `ttl` | Fixed: `drive` releases on every return path; with a fresh per-process id the driver always reclaims its own lease; `reclaim_own_leases` only matters with a stable id (sections 2.5, 6, 11) |
| 8 | Missing from the catalog and missing handler differ | Stated (section 7) |
| 9 | `delete` of an unknown run; a deleted id started again; `abandon` on a too-new log | Stated: Ok; the run starts anew; `abandon` refuses `LogTooNew` (sections 2.5, 12, 13) |
| 10 | `ToolCallInterrupted { answer: Some }` does not reset the restart count | Stated as deliberate (section 6) |

## 20. Changes made by D-03

Where the sketches above left a choice open, D-03 took the smallest one:

- **Encoding.** An event's body is the whole tagged `Event` as JSON, `"type"` included;
  the stored `kind` repeats the tag, and decoding refuses a body whose tag differs from
  it (`DecodeError::KindMismatch`). The names are in `rig_durable::kind`. Enums of this
  crate are `snake_case` (`ModelOutcome`, `ToolOutcome`, `ToolReplay`, `FailureKind`);
  `RunFinished.outcome` uses serde's own `Result` form, `{"Ok": ..}` or `{"Err": ..}`.
  `deny_unknown_fields` is on every struct of this crate, not only the event structs.
- **Format checks.** `check_format(&StoredEvent)` refuses format 0
  (`UnknownFormat`) and any format above `LOG_FORMAT` (`TooNew`) without decoding.
  `StoredEvent::decode_summary` reads a `RunFinished`'s `summary` without decoding its
  `outcome`, which is how section 13's "readable after any Rig upgrade" is met.
- **Identity.** `RunId` is checked (1 to 128 bytes, no `/`) when built and when
  deserialised, and is ordered, so `open_runs` lists runs in a fixed order. `Seq` is a
  bare number in JSON.
- **Defaults.** `RunOptions::default()`: `restart_limit` 5 (owner decision 2),
  `model_retry` 3 attempts with waits from 1 s doubling up to 30 s (the note gave no
  numbers; D-05 may change them), no overrides. `Versions::current()` takes the
  rig-agent version from `RIG_AGENT_VERSION`, which a test checks against the pin in
  `Cargo.toml`.
- **Storage details.** A lease has expired when `now_ms >= expires_at_ms`; `release`
  sets `expires_at_ms` to 0. `append` checks the fence before the seq, so a fenced
  caller gets `Fenced` and not `Conflict`; an append with no events only checks.
  `release` by a worker that no longer holds the row does nothing. `Storage` is
  implemented for `Arc<S>`, so `Arc<dyn Storage>` works. `StoredEvent::from_new` builds
  the stored form of a `NewEvent`.
- **Faults.** `MemoryStorage::fail_append(n, AppendFault)` makes append call `n`
  (counted from 1 over the storage's life, `appends()` gives the count) fail before
  committing or after it, with `StorageError::Backend(InjectedFault)`. Clones of a
  `MemoryStorage` share their data, so a kill test keeps a handle while the run's own is
  dropped. Its calls do their work when first polled, so a future dropped unpolled
  commits nothing.
- **Not in D-03.** The `Clock` trait, `RunError` and `DurableOptions` are D-05's
  (section 2.5).

## 21. Changes made by D-04

D-04 adds the conformance suite that every `Storage` backend runs (sections 11 and 12).

- **Where it lives.** In the crate, as the module `rig_durable::conformance` behind the
  `conformance` feature, so that D-08's native backend, D-09's browser backend and any
  backend outside this repo run the same checks from their own tests. It adds no
  dependency.
- **Its shape.** `conformance::run(new_storage)` runs `Case::ALL`;
  `conformance::run_with_faults(new_storage)` adds `Case::FAULTS` for a backend that
  implements `AppendFaults` (`fail_next_append(AppendFault)`), as `MemoryStorage` does.
  `new_storage` is a closure returning a future of a new, empty storage; it is called
  once per case, so an async open (OPFS) fits. Both return a `Report` of passed and
  failed cases, each failure with what was expected and what the backend did;
  `Report::assert_ok` panics with all of them. A case never panics itself.
- **Wasm.** The suite is plain `async` code with no executor, timer, thread or `Send`
  bound. It runs under `futures::executor::block_on` natively and under
  `wasm-bindgen-test` in a browser (D-09). Time is always passed in. The one real-time
  fact it relies on is that the Unix epoch is past: `AppendIgnoresExpiry` appends under
  a lease that expired at 1 ms, which catches a backend that checks expiry against its
  own clock.
- **What it checks.** Appends number a run from 1 and store every field verbatim; load
  is in seq order (also past seq 9, which a `TEXT` seq would sort wrongly) and `load(after)`
  is exact for every `after`; runs are separate; an empty append only checks; a wrong
  `after` gets `Conflict { last }`; the fence is checked before the seq, also with no
  lease row; a refused multi-event append writes nothing; an append future dropped after
  any number of polls has written all its events or none (a drop is a crash, section
  15); expiry is never checked at append; the first take is epoch 1 at `now + ttl`; a
  live lease excludes other owners with or without `reclaim`, and `Held` names the
  holder and its expiry; expiry is at `now >= expires_at_ms`, after which the old holder
  is fenced and cannot renew; the holder retakes its live lease only with `reclaim`, at
  a new epoch; `renew` sets `now + ttl`, also after expiry while nobody took the lease;
  a released lease is free at once, also for its last owner without `reclaim`, and a
  release by a non-holder or for a run without a lease row does nothing; the epoch
  grows by one at every take across release, re-take and `delete`, so no old fence is
  accepted again (section 11's frozen worker); `delete` refuses a run whose last event
  is not `run_finished`, accepts an unknown run and keeps the lease row, under which the
  run's id starts again at seq 1; `open_runs` lists unfinished runs in `RunId` order and
  never a run without events. With faults: a fault before commit writes none of a
  multi-event append, a fault after commit writes all of it.
- **Rules made explicit.** `open_runs` returns runs in `RunId` order, which is the byte
  order of the ids (SQLite's `ORDER BY run` with the default `BINARY` collation), and
  never lists a run with no events; the trait's doc now says so. A backend with
  transactions should inject `BeforeCommit` after writing the events into the
  transaction, so that the rollback is what is tested.
- **The suite is tested.** Its unit tests run it on `MemoryStorage` and on a second,
  independent reference backend, which pass, and on that reference backend with each of
  35 seeded bugs (among them a piecewise, non-atomic append, a load in reverse or text
  order, a lease that ignores its owner, an epoch reset by release or by delete, expiry
  off by one, a release by anyone, and `open_runs` in write order). A test checks that
  every bug is caught by the case named for it, and that every case catches at least
  one bug.
- **CI.** Clippy (native and wasm32), the tests, the wasm32 build and the minimum-Rust
  build also run with `--all-features`. Running the suite inside a browser is D-09's.

## 22. Changes made by D-08

D-08 adds the native SQLite backend, `rig_durable::SqliteStorage` (sections 11, 12 and
14), behind the `sqlite` feature. It follows the note and took these smallest choices:

- **Feature and dependency.** `sqlite = ["dep:rusqlite"]`. `rusqlite` 0.43.0 (needs Rust
  1.89, below the 1.97.1 pin) with `default-features = false` and `bundled`, so that
  neither CI nor a user needs a system SQLite, only a C compiler. Its default
  `ffi-sqlite-wasm-rs` feature belongs to the browser backend and stays off. The
  dependency sits under `cfg(not(target_arch = "wasm32"))`, the module is not built on
  wasm32, and enabling `sqlite` there is a `compile_error!` with a message. A host that
  builds for both lists its features per target.
- **Opening.** `SqliteStorage::open(path)` sets `busy_timeout` (5 s), `journal_mode =
  WAL` and `synchronous = FULL` (owner decision 3), and refuses a file that will not
  switch to the WAL, since the durability promise is made for it. `open_in_memory()` is
  for tests and has no WAL. Clones share one connection. Two storages, or two processes,
  may open one file.
- **Schema.** The tables of section 12, created `IF NOT EXISTS` inside one
  `BEGIN IMMEDIATE` that also reads and sets `PRAGMA user_version` (1 now). A later
  version adds its step after the `found < 1` one in `migrate`. A database with a higher
  version is refused with a `Backend` error and left untouched.
- **Transactions.** `append`, `acquire` and `delete` run in `BEGIN IMMEDIATE`, so the
  lease row and `max(seq)` are read under the write lock: another process cannot take
  the lease or append between the check and the insert, and the fence is checked before
  the seq. `renew` and `release` are one `UPDATE ... WHERE run, owner, epoch`. `load` and
  `open_runs` are single reads. `open_runs` takes the kind of each run's last event from
  SQLite's bare-column rule for `MAX(seq)`; it scans the whole `events` index, which is
  fine for the one call at start-up it is made for.
- **The mutex.** `Mutex<Connection>` is locked inside the future's first poll, for one
  call, and is never held across an `.await`; a poisoned lock is recovered because a
  panic rolls the open transaction back. So a dropped future has done all its work or
  none, which `dropped_append_is_all_or_nothing` checks. The calls block the thread for
  an fsync, or up to the busy timeout when another process writes; v0 accepts it as
  section 14 says, and a host may wrap them in `spawn_blocking`.
- **Integers.** SQLite integers are `i64`. A `u64` above `i64::MAX` (a `now_ms` or
  `at_ms` that large, or a `ttl` that saturates past it) is refused with `Backend`; a
  stored negative or out-of-range value is reported as a corrupt database.
- **Faults.** `SqliteStorage::fail_next_append(AppendFault)` is public, like
  `MemoryStorage::fail_append`, and `AppendFaults` is implemented under the
  `conformance` feature, so `conformance::run_with_faults` runs. `BeforeCommit` writes
  the events into the transaction and rolls it back, and wins over a fence or seq error;
  `AfterCommit` commits and then fails, unless the append was refused.
- **Tests.** The suite passes on a database file (a new file per case) and in memory,
  with faults. Restart: the writer closes and reopens in one process; and across
  processes, the test binary runs itself under an environment variable, process 1
  writes a log and two leases and `abort()`s without closing the database, process 2
  reads the log, finds the lease held until its expiry and takes both leases at epoch 2,
  and the test process then reads the same log and takes them at epoch 3. Also tested:
  WAL and `synchronous = FULL` after open, a newer schema refused, two storages on one
  file fencing each other, and out-of-range integers.
- **CI.** Native clippy, tests and the minimum-Rust build already ran with
  `--all-features`, which now includes `sqlite`. The wasm32 clippy and build use
  `--features conformance` instead of `--all-features`. The plain wasm32 build is
  unchanged.

## 23. Changes made by D-09

D-09 adds the browser backend, `rig_durable::OpfsStorage` (sections 11, 12 and 14),
behind the `browser` feature (renamed `opfs`, section 27). Its choices:

- **Shared code, not a second backend.** `rusqlite` 0.43 builds for `wasm32` on
  `sqlite-wasm-rs`, so the browser backend is D-08's `SqliteStorage` with another way to
  open the connection: the schema, the migration, the transactions, the fault injection
  and the integer checks are one code path on both targets. `src/sqlite.rs` now builds
  with `sqlite` on native targets or with `browser` on `wasm32`; its `open` and
  `open_in_memory` stay native, and its `init` takes the journal mode to require.
  `SqliteStorage` is public on native targets only; `OpfsStorage` in `src/opfs.rs`
  wraps it.
- **Feature and dependencies.** `browser = ["dep:rusqlite", "dep:sqlite-wasm-rs",
  "dep:sqlite-wasm-vfs", "dep:futures-util"]`, all under `cfg(target_arch = "wasm32")`.
  `rusqlite` 0.43.0 with only `ffi-sqlite-wasm-rs`; `sqlite-wasm-rs` 0.6.3 with
  `wasm-bindgen`, as a direct dependency, or linking fails; `sqlite-wasm-vfs` 0.3.0 with
  `sahpool`, the OPFS sync-access-handle pool VFS; `futures-util` 0.3.34 for an async
  lock. `sqlite-wasm-rs` 0.7.0 is out, but `rusqlite` 0.43 requires `<0.7`. Enabling
  `browser` on a native target is a `compile_error!`, as `sqlite` is on `wasm32`, so
  `--all-features` works on neither: CI lists the features per target, and docs.rs
  builds `conformance` and `sqlite`.
- **Opening.** `OpfsStorage::open(name).await` installs the pool VFS (name
  `rig-durable-opfs`, OPFS directory `rig-durable`, not made the default VFS) on the
  first call in a worker, keeps at least three free slots beyond the files in use (the
  pool does not grow by itself), and opens `name` without `SQLITE_OPEN_URI`. Opens in a
  worker run one at a time behind an async lock. The pool VFS does not coordinate two
  connections to one file, so a second `open` of a name already open in the worker
  returns the same connection, as a clone does. An empty name and `:memory:` are
  refused. Browser errors are stringified into `Backend` (section 12).
- **Journal mode: a rollback journal, measured.** On the pool VFS, `PRAGMA journal_mode
  = WAL` is answered `delete`: the VFS has no shared memory, as section 12 expected. The
  backend sets `journal_mode = DELETE` and `synchronous = FULL` and refuses a database
  that answers another mode. WAL would need `locking_mode = EXCLUSIVE`; it was not
  tried, since the pool VFS is made and tested for the rollback journal. A sync is the
  access handle's `flush()`.
- **The lock of section 11, confirmed.** While one worker has the pool installed, an
  `open` in a second worker of the origin fails at once with the browser's
  `NoModificationAllowedError`. Once the first page closes, the second worker's retried
  `open` succeeds. After a reload the old worker's handles can outlive it for a moment,
  so the docs tell a host to retry `open` for a few seconds; in the tests the first
  attempt after a reload or restart succeeded.
- **What durability was observed** (headless Chromium from Playwright 1.63, Linux, one
  machine). The conformance suite passes with faults, 22 cases, each on a new database
  in OPFS inside a dedicated worker. A log of five events under two leases, with the
  lease rows, reads back the same after a reload of the page, in a second worker after
  the first page closed, and after a restart of the browser on the same profile; the
  next take is then epoch 3. The browser and all its processes killed with SIGKILL
  while appending one event per transaction, in three rounds (after 50, 200 and 400
  acknowledged appends), lost no append that had returned `Ok`; the log was whole,
  `1..=n`, and took the next append. A SIGKILL keeps the operating system's page cache,
  so this does not show that a commit survives a power cut, and no such claim is made
  (owner decision 3). Firefox and Safari were not run: only Chromium is installed for
  Playwright here.
- **The browser tests.** `tests/browser` is a harness crate outside the package (its own
  workspace, `publish = false`, not in `include`), a page whose dedicated module worker
  loads it, and `run.mjs`, which builds it, binds it with `wasm-bindgen` 0.2.130 (the
  CLI must match), serves it on `http://localhost` and drives it with Playwright in a
  persistent profile: the four checks above. It exits non-zero on the first failure. A
  panic in the worker fails the pending call instead of hanging it.
  `wasm-bindgen-test` was not used: it would need a matching chromedriver, and it
  cannot reload a page or kill the browser.
- **CI.** Native clippy, tests and the minimum-Rust build use `--features
  conformance,sqlite` instead of `--all-features`. The wasm32 clippy and build also run
  with `--features conformance,browser`, and the minimum-Rust job builds that for
  wasm32 too. A new `browser` job installs `wasm-bindgen-cli` 0.2.130 and Playwright's
  Chromium, runs clippy on the harness and runs `node tests/browser/run.mjs`. The fmt
  job also checks the harness.

## 24. Changes made by D-05

D-05 adds `DurableAgent` (sections 2.2, 2.5, 4 to 8 and 11). It starts a new run and
drives it live through `AgentRun`, unary or streamed, appending each event before the
step it records. Resuming is D-06's and D-07's.

- **Section 2.5's title.** "The surface D-05 builds" is the surface that D-05 to D-07
  build together. D-05 builds `new`, `start`, `stream`, `delete` and `open_runs`, with
  `agent()` and `storage()`. `resume`, `suspend` and `abandon` have no behaviour without
  replay; they come with D-06, with the signatures of 2.5, and D-05 ships no stubs.
  Until D-06, `start` or `stream` of an id whose log has any event returns
  `RunIdReused`, a wider refusal than 2.5's that D-06 narrows to "another input". So a
  run that a crash left open can be neither continued nor deleted (`delete` refuses a
  run without `RunFinished`) until D-06, which is acceptable before a release.
- **The split.**

  | Row | Gets |
  |---|---|
  | D-05 | `new` with its refusals; `start` and `stream` of a new id; `delete`; `open_runs`; the busy set; lease acquire (waiting out a held lease) and release on every return path; the live model step, unary and streamed, with `model_retry`; the live tool step with the replay class, the idempotency key, the "unavailable" answer and Rig's dispatch-error table; `finish`, which closes an open intent in the transaction of `RunFinished` |
  | D-06 | `resume`, `suspend`, `abandon`; `start` and `stream` of a used id; the format, model and restart checks; the replay branch of the model step; divergence; a real `Progress::Replayed { through }`; the kill tests; and, moved from D-07 by D-06 (section 25), the replay branch of the tool step (the open-intent table of section 7) |
  | D-07 | Lease renewal beside the whole take (26.1); the kill tests with a second worker, which takes a run over, and the second-worker test |

- **The public API as built.** `Clock` and `SystemClock` (`rig_core::now_ms` and
  `wasm_compat::sleep`). `DurableOptions`, `Clone`, whose `Default` is no owner, no
  reclaim, leases of 30 s, the `SystemClock` and `RunOptions::default()`. `RunInput {
  prompt, history }` with `new` and `with_history`. `Progress`: `Replayed { through }`
  first (`Seq::ZERO` for a new run), `Provisional(Item<StreamEvent>)`, `Committed { seq,
  event: Box<Event> }` and `Done(PromptResponse)` last. `RunError`: `Failed(RunFailure)`
  when `RunFinished { Err }` is in the log, and the host errors `RunIdReused`, `Busy`,
  `LeaseLost` (an append answered `Fenced`), `Storage`, `Encode`, `Decode`,
  `ModelUnavailable(Box<ErrorReport>)` (nothing written), `UnknownRigStep` and
  `Internal`. `BuildError`: `Hooks(names)` and `DynamicContext(keys)`. The three enums
  are `#[non_exhaustive]`. The event and the error report are boxed so that stream
  items and results stay small.
- **Owner ids.** `owner: None` draws a `uuid` v4 once per `DurableAgent` value, not per
  process as 2.5 said. The busy set is per value too, so two values over one storage
  are two workers, and section 11's "always reclaim its own lease" holds per value.
  `DurableAgent` is not `Clone`. `rig_core::id::generate()` is not used: on
  `wasm32-unknown-unknown` it draws from `fastrand` without its `js` feature, which has
  a fixed seed, so every tab would draw the same id. `uuid` gets `js` there, as rig-core
  already enables.
- **Round-trip before append.** `commit` stamps `at_ms` from the clock, encodes each
  event, decodes that encoding, and only then appends. A Rig value whose serde does not
  round-trip is therefore caught with nothing written: the run ends as `Other` ("the
  `<kind>` event cannot be recorded"), closing any open intent in the transaction of
  `RunFinished`, and an unrecordable `RunStarted` returns `Decode` or `Encode` with the
  log empty. The decoded events are what the machine sees: the request sent to the
  model, every outcome fed to `AgentRun`, and `Progress::Committed`. A live take thus
  feeds the machine what a replay of its log would. The cost is one parse per event and
  no storage read.
- **Steps read the log.** Each step reads its turn's attempts from the take's `Log`,
  and none means live: a model attempt's number is the recorded attempts plus one, the
  backoff counts the recorded `Failed` outcomes, attempt 1's request is read from the
  log, and a tool call's result is the committed one. D-06 fills the same `Log` from
  storage instead of rewriting the steps. The states only a resume can produce (an open
  or interrupted model call, an open tool call) are `RunError::Internal` in D-05.
- **Decisions read from `RunStarted`.** The machine is built with `AgentRun::from_spec`
  from the decoded `RunStarted`. The invalid-call policy is read from its `spec`, and
  `model_retry` and `tool_replay` from its `options`, never from `DurableOptions`, so a
  run keeps the options it started with.
- **Model retry**, which stock Rig does not have: Rig's driver ends a run on any model
  error. A `Failed` attempt whose report is retryable is tried again after `min(base *
  2^(failed - 1), max)` on the clock, with `ModelCallStarted { request: None }`, until
  `model_retry.max_attempts`. Then, or at once for an error that is not retryable, the
  run ends as `Model` with the report's message.
- **Streaming.** `Provisional` items mirror Rig's streaming driver: the items of a call
  to a tool the turn does not allow are held, then re-emitted or dropped when the call's
  end settles it, and a cut-off call is checked with a read-ahead before the invalid-call
  policy. A stream error, an item the assembler refuses, and a failed end of the stream
  are each recorded as `ModelCallFinished { Failed }`. The items of a `Failed` attempt
  are void, since the call is tried again or the run ends; the docs of `Progress` tell a
  consumer to discard them. Rig's streamed `FinalResponse` carries the provider's raw
  choice of the last turn; `stream` returns the machine's response, which differs only
  when the last turn had a call dropped by `Ignore`.
- **The returned response.** `start` and `stream` return the in-memory `PromptResponse`
  once `RunFinished` is durable, so its `output_tool_calls()` is right. That count is not
  serialised, so a response read back from `RunFinished` (D-06, for a finished run)
  reports 0. It is the one difference between a live and a replayed answer.
- **Tools.** The `IdempotencyKey` is put into a clone of the host's `ToolContext` before
  `ToolCallStarted` is committed, so that no failure but the effect's comes between
  intent and effect. The replay class follows section 7, whose override now wins both
  ways. A tool missing from the turn's catalog gets `ToolCallStarted` and
  `ToolCallInterrupted { answer: Some(unavailable) }` in one append; the unavailable
  result is Rig's own `not_found` answer with `unknown_tool_feedback`. A fatal dispatch
  error is `ToolCallFinished { Fatal }` and `RunFinished` in one append.
- **Leases.** `start` reads the log before taking the lease and refuses a used id
  without it, so a second `start` of a running id does not raise the epoch and fence the
  healthy run. On `Held` it sleeps on the clock until `expires_at_ms` and tries again. It
  releases on every return path; a release that fails leaves the lease to expire. Until
  D-07 renews leases, a step longer than `lease_ttl_ms` leaves the run open to a waiting
  worker, which takes it over; the first worker's next append is `Fenced`, so it returns
  `LeaseLost` and writes no `RunFinished`. (D-07 renews them: section 26.)
- **Known edges.**
  - For retrieved tools, attempt 1 runs `agent.tool_definitions(query)` before
    `ModelCallStarted`. It is a read and its result is recorded in the request, but a
    transient failure of the index ends the run as `Other`, with no retry.
  - Streamed under `Fail`, an invalid call is put to the machine mid-reply, before the
    reply is committed. That is safe because only `ModelCallInterrupted` and
    `RunFinished` follow, in one transaction, but the partial reply's usage is not in
    the run's summary.
  - If the append of `RunFinished` fails after it committed (`AfterCommit`), the run is
    finished in the log while the caller gets the storage error, and the answer cannot
    be fetched until D-06 returns a finished run's recorded outcome.
- **Where Rig 0.47.2 does not fit the note.**
  1. Rig's driver runs a call on the handler its catalog pinned (`Beside.handler`,
     crate-private). rig-durable binds the handler-table entry under that registration's
     key after the intent is committed. They differ only if the tool was registered
     again during that append, which gives the key a new generation: Rig would run the
     pinned handler, while rig-durable ends the run with `HandlerUnavailable`. Accepted.
  2. The invalid-call policy and the malformed-call limit are `AgentRunner` settings
     with no `AgentBuilder` setter, so `agent.run_spec()` always records `Fail` and no
     limit, and `Ignore` cannot be reached through `start`. The crate-private
     `drive_new` and `stream_new` take the spec to record; unit tests use them. A
     public per-run override is left to D-11.
  3. `unforce_output_tool` is crate-private, so `src/driver/unforce.rs` copies it with
     its MIT notice. Only Rig's `Extractor` names an output tool, so its test compares
     an extractor with a durable run given the extractor's spec.
  4. Hooks are counted as `program_names()` less the handlers' layers. Dynamic context
     is checked first, as it installs a hook too. Memory cannot be detected, and `new`'s
     docs say it is ignored.
  5. `PromptResponse` has no `PartialEq`; the tests compare its JSON and
     `output_tool_calls()`.
- **Tests.**
  - `tests/events.rs`, the row's check: section 8's run through `start` and through
    `stream`, read back with `storage.load`. The ten events and their fields, the keys
    `r1/1/0` and `r1/1/1`, `RunFinished` equal to the returned answer, ten appends, and
    the lease free afterwards. Streamed: `Streamed` outcomes, then `Replayed`,
    `Committed` in seq order equal to the stored events, `Provisional` items only inside
    a model call, and `Done` last.
  - `tests/differential.rs`, section 2.2's test: each script through `Agent::prompt`
    (awaited and streamed) and through `start` and `stream`, comparing the answer or the
    failure (with the `MaxTurns` history), every request, the tool calls in order (Rig's
    default tool concurrency is 1) and the streamed items. Scripts: section 8; text
    only; with history; malformed arguments; a tool that fails; a streamed reply cut off
    in an allowed and in a garbled call; an output schema; the output tool; `MaxTurns`;
    retrieved tools after a prompt with no text, which needs Rig's retrieval query; an
    unknown tool under `Fail`, closed by `ModelCallInterrupted` when streamed.
  - `tests/commit_rule.rs`: a failed append at each of the ten appends, before and after
    commit, stops the run before the next effect, with no `Committed` or `Done` for it.
    A tool and the model each find their own intent last in storage, the model with the
    request it received. A tool output and a history that cannot be read back.
  - `tests/agent.rs`: what `new` refuses, a used id, the busy set, a held lease waited
    out, a worker whose lease was taken over, model retries (also a streamed attempt
    that fails mid-reply: its `Provisional` text is followed by `Failed`, and attempt 2
    has `request: None`) and the run's recorded policy, a tool removed from the
    registry, a handler deregistered, the host's tool context, and `Send` futures.
  - Unit tests: `Ignore` and the malformed-call limit against Rig's runner settings,
    unary and streamed; the output tool unforced for native output, kept at `auto`, and
    still forced, against Rig's extractor; the replay class; the backoff; the
    `PromptError` mapping.
- **Dependencies.** `futures` moves to the dependencies (`mpsc`, `poll_fn`,
  `now_or_never`); `uuid` 1.29.3 with `v4`, and `js` on `wasm32-unknown-unknown`.
  rig-agent's `test-utils` and `http` are dev-dependencies. CI is unchanged.

**Review.** The advisor reviewed the plan of D-05 before it was built:

| # | Point | Done |
|---|---|---|
| 1 | Blocking. Decode before the append, not after, or an unreadable event is durable | Fixed: encode, decode, then append (above) |
| 2 | The order of intent, effect, outcome and feeding the machine is right | No change |
| 3 | Put the idempotency key in the context before the intent | Fixed |
| 4 | A tool registered again mid-append fails as `HandlerUnavailable` where Rig would run it | Accepted and stated (above, and in the code) |
| 5 | A failed streamed attempt has sent `Provisional` items | Stated in the docs of `Progress` |
| 6 | Blocking. Step state must come from the log, or D-06 rewrites the steps | Fixed: attempts, backoff, request and results are read from the `Log` |
| 7 | Blocking. `tool_replay` and `model_retry` from the decoded `RunStarted` | Fixed, with a test that a run follows its recorded retry policy |
| 8 | The fence in what the steps borrow, the lease outside | Fixed: the writer holds the `Fence`, `drive_new` the `Lease` |
| 9 | Nothing else frozen wrongly | No change |
| 10 | An owner per value; clones must share owner and busy set | An owner per value; `DurableAgent` is not `Clone` |
| 11 | Without renewal a slow step is stealable, and a second `start` fences a healthy run | Stated; the log is read before acquiring; the takeover test checks `LeaseLost` and no `RunFinished` |
| 12 | Say which response is returned | Stated (above) |
| 13 | The section 8 check reads storage; ten appends; the lease free | Done |
| 14 | A model mirror of the tool's commit test, both faults, no `Committed` or `Done` | Done |
| 15 | Differential gaps: unforce, retrieval query, unknown tool under `Fail`, streamed items, concurrency | Done; a deliberately broken retrieval query and a disabled unforce each failed their test |
| 16 | The two tests prove the row; live equal to replay waits for D-06 | No change |
| Q1 | No stubs for `resume`, `suspend`, `abandon` | Agreed; 2.5's title corrected above |
| Q2 | Keep the read-back | Kept, before the append; `Committed` carries the decoded event |
| Q3 | Does an `Unsafe` override demote? | Yes, the override wins both ways; section 7 amended |
| Q4 | `drive_new` stays crate-private | Kept; the unit tests are differentials against Rig's runner |

The advisor then reviewed the diff and found nothing blocking. Its further points:

| # | Point | Done |
|---|---|---|
| R1 | The retrieved-tools read before `ModelCallStarted`, the streamed `Fail` path's partial reply, and `AfterCommit` on `RunFinished` | Stated under "Known edges" |
| R2 | No test of a streamed attempt that fails and is retried | Added |
| R3 | For D-06: `apply` must check the recorded request's history against the machine's | Left to D-06 |
| R4 | For D-07: pass the attempt into `live_tool_call` and the fatal outcome, which assume attempt 1 | Left to D-07 |
| R5 | For D-06 and D-07: one lease helper shared by `start`, `resume` and renewal | Left to D-06 and D-07 |
| R6 | `Log` queries rescan the whole take, quadratic in its length | Left to D-06, which loads long logs |
| R7 | The backoff sleep counts against the lease's TTL | Left to D-07's renewal |

Left for D-11: the `'_` borrow of `stream`, which keeps a host from moving it to another
task, and the public fields of `DurableOptions` and `RunInput`, which have no
`#[non_exhaustive]`.

## 25. Changes made by D-06

D-06 continues a run from its log (sections 6, 7, 11, 13, 14 and 15): `resume` and
`resume_stream`, `start` and `stream` of a used id, `suspend` and `abandon`. A take
replays the log through the steps a live run uses and then goes on live. The row's check
is `tests/kill.rs`.

- **The split, changed.** D-06 also built the replay branch of the tool step, the
  open-intent table of section 7, which section 24 gave to D-07: a resume that cannot
  close an open tool call does not resume, and the row's "Done when" needs it. Section
  24's table, the D-06 and D-07 rows of TASKS.md and their issues change with it. D-07
  keeps lease renewal and the tests in which a second worker takes a run over.
- **The public API as built.**

  | Item | Behaviour |
  |---|---|
  | `start`, `stream` | An empty log: a new run, as in D-05. A log whose `RunStarted` holds the same prompt and history: the open run is resumed, or the finished one's recorded outcome returned. Another input: `RunIdReused`. The input is compared as canonical JSON with the stored body's `prompt` and `history` fields, not through Rig types, so a finished run of another Rig version can still say whether the input is the same |
  | `resume`, `resume_stream` | Continue an open run; a finished run returns its recorded outcome; no event: `NotFound`. `resume_stream` is new (2.5 amended): a host that resumes what `open_runs` lists has no input to pass to `stream` |
  | `suspend(id)` | Stops a take this value drives, and returns once the take has ended and released its lease. `Ok(())`, with nothing written, when this value does not drive the run |
  | `abandon(id, reason)` | `RunFinished { Err(Abandoned) }`, after the close of an open call, in one transaction, under the lease |

  `RunError` gains `NotFound`, `Suspended`, `Divergence { seq, expected, found }`,
  `Incompatible { written_by: Versions, cause: Box<RunError> }`, `LogTooNew { seq,
  format }` and `ModelChanged { recorded, current }`; `RunIdReused` now means another
  input. `DurableOptions::suspend_grace_ms`, 5 s by default, is the host's policy and is
  not recorded. `Progress::Replayed { through }` names the last event in the log when the
  take began, and the take's own `RunResumed` follows as `Committed`. A finished run
  streams `Replayed`, then `Done`.
- **One take, new or resumed.** The four calls share one `drive`: enter the busy map
  (`Busy`); load the log and look at it without the lease; take the lease, waiting on
  the clock while another worker holds it; load and look again under the lease, since
  the log may have moved meanwhile; then a new run or `resume_leased`. The lease is
  released on every return path, and the busy entry dropped after it. The look checks
  every event's format (`LogTooNew`), decodes `RunStarted` and binds the agent's model
  (`ModelUnavailable`, `ModelChanged`), and of a finished run decodes `RunFinished`
  only. Looking before the lease means that a refusal or a finished run takes no lease,
  raises no epoch and does not first wait out another worker's lease.
- **`resume_leased`**, in section 6's order: `Replayed`; a `suspend` already called
  returns `Suspended`, with nothing written; `RunResumed`; the restarts in a row, counted
  from the stored kinds, and at `restart_limit` the run's end without a replay; the
  decode of every event and the grammar check; the machine from `RunStarted`; the
  steps; `finish`. The end at the restart limit comes before the decode and the grammar
  check, so it also ends a log that does not decode or is damaged. It closes the open
  call from a lenient decode of the intent's `turn`, `index`, `attempt` and `name`, with
  no Rig type, as `abandon` does; an intent whose row does not yield even these is left
  without a close, and `RunFinished` is written alone, so a damaged row cannot keep the
  run from ending. Its summary has no token counts (`RunSummary` says so). `restart_limit: 2` therefore allows one retry: the second resume in a row ends
  the run (`RunOptions` says so).
- **`Incompatible`.** A `Decode` error or a `Divergence` of a run whose
  `RunStarted.versions` are not this build's is returned as `Incompatible`, with the
  versions and the cause. An unreadable `RunStarted` is reported so when its `versions`
  field alone reads back. A log of another version that replays goes on.
- **Replay is the live code path.** D-05's steps read their state from the `Log`; D-06
  fills it from storage and adds a read cursor. Entering a step skips `RunResumed` and
  `RunSuspended`, and an exhausted log means live. Otherwise the event at the cursor
  must be the step's first intent, else `Divergence`: `ModelCallStarted { turn,
  attempt: 1 }`, or `ToolCallStarted { turn, index, attempt: 1 }` with the call's name
  and its arguments equal as canonical JSON. A step claims its events by kind and key:
  a model step the model events of its turn, a tool step the tool events of its turn
  and index. A turn's tool calls carry the model call's turn, so a claim by turn alone
  would take them. `Writer::commit` refuses while a recorded event other than
  `RunResumed` or `RunSuspended` is unread, with a `Divergence` that `finish` cannot
  turn into a failure of the run. That one check also makes events left over after
  `Done` a divergence. Queries scan the current step's events only, and a turn's request
  is found through a map, so a take is linear in its log (section 24's R6). The open
  call that `finish` closes is looked for among the events read.
- **The grammar** is checked once, when the log is decoded. A broken rule is a
  `Divergence` at the first event that breaks it, whose `expected` begins "log
  grammar:". Seqs from 1 with no gap; `RunStarted` first and only there; no
  `RunFinished`; `RunResumed` anywhere, `RunSuspended` only while no call is open; every
  model call to `RunStarted.model`; attempt 1 of a model call carries its request and
  follows the answered model call of an earlier turn; a later attempt follows a failed
  or interrupted one of its turn, with no request and no tool call of the turn between;
  each close closes the open attempt; a tool call follows its turn's answered model
  call, in index order; a later tool attempt repeats attempt 1's name, arguments, call
  id and class, in the transaction of the `ToolCallInterrupted { answer: None }` before
  it; no `Fatal` outcome.
- **The model step** (section 6). With recorded events, the history check comes first
  (section 24's R3): attempt 1's `chat_history`, after a system preamble that is present
  exactly when it has `history.len() + 2` messages, must be the machine's history and
  then its prompt, as canonical JSON. Then, by the last attempt: answered, the answer is
  applied and nothing is sent; failed, the recorded `model_retry` decides, as in D-05;
  interrupted by `suspend`, attempt `n + 1` runs at once; open, its
  `ModelCallInterrupted` and attempt `n + 1`'s intent go in one append, and attempt 1's
  request is sent.
- **The tool step** (section 7). By the last attempt: returned, or interrupted with an
  answer, the result is fed back and nothing runs; open and `Unsafe`,
  `ToolCallInterrupted { Some(interrupted) }`, which the model is told; open and `Safe`
  with the tool in the turn's catalog, `ToolCallInterrupted { None }` and attempt
  `n + 1`'s intent in one append, then the call with the same key; open and `Safe` with
  the tool gone, `ToolCallInterrupted { Some(unavailable) }`. The attempt reaches
  `live_tool_call` and the fatal outcome (section 24's R4).
- **Suspend** (section 14). The busy map's entry for a run holds a signal (an
  `AtomicBool` and an `AtomicWaker`) and the `suspend` calls waiting for the take, which
  end when the entry is dropped. Every wait of a take goes through one helper,
  `Watch::run`, which polls the wait before the signal, so an outcome that is ready is
  never dropped. D-07 put renewal beside the whole take instead, and `Watch::run` stays
  the helper for `suspend` (section 26.1). A take sees the signal only
  once its log is exhausted, so a replay is never cut half-way:

  | Where | Written | The take returns |
  |---|---|---|
  | waiting for the lease, or before `RunResumed` or `RunStarted` | nothing | `Suspended` |
  | before a new intent: a step's attempt 1, or a model attempt `n + 1`, also while attempt 1's request is prepared | `RunSuspended`, after the open attempt's `ModelCallInterrupted` if there is one, in one append | `Suspended` |
  | in a backoff | `RunSuspended` | `Suspended` |
  | in a model call, unary or streamed | `ModelCallInterrupted` and `RunSuspended` in one append; the call's provisional items are void | `Suspended` |
  | in a tool call | the tool may finish within `suspend_grace_ms` on the clock; its outcome is recorded and the run suspends before the next intent. Past the grace it is dropped and nothing is written, so the stop counts as a crash there | `Suspended` |

  A `Safe` call that a resume runs again is not a suspend point: it continues the call
  that was cut off. `suspend(id).await` never returns while the take is neither polled
  nor dropped, and has no timeout. A `suspend` before the take enters the busy map does
  nothing. It returns after the lease is released, since the busy entry is dropped last.
  A new run suspended before its `RunStarted` writes nothing. If the append of
  `RunSuspended` fails, the take returns the storage error and `suspend` still returns
  `Ok(())`. A `suspend` during `finish` loses to `RunFinished`. Since D-07 the lease is
  renewed through the grace, so `suspend_grace_ms` may be longer than `lease_ttl_ms`
  (section 26.1).
- **Abandon** holds the lease, since only the lease holder appends (section 11). It
  loads the log (`NotFound`; `LogTooNew`; `Ok(())` for a finished run), takes the lease,
  waiting while another worker holds it, loads and looks again (the run may have
  finished meanwhile), appends the close and `RunFinished`, and releases. It writes no
  `RunResumed` and replays nothing, so it ends a log refused as `Divergence` or
  `Incompatible`; an open intent whose row does not parse is not closed, and
  `RunFinished` is written alone. It is `Busy` while this value drives the run: suspend
  it first. A `suspend` of the run while `abandon` waits for the lease ends the wait:
  `abandon` returns `Suspended` and writes nothing. `Ok(())` for a finished run keeps a
  retried `abandon` harmless after an `AfterCommit` fault, and the run may then have
  finished with its answer instead. Under D-07, a worker that renews its lease makes
  another worker's `abandon` wait for as long as it drives the run.
- **Known edges.**
  - A finished run's outcome is decoded when `start` or `resume` returns it, so a
    finished run of a Rig version that encodes `PromptResponse` differently is
    `Incompatible` there; `StoredEvent::decode_summary` still reads its summary.
  - A finished run's response reports 0 `output_tool_calls()` (section 24).
  - The restart limit and `abandon` close an open `Safe` call as interrupted too: the
    run ends, so nothing runs again.
  - D-05's edge of a `RunFinished` committed while its caller saw an error is closed:
    the next `start` or `resume` returns the recorded outcome.
- **Tests.**
  - `tests/kill.rs`, the row's check, over the world in `tests/common/world.rs`. A
    process is a `DurableAgent` value over a storage handle that dies at its first
    injected fault, so its lease is not released and the next process waits it out on
    the clock. The handle yields before each call and after each append, the model's
    reply before it opens and before each frame, a tool after its effect, and the clock
    once per sleep, so a take can be dropped or suspended after any poll: around each
    append, in a model call (also mid-stream), in a tool after its effect, in a backoff
    and in a wait for the lease. The model answers from the request alone, so a request
    sent again gets the same reply: section 8's two calls, or one call a turn over three
    turns, then the answer, or "I could not confirm ..." when a tool result says it may
    not have taken effect; a flaky variant fails each distinct request once with a
    retryable error. A run is taken again, by `resume` when `open_runs` lists it and by
    `start` otherwise, or always by `start`, until a take ends it. The matrices, about
    4,300 schedules in 14 s: a crash at each append, both fault kinds, unary and
    streamed, both scripts (112); two crashes, the second at any later append (1,120);
    a retried `start` (40); a run cut in one mode and resumed in the other (256); a drop
    after each poll, then a new process or the same value (288); two drops (852); a
    suspend after each poll (296) and two suspends (315), each of which must give
    exactly the unbroken run, with no restart counted and each tool run once, and which
    run with `restart_limit: 1`, so that a resume counted as a restart would end the
    run; a drop, then a suspend at each of the next take's first 13 polls, by a new
    process that waits out the dropped take's lease, which must see a suspend end that
    wait (325); a crash at the append after a suspend (100); `restart_limit: 2` under
    two crashes (320); and 300 seeded random schedules that mix crashes, drops and
    suspends over the flaky three-turn script, with at most `restart_limit - 1` cuts
    that can count as restarts. In the two-cut matrices of drops and of suspends, the
    last second cut is past the second take's end.
  - The oracle compares a run with an unbroken run or, when the model was told that
    `append_to_note` may not have taken effect, with an unbroken run in which that call
    was cut off after its intent: the answer's JSON; the log, without `RunResumed`,
    `RunSuspended` and interrupted attempts (and failed ones with the flaky model), its
    attempts numbered again; and the distinct requests in order. In every run besides:
    `append_to_note` ran at most once, and once unless the model was told; every tool
    run had a recorded intent with its key; no more sends than model intents; the
    test's own grammar check; `RestartLimit` exactly when the log counts
    `restart_limit` restarts in a row, by the test's own count; `RunFinished` holds
    what the last take returned; a streamed take's `Replayed`, its `Committed` items
    equal to the stored events, and `Done`; and a `start` again returns the same and
    does nothing. A `suspend` must stay pending until its take has ended, then return,
    and a take commits no new intent, `RunStarted` or `RunResumed` once its suspend is
    raised, except in an append it had begun.
  - `tests/resume.rs`: a run that is not there; a finished run resumed, unary and
    streamed; divergences on forged logs (other arguments, another tool, another
    prompt, a model call where tool calls are recorded, a step left over, a broken
    grammar), each writing only `RunResumed` and running nothing; arguments equal as
    JSON replay; a run that keeps diverging ends at its restart limit; a log of another
    version that replays and one that does not; `LogTooNew` and `ModelChanged` write
    and count nothing; a suspend in a backoff, in a wait for the lease, in a model
    call, and in a tool call that finishes within the grace or does not, and while the
    first of section 8's two calls runs, which stops before the second; an open `Safe`
    call whose tool is gone on resume, answered "unavailable"; `abandon` of an open
    model call, an open `Unsafe` call, a log that does not replay, a run whose lease
    another worker holds, where a suspend ends the wait or the run finishes meanwhile,
    and a run driven here; and an open intent whose row does not parse, which `abandon`
    and the restart limit end with `RunFinished` alone.
  - `tests/differential.rs`: each script's durable run is also cut before its last
    append commits and resumed by another value, unary and streamed. The whole run is
    replayed and ends with the same answer or failure, with no request and no tool call
    again. A run whose last append also closes an open model call is left to the kill
    tests.
  - Unit tests: the log's grammar, one rule at a time, and its cursor; the restart
    count; the look at a log; the close of an open call without Rig types, and none for
    an intent that does not parse; the wait helper.
  - `tests/agent.rs`: D-05's tests of a used id now expect the narrower `RunIdReused`
    and a resumed run; the new futures are `Send`.

**Review.** The advisor reviewed the plan of D-06 before it was built:

| # | Point | Done |
|---|---|---|
| 1 | Live and replay cannot diverge silently; R3 matches Rig 0.47.2 | No change |
| 2 | Blocking. `abandon` must hold the lease: acquire, reload, look again, append, release; say what a held lease does | Done; it waits, as a take does |
| 3 | The model step must claim by event kind, not by turn | Done |
| 4 | The commit's refusal as a host `Divergence`; the grammar refuses a `Fatal` outcome | Done |
| 5 | Compare `start`'s input as raw canonical JSON; look again after the reload, which may give `NotFound` | Done |
| 6 | Format and model checks before the lease too; bind the model before it | Done |
| 7 | Say that `restart_limit: 2` is one retry, and that the restart limit can close a damaged log | Done, on `RunOptions` and above |
| 8 | The behaviour of `suspend` in seven sentences | In `suspend`'s docs and above |
| 9 | Blocking. Declare the scope change: section 24's split, TASKS.md, issues #6 and #7 | Done |
| 10 | An `Unsafe` tool cannot run twice with one worker; overlap is D-07's | No change |
| 11 | A stronger oracle: logs compared once normalised, the exact requests, `RunFinished` equal to the answer | Done |
| 12 | More schedules: the same value after a drop, mixed modes, a suspend matrix, faults during a suspend | Done |
| 13 | One helper for every wait, for D-07's renewal | `Watch::run` |
| 14 | The process wrapper and the oracle in `tests/common`, able to overlap two processes | `tests/common/world.rs`; `Process::begin` gives a take to poll by hand beside another |
| Q1 | Add `resume_stream` | Added; 2.5 amended |
| Q2 | Build the tool step's table | Built, with point 9 |
| Q3 | The suspend choices | Kept; the pair is in section 5's list |
| Q4 | The `abandon` choices | Kept, with point 2 |
| Q5 | One `Divergence` | One; a grammar rule's says "log grammar" |
| Q6 | No token counts for a run ended without a replay | Kept; `RunSummary` says so |
| Q7 | A small seeded random pass | Added: 300 fixed seeds, the seed printed on a failure |

**Second review.** The advisor reviewed the finished diff and approved it, with nothing
blocking. It ran the tests, clippy and the Wasm check, and mutated the driver ten
times; points 1 to 3 are the three mutations no test caught.

| # | Point | Done |
|---|---|---|
| 1 | A suspend before a tool intent was untested: without the check, a suspend during the first call of a batch let the second start | `tests/resume.rs` suspends section 8's run while `search_notes` runs. In the kill tests, a take commits no new intent, `RunStarted` or `RunResumed` once its suspend is raised, except in an append it had begun. The model step's check moved after the request is prepared |
| 2 | "No restart counted" was the test's own count, not the driver's | Both suspend matrices run with `restart_limit: 1`, so a counted resume would end the run with `RestartLimit` |
| 3 | `abandon`'s second look under the lease was untested | `tests/resume.rs`: the run finishes while `abandon` waits; `Ok(())`, nothing written |
| 4 | An intent row that does not parse kept `abandon` and the end at the restart limit failing with `Decode` | The close is left out and `RunFinished` written alone; tested for both, and said above |
| 5 | A suspend during `abandon`'s wait for the lease returns `Suspended`, undocumented | Documented on `abandon` and `RunError::Suspended`, and tested |
| 6 | No test of an open `Safe` call whose tool is gone on resume | `tests/resume.rs` |
| 7 | The two-cut matrices did not show that their last second cut is past the second take | Asserted |
| 8 | A suspend in a wait for the lease was in no kill matrix | A drop, then a suspend at each of the next take's first 13 polls, by a new process; the matrix asserts that a suspend ended a wait for the lease |
| 9 | Optional: compare each request's `chat_history` in mixed-mode schedules | Not done |
| D-07 | Two wording fixes to D-07's "Done when"; `fable: advise` suggested for it | Both taken, in TASKS.md and issue #7 |

Left for D-07: lease renewal beside each step through `Watch::run`, `LeaseLost` when a
renewal finds the lease taken, and section 24's R7 (a backoff longer than the TTL); the
kill tests in which a second worker takes a run over, also from a worker frozen between
an intent and its effect, and exactly-once when `Safe` attempts of one key overlap. The
kill tests' processes never overlap, and every cut releases the lease or lets it expire.

## 26. Changes made by D-07

Row D-07: "Exactly-once across workers: the lease renewed while a run is active, and kill
tests in which a second worker takes a run over, also from a worker frozen between a
tool call's intent and its effect". Done when: "In the kill tests no tool not safe to
repeat runs twice, and a safe one is repeated only under the same idempotency key, also
when a second worker takes a run over; a second worker cannot take a run whose lease is
being renewed, and takes it over only once the lease has lapsed".

The advisor reviewed the plan before it was built, and then the diff; 26.7 lists its
points. The row, TASKS.md and issue #7 do not change.

### 26.1 Renewal

- **Beside the whole take, not inside each wait.** `drive` takes the lease, then polls
  the take and a renewal loop together with `futures::future::select`, the take first,
  until the take ends, and then releases (`src/driver/lease.rs`). Section 25 placed
  renewal in `Watch::run`, beside each wait. Beside the whole take it also covers the
  take's own storage calls (its second load, `RunResumed`, every append, `finish`),
  which are awaits on a backend with real latency; it keeps its state in one future;
  and `Watch::run` stays the one helper for `suspend`. A ready take is polled before a
  due renewal, and the loop is polled only while the take is pending. `abandon` holds
  its lease through the same helper, so one lease helper serves `start`, `resume`,
  `abandon` and renewal (section 24's R5).
- **The loop.** Every `max(lease_ttl_ms / 3, 1)` ms on the clock it calls
  `renew(lease, ttl, now)`. `Some(lease)`: it keeps the new lease and sleeps again.
  The `now` is read before the call: a renewal that reaches the storage late extends
  the lease from that earlier time, which only shortens it. `None`: the row holds
  another owner or epoch, and the loop ends the take with
  `RunError::LeaseLost`; the take's future is dropped where it is (a model call, a tool,
  a backoff, an append), as a crash there would drop it. `Err`: the renewal is tried
  again at the next interval with the same lease, since a renewal writes nothing and
  safety never rests on it; when none has succeeded by the lease's `expires_at_ms` on
  the take's clock, the take ends with the last storage error. So a transient error,
  such as SQLite's busy timeout, does not drop a running `Unsafe` call and count a
  restart. After each renewal the loop yields once, so that a clock whose sleeps are
  ready at once, like the tests' `TestClock`, renews once per poll instead of spinning.
- **A backoff longer than the TTL** (section 24's R7) is a wait of the take, so the lease
  is renewed through it, as through a model or tool call longer than the TTL.
- **`suspend_grace_ms`** may now be longer than `lease_ttl_ms`: the grace is part of the
  take, and the lease is renewed through it. Its docs and the crate docs changed.
- **A waiting worker** asks again at the expiry it was told or after a third of the
  TTL, whichever comes first. So after the holder releases, it takes the run within a
  third of the TTL, not up to a whole TTL later.
- **Release.** The loop is dropped when the take ends, before `release`, so a take never
  renews after its release. A backend whose dropped `renew` still lands afterwards
  would revive the released lease until it expires; that costs a waiting worker one TTL
  and nothing else, since the epoch is unchanged.
- **`LeaseLost`** now means: a renewal found the lease taken, or an append was fenced.
  Either way the take wrote nothing after the takeover. It may come after the take's
  own `RunFinished` committed, when a due renewal answers `None` in the same poll; its
  docs say so, and that `start` or `resume` then returns the recorded outcome. A
  `suspend` waiting on such a take returns `Ok(())`, as for any end of the take.
- **Streams.** A streamed take moves, and renews its lease, only while its stream is
  polled. A host that holds a stream without polling it is a frozen worker (E6); the
  docs of `stream` and `resume_stream` say so.
- **The storage contract.** A `renew` may now be polled while an `append` or `load` of
  the same worker is pending. The `Storage` docs say that the calls must not wait on
  each other, for example through a lock held across an `.await`; the in-memory, SQLite
  and OPFS backends hold none. Each call must also return, or fail after a timeout: a
  `renew` that never returns stops the renewal of its take, whose lease then lapses
  while the take goes on, and its appends are fenced once another worker takes the
  run. The trait, the events and the steps do not change.

### 26.2 Fencing and epochs

These invariants hold for any number of workers, frozen, overlapping or with clocks
that disagree:

- **E1.** A run's epoch never decreases. Every `acquire` that takes the lease raises it
  by one; `renew` and `release` keep it; `delete` keeps the row (sections 11 and 12,
  tested by D-04).
- **E2.** A take's fence, its owner and epoch, is fixed from its `acquire` to its end.
  Every append of the take carries it, and the storage accepts the append only if the
  row holds that fence and the run's last seq is the one given, both read in the
  append's own transaction.
- **E3.** So a log is written in takes of increasing epoch. Once take `e + 1` has
  acquired, no append of an earlier take is accepted, and take `e + 1` reads the whole
  log under its lease (its second look) before it appends anything. A take of an open
  run by `start` or `resume` writes `RunResumed { owner, epoch }` first; `abandon` takes
  the lease and writes no `RunResumed`. The tests therefore check the epoch order on
  the storage's answers to `acquire`, not on the log.
- **E4.** A take renews only through `renew`, which succeeds only while the row holds the
  take's fence, also after expiry if nobody took the lease. After another take
  acquired, every renewal answers `None` and every append `Fenced`: the take stops with
  `LeaseLost` at the first of them, and its `release` leaves the new holder's row alone.
- **E5.** An effect is started only by the take that committed its intent, after the
  append returned `Ok`, which it does only while that take holds the lease. An `Unsafe`
  call has one intent, attempt 1, since a take that finds it open closes it with an
  answer: it is started at most once, whichever workers ran, froze or overlapped. A
  `Safe` call is started at most once per recorded attempt, every attempt with the
  call's key, possibly at the same time as another attempt (section 7). A model request
  is sent at most once per recorded attempt.
- **E6.** Exclusion depends on clocks. Another worker takes the lease only when its
  `now` reaches the holder's `expires_at`, the `now` of the holder's last renewal plus
  the TTL, or after a release. A holder that is polled renews every third of the TTL, so
  as long as the delay of a renewal plus the clocks' disagreement stays under two thirds
  of the TTL, nobody else can take the run. A holder frozen or blocked for longer, or
  clocks that disagree by more, let another worker take it, and E1 to E5 still hold.

Promise 2 rests on E2, E3 and E5 and the replay classes, never on E6 (section 11).

### 26.3 The D-02 review's lease points

Section 19, point 3:

- **Release keeps the epoch.** Unchanged, and relied on: the take after a release, by
  any worker, is the next epoch, so a fence held by a worker that released or lost its
  lease is never accepted again. A take that lost its lease still releases on its way
  out, which does nothing (E4), and renewal never runs after the release (26.1). The
  journal's audit checks that every take is the next epoch, across releases and
  takeovers, and that no renewal succeeds after a release.
- **Re-taking your own lease is explicit.** Renewal goes through `renew`, never
  `acquire`, and a take never acquires a second time. The only way to take a lease the
  same owner holds is `acquire(.., reclaim: true)` when a take begins: always for a
  value with a fresh owner id, where the busy set refuses a second take of the run in
  that value, and for a stable id only with `reclaim_own_leases`. A re-take raises the
  epoch, so any older take of the same owner is fenced and its next renewal answers
  `None`. Test T4.
- **Safety never depends on clocks.** The clock schedules renewals and the waits for a
  held lease, and gives the `now` with which the storage decides expiry. Whether an
  append is accepted and whether a call may run again never read it: a take whose lease
  has lapsed by its own clock goes on until a renewal or an append says the lease was
  taken (E4), and E5 holds with any clocks. The tests freeze a worker past its expiry
  (T2) and run two workers whose clocks disagree by more than the TTL (T3, T6).

### 26.4 How a frozen worker is simulated

A worker is a process of the kill world, a `DurableAgent` value over its own storage
handle, and its take is a future polled by hand (`Process::begin`, section 25). A frozen
worker is one whose take is kept but not polled, while the clock moves on and the other
worker runs; thawing it means polling it again. That is how a process stopped by the
operating system, a paused virtual machine or a blocked thread looks to everyone else:
it does nothing, holds no lock, and when it wakes it goes on from what it believed
before. The world's storage handle yields before each call and after each append, the
tools after their effect, the model before its reply and before each frame, and the
clock in each sleep, so freezing after a poll stops the worker at an await point: in an
append before it commits, after an intent and before its effect, after an effect and
before its outcome, in a model call, a backoff, a renewal, and after `RunFinished`
before the take returns.

A streamed take's host, as `Process::begin` writes it, takes every item that is ready in
one poll, so one poll can carry the take past an append and into the step after it: a
streamed take has fewer places to freeze. `Process::begin_with(.., stepwise)` makes the
host yield after each item, which T5 uses to freeze a streamed take between an intent
and its effect.

These tests use a tick clock (`TickClock`), shared by the processes of a world: time
moves only when the test moves it, and a sleep ends at the first poll after the time
reached its end; a process may read it ahead by a fixed amount. They run in rounds
(`tests/common/duel.rs`): each worker that is not frozen is polled once, then the time
moves one tick. The lease lasts 30 ticks and is renewed every 10. The flaky model's
backoff is 40 ticks, longer than the lease, and the suspend grace 90. A slow world
makes each tool call and each model reply last 60 ticks.

**The journal.** Each world keeps one ordered journal, written by each process's
storage handle in the poll in which the storage answers, and by the tools: every
`acquire` with its owner, `now`, `reclaim` and answer; every `renew` with its fence,
`now` and answer; every `release`; every `append` with its fence, its events and
whether it was accepted, fenced or failed; and every tool effect with its key. Each
entry names its process; a tool learns its process from a `Worker` value the test puts
in the tool context. The checks of who did what, and in what order, run on the
journal (26.5).

The kill tests of D-06 keep their clocks. `TestClock` records each sleep when it is
called, so a pending take adds renewal sleeps to `slept()`; `tests/agent.rs` compares
`waits()`, which leaves them out. On `KillClock` each renewal sleep moves the time by
10 s; the kill tests pass unchanged. In a process that an injected fault killed, the
renewals fail too and are tried again; if the lease expires before the take sees the
fault, the take ends with the dead process's storage error instead of the fault, and
the kill tests accept either.

On a thaw the take is polled before the renewal, so a worker frozen between an intent
and its effect may start the effect before it learns that the lease was taken, as
section 11's worked case says. Whether it does depends on what its renewal was doing
when it froze: a renewal under way at the storage answers first, and the call never
starts. Polling a due renewal first would stop a worker frozen at an await point before
its effect, but not one frozen inside a poll, which is where a synchronous backend's
commit and the start of the effect sit; it would give no guarantee, so the take stays
first.

### 26.5 The two-worker tests

`tests/takeover.rs`. A holds the run first and B is the second worker: two processes
over one storage, model, tools and clock, each with its own owner id unless the test
says otherwise. B takes the run by `resume` when `open_runs` lists it and by `start`
otherwise, unless the test says otherwise.

- **T1. B cannot take a run whose lease is being renewed**
  (`a_lease_being_renewed_is_not_taken_over`). A drives section 8's run in the slow
  world and is polled every round; each model reply and tool call lasts twice the TTL.
  B arrives every 7 rounds from A's `RunStarted` to past A's end, by `start`, `resume`
  or `abandon`, unary and streamed, and is polled every round. No takeover; no renewal
  after expiry; no gap between A's lease writes longer than a third of the TTL and two
  ticks; A's take lasts more than twice the TTL; B takes the lease only after A's
  release, writes nothing, and returns A's answer, or `abandon` returns `Ok(())`. The
  log holds no `RunResumed`.
- **The suspend grace** (`a_suspend_grace_longer_than_the_lease_keeps_the_lease`, the
  review's blocking point 2). In the slow world, with `restart_limit: 1`, A is
  suspended while `search_notes` runs; B is polled every round from then on. The grace
  lasts more than the TTL. B is told `Held` after the lease would have lapsed
  unrenewed, and takes it only after A's release; A returns `Suspended`. B's resume is
  not counted as a restart, so the run ends with its answer, not `RestartLimit`; each
  tool ran once.
- **T2. A frozen, B takes over: the matrix**
  (`a_frozen_worker_is_taken_over_*`). A runs alone and is frozen after its poll `n`,
  for every `n` of an unbroken take (section 8's run) or every third or fourth (the
  three flaky turns). B then runs alone, and A is thawed at B's poll `m`, on a grid of
  B's polls, or after B's end. Every takeover is at B's first try at or after the
  lapse, within two ticks of it, and at most one per duel. The matrix asserts that each
  class was reached at least once: a takeover; a late `Unsafe` effect by A after B's
  take, in each mode; one key run by both workers; `LeaseLost` from a renewal and from
  an append; a renewal after expiry, before anyone took the lease; the model told, and
  not told. Of 2,831 duels, 1,844 have a takeover, 21 a late call to `append_to_note`,
  and 91 a key run by both workers.
- **T2 by `abandon`** (`a_frozen_worker_is_abandoned_once_its_lease_lapsed`). A frozen
  after each poll once its run exists; B abandons alone; A thawed. The run ends
  abandoned with no `RunResumed`, or as A finished it; `append_to_note` runs at most
  once. 37 runs end abandoned, 3 of them with A's late call to `append_to_note`.
- **T3. Clocks that disagree**
  (`a_worker_whose_clock_is_ahead_takes_over_without_harm`). B's clock is ahead by
  twice the TTL. B arrives after each poll of A, takes the lease from a renewing A, and
  both are polled every round, in either order. A stops with `LeaseLost`; exclusion
  fails, as it must without one clock, and the oracle and the audit pass.
- **T4. One owner id in two values** (`workers_under_one_owner_id`). With a stable
  `owner` and `reclaim_own_leases: false`, the second value waits for the renewed lease
  like any other worker: no takeover. With `true`, a misconfiguration without a lock,
  it reclaims the lease at once, and the first take stops with `LeaseLost`. Nothing
  runs twice either way.
- **T5. The row's case, by name** (`a_worker_frozen_after_*`), one call a turn. A frozen
  right after the intent of `append_to_note` committed: B resumes once the lease
  lapsed, answers the call "interrupted" and ends the run with "I could not confirm
  ..."; or B abandons the run, closing the call, with no `RunResumed`. A thawed returns
  `LeaseLost`. The same freeze after the intent of `search_notes`: B runs it again under
  `kill/1/0`, and the answer is the unbroken run's. The logs' event kinds are asserted
  exactly. In the unary take A's call starts on thaw, once, late, under the same key; in
  the streamed take a renewal under way stops A first (26.4). Both are pinned.
- **T6. Seeded random duels** (`random_duels`). 300 fixed seeds over both scripts: each
  worker in its own mode, by `start` or `resume`, takes the run again after `LeaseLost`;
  each is frozen at random for up to three TTLs at a time; B arrives at a random round;
  in a quarter of the duels B's clock is ahead by up to twice the TTL, and a quarter of
  the worlds are slow. A takeover counts as a restart, so the limit is 10. The test
  prints the seeds and asserts, as T2's matrix does, that each class was reached: of
  the 300, 185 have a takeover, 9 a late call by a thawed worker (5 of them to
  `append_to_note`), 39 a key run by both workers, 171 `LeaseLost` from a renewal and
  153 from an append, 204 a renewal after expiry, and 44 the model told.

**The checks.** Every duel runs section 25's oracle on the final log and on what both
workers did, comparing requests in the order first sent, since a thawed worker's late
send repeats an earlier one. The oracle needs a take that returned the run's end; every
test asserts that one did, or that the run ended abandoned. `audit`
(`tests/common/duel.rs`) then reads the journal:

- every take of the lease is the next epoch (E1), and takes the lease only once it was
  released, or at a `now`, the one its taker passed, at or past its expiry, or by the
  same owner reclaiming it; every `Held` answer was due, and names the holder and its
  expiry;
- the expiry the storage answers to a take or a renewal is the caller's `now` plus the
  TTL, checked against the options, not taken from the answer;
- an append is accepted only under the fence that holds the row (E2, E3), a fenced
  append comes from a fence that does not, and a renewal succeeds only for the holder
  and never after its release (E4);
- every tool effect by a process follows an append of that process, accepted, holding
  the call's intent, and each such intent is run at most once (E5); `append_to_note`
  runs at most once per key. A release drops its take's unused intents, so a process
  that takes the run again cannot cover an effect with an intent of its earlier take.
  An effect whose intent's take had lost the lease is a late effect;
- a take that was told it lost the lease, by a renewal answered `None` or a fenced
  append, appends nothing and runs nothing afterwards: it stopped.

Each take ended with the run's recorded outcome, `LeaseLost`, or what the test allows;
each `abandon` with `Ok(())` or `LeaseLost`.

Unit tests of the loop (`src/driver/lease.rs`): a renewal every third of the TTL while
the take is pending; `LeaseLost` at the next renewal after a takeover, with the take
dropped; a ready take polled before a due renewal; a failed renewal tried again, then
the take ended with the error once the lease expired; no spin with a clock whose
sleeps are ready at once.

**Mutation check.** With the renewal loop made to never renew, T1, the grace test, T2's
matrix, T4 and T5 fail. With the loop made to ignore a renewal's `None`, T2's matrices,
T2 by `abandon`, T5 and T6 fail on the audit's check that a take told it lost the lease
appends and runs nothing. With the in-memory storage setting the expiry half a TTL from
`now`, all twelve tests fail on its check of the expiry.

### 26.6 Known edges

- **A late original after the model tries again.** A frozen worker can start an
  `Unsafe` call after the new holder told the model it "may or may not have taken
  effect". If the model then checks, finds nothing and calls the tool again, that is a
  new call with a new key, and both can take effect. Promise 2 is per call and holds,
  but "check before trying again" cannot see an original that has not happened yet.
  Only the effect itself can be fenced: the take's run and epoch in the tool context,
  which the outside system checks, as a fencing token. That is
  [rig-durable #25](https://github.com/radumarias/rig-durable/issues/25), decided by
  D-11: `FencingToken` (section 27); the docs of `IdempotencyKey` and
  `ToolReplay::Unsafe` state the edge. No test reaches it: the kill tests' model never calls a tool again
  after "interrupted".
- A takeover counts as a restart, so workers that keep taking a run from each other
  with no outcome between end it at `restart_limit`.
- A dropped `renew` that lands after the release revives the lease for one TTL (26.1).

### 26.7 Review

The advisor reviewed the plan before it was built and approved it with two blocking
changes, both in the tests:

| # | Point | Done |
|---|---|---|
| 1 | Blocking. The oracle had no independent witness of who did what, and in what order: one journal, tagged by process, of every lease call, append and tool run; the checks on it; a per-worker intent check; each class of schedule counted | The journal and `audit` (26.4, 26.5); the classes asserted in T2's matrix |
| 2 | Blocking. The rule that the grace stay below the TTL was dropped untested: a suspend grace longer than the TTL, B told `Held` throughout, B's resume not a restart | The grace test (26.5) |
| 3 | Renewal may overlap an append or a load of the same worker: say so in the trait docs; update `watch.rs` and section 25 | Done |
| 4 | The existing clocks see the renewal sleeps | `TestClock::waits`; the kill tests checked (26.4) |
| 5 | `LeaseLost` may follow the take's own `RunFinished` | Documented on `RunError::LeaseLost` |
| 6 | A streamed take renews only while polled | Documented on `stream` and `resume_stream` |
| 7 | E3's wording: `abandon` writes no `RunResumed`; check the epochs on the journal | Done |
| 8 | Test gaps: B by `abandon` on a frozen A; the lapse checked with each acquirer's `now`; T6's restart limit and printed seeds; T1's run longer than twice the TTL | Done |
| 9 | Optional: a waiting worker asks again after a third of the TTL at most | Done (26.1) |
| 10 | A dropped renewal after the release costs one TTL | Kept (26.1) |
| 11 | 26.6's edge is right, and no test reaches it | Said (26.6) |
| Q1 | A failed renewal: try again until the lease expires, then end the take | Done, with unit tests |
| Q2 | The fence in the tool context: not in D-07 | The edge documented; [rig-durable #25](https://github.com/radumarias/rig-durable/issues/25) opened for D-11 |
| Q3 | Renewal beside the whole take | Agreed; a unit test polls a ready take before a due renewal |

**Second review.** The advisor reviewed the finished diff and approved it, with nothing
blocking. It ran the tests, clippy and the Wasm check, and mutated the driver and the
storage; two mutations passed T2's matrix and T6: a renewal loop that ignores `None`,
and a storage that sets the expiry half a TTL from `now`. Points 1 and 5 catch them
(26.5's mutation check).

| # | Point | Done |
|---|---|---|
| 1 | The audit took the expiry from the storage's own answer | A take's and a renewal's expiry is checked against `now` plus the TTL of the options; a `Held` answer names the holder and its expiry |
| 2 | An unused intent of a process's earlier take could cover an effect in its later take | A release drops its take's unused intents. T6's late calls went from 10 seeds to 9 |
| 3 | T6 asserted only a takeover and a late call | T6 collects the classes and asserts each was reached (26.5) |
| 4 | The oracle was skipped silently when no take returned the run's end | The frozen matrix, T3 and T4 assert that one did; the audit counts `append_to_note` per key, in place of the abandon matrix's own count |
| 5 | `LeaseLost` from a renewal counted `None` answers, not takes that stopped | After a renewal's `None` or a fenced append, the audit fails on any later append or effect of that take |
| 6 | Docs: `now` read before the renewal; a `renew` that never returns; issue #25; section 24's "beside each step" | 26.1, the `Storage` docs, 26.6, Q2, and section 24's table; [rig-durable #25](https://github.com/radumarias/rig-durable/issues/25) cited in 26.6 and in the docs of `IdempotencyKey` and `ToolReplay::Unsafe` |

## 27. Changes made by D-11

Row D-11: "API review before the first release: naming, what is public, error types,
feature flags, semver hazards". The findings, the advisor's review of them and the
outcome of each are in [api-review-0.1.md](api-review-0.1.md). What changed in the
design:

- **A crash in the examples is a dropped future.** The backends' fault injection is
  only behind the `conformance` feature, through `conformance::AppendFaults`; the
  examples drop the run's future once the tool has done its work (section 14).
- **`resume` takes the `RunId`**, as `start`, `stream` and `resume_stream` do, and both
  streams are `Unpin`.
- **Run ids** refuse control characters too (section 3).
- **Errors.** A wrapped error is the `source()` and is not repeated in the message.
  `StorageError::Backend`'s message is "the storage backend failed".
- **Growth.** The enums users match and the event structs are `#[non_exhaustive]`; the
  types a backend builds are not (section 12).
- **Context values** do not refuse unknown fields, so a tool built against an older
  version reads a value that gained a field.
- **The browser backend** is gated on `wasm32-unknown-unknown` (`target_os = "unknown"`)
  in the code and in `Cargo.toml` alike.
- **The run's start id (owner finding 9, pending).** `RunStarted.start` is 32 lowercase
  hex digits, a random UUID v4 drawn when `RunStarted` is built, and every
  `IdempotencyKey` is `{run}/{start}/{turn}/{index}`. Keys are then unique across logs
  that use the same run id and across a run id started again after `delete` (section
  12). A take reads `start` from the committed `RunStarted`, so a retried `start` that
  finds the run keeps its keys. The crate is unreleased, so log format 1 changed in
  place: `start` is required. `IdempotencyKey` is `#[non_exhaustive]`, with
  `IdempotencyKey::new` for tests of tools.
- **The fencing token (issue #25, finding 32).** Every tool call finds a
  `FencingToken { run, start, epoch }` in its context beside its key, with the epoch of
  the take that committed its intent; it is never recorded. It closes 26.6's first
  edge for a tool whose outside system keeps, per `(run, start)`, the highest epoch it
  has seen and refuses a lower one, atomically with the effect. Epochs increase within
  one run start (26.2, E1); nothing is promised across `delete`. It needs `start`: keyed
  by the run id alone, a system that saw a high epoch from one log would refuse every
  effect of another log's run with the same id. The token's docs state its limits: a
  storage restored from a backup rolls epochs back, and `abandon` of a run whose worker
  is frozen sends nothing newer, so a late effect then is not refused. The two-worker
  audit checks every effect's token: the epoch of its intent's take, and below the
  holder's for a late effect.
- **The `browser` feature is `opfs` (owner finding 11, pending).** It names its
  backend, `OpfsStorage`, as `sqlite` names `SqliteStorage`. The sections above keep the
  old name where they record what an earlier row did.
- **The options grow without breaking (owner finding 12, pending).** `DurableOptions`,
  `RunOptions`, `RetryPolicy` and `RunInput` are `#[non_exhaustive]` and built from
  `Default` (or `RunInput::new`) with `with_*` setters; `RetryPolicy` is no longer
  `Copy`.

## 28. What comes later (D-14)

Row D-14 weighed five items and gave each a go or no-go: a Durable Object backend,
forking a run, log compaction, submission states for long tool calls, and a Wasm MCP
client. The note is [later.md](later.md). Forking (D-15) and long tool calls (D-16) are
a go and have rows in TASKS.md; the other three are a no-go for now, each with a
trigger for coming back to it. Sections 6 and 17 above name D-14 for
snapshots and compaction; later.md section 4 refuses snapshots and defers the rest.

## 29. Changes made by D-13

Row D-13: "`mcp` feature, native only: MCP tools through `rig-rmcp`, recorded and
replayed like any other tool call". Done when: "A run that calls an MCP tool resumes
after a kill without calling it twice".

### 29.1 The crate

Rig 0.47 has no MCP feature in `rig-core` or `rig-agent`; MCP lives in the separate
crate `rig-rmcp`, which rig-agent's docs name as "the native-only `rig-rmcp` crate". Its
releases follow Rig's: `rig-rmcp` 0.47.2 needs `rig-core` 0.47.2 and `rmcp` 3.9 or
later, and has the same minimum Rust version, 1.97.1. The `mcp` feature depends on it
pinned exactly, `=0.47.2`, as `rig-core` and `rig-agent` are, and re-exports it as
`rig_durable::mcp::rig_rmcp` (and `rmcp` through it), so that a host uses the versions
this build was tested with. `rig-rmcp` is a compile error on `wasm32` (rmcp's client
handler must be `Send + Sync`, which Rig's Wasm tool registry is not), so `mcp` is a
compile error there too, as `sqlite` is. It needs a Tokio runtime at call time; the
crate itself still does not.

### 29.2 Recorded and replayed like any tool

`rig-rmcp` turns each MCP tool into a `DynamicTool`: registered on the agent directly,
or kept in step with the server's list by `McpClientHandler` through the agent's
`ToolServerHandle`. Either way the tool is in the turn's catalog and request, and the
driver runs it through the tool path of section 7, unchanged: intent committed before
the request is sent, result committed before the model sees it, the attempt's
`IdempotencyKey` and `FencingToken` in its context. The driver needs no MCP case. A
call cut off by a crash is closed by its replay class.

### 29.3 The replay class of an MCP tool: `Unsafe` unless the host trusts the server

`rig-rmcp` copies the server's `readOnlyHint`, `destructiveHint`, `idempotentHint` and
`openWorldHint` into the tool's Rig annotations. Section 7 makes a tool annotated
read-only or idempotent `Safe`, so with nothing more a server's own word would decide
that a cut-off call is sent again. That is the wrong default:

- The MCP specification says a client must treat tool annotations as untrusted unless
  they come from a trusted server. They are hints for display and policy.
- Rig says the same: `Touches::from_hints`, for annotations Rig cannot check "such as
  those an MCP server sends", never makes a call one that is run again after a restart,
  and `rig-rmcp`'s docs repeat it.
- The two mistakes cost different things. A call wrongly `Unsafe` is answered
  "interrupted, may or may not have taken effect", and the model can check and call
  again. A call wrongly `Safe` repeats a side effect, which is what this crate promises
  not to do.

So `rig_durable::mcp` registers MCP tools with their server's `read_only_hint` and
`idempotent_hint` cleared, `Hints::Untrusted` by default: every call is `Unsafe`. The
title and the destructive and open-world hints stay, for the host's own policies. The
host opts in two ways, both recorded, so that every resume decides the same way:

- `Hints::Trusted` keeps a server's hints, for a server the host vouches for. A tool it
  calls read-only or idempotent is `Safe` and is sent again with the same key.
- `RunOptions::with_tool_replay(name, replay)` sets the class of one tool by name,
  either way, as for any tool (section 7).

The class is fixed at the call's first intent from the definition in the turn's
recorded request, so a server that changes its hints, or a host that changes its
trust, does not change the class of a call already written.

The two ways in are `mcp::tool(McpTool, Hints) -> DynamicTool`, for
`AgentBuilder::dynamic_tool`, and `mcp::ToolSink<S>`, a `ManagedToolSink` that wraps
the agent's `ToolServerHandle` for `McpClientHandler`, so that the tools registered at
connect and after each list change are treated alike. A host that registers MCP tools
straight from `rig-rmcp` still gets them recorded and replayed, with their servers'
hints trusted as if it had written them; the module docs say so.

Clearing the hints was chosen over the alternatives:

- Marking MCP tools some other way: a `ToolDefinition` has no field for it, the
  `DynamicTool` handler reports no footprint, and the liveness probe `rig-rmcp` adds
  is not visible in the catalog. The annotations are the only place recorded with the
  request that the replay class is fixed from.
- A per-run list of untrusted tool names in `RunOptions`: MCP tools come and go with
  the server's list, and a new field in `RunStarted` changes log format 1.
- Distrusting all hints: a local tool's annotations are the host's own code, and
  section 7 trusts them.

### 29.4 The key reaches the server

An MCP tool cannot read its `ToolContext`: the server can only see the request. So with
the `mcp` feature the driver also puts the call's key and token in the context's
`rig_rmcp::McpMeta`, which `rig-rmcp` sends as the request's `_meta`: the key's Display
form under `rig-durable/idempotency-key` (`mcp::IDEMPOTENCY_KEY_META`) and the token's
JSON form under `rig-durable/fencing-token` (`mcp::FENCING_TOKEN_META`). They go over
any `McpMeta` the host put in the inbound context, replacing only those two keys, and
under any `_meta` a tool derives with `McpTool::with_call_meta`, which `rig-rmcp`
applies last. Both names have a prefix, as MCP asks of `_meta` keys that are not its
own, and are stable, like the context keys. A server that deduplicates by the key makes
its tool safe to send again, and may then be trusted.

### 29.5 Tests

`tests/mcp.rs` runs section 8's two calls against an MCP server in the same process,
served by `rmcp` over in-memory duplex pipes on a Tokio runtime. `search_notes` says it
only reads; `append_to_note` says nothing. As in the kill tests, the run is killed at
every append, with the fault before and after the commit, and resumed by a new process
on a new connection to the same server:

- No tool call reaches the server twice. Every recorded call is answered from the log
  or reported cut off, and the answer is the unbroken run's, or the one of a model told
  a call may not have taken effect.
- A kill after `append_to_note`'s result was committed resumes with the server called
  once and the unbroken answer: the row's check.
- A kill that loses `append_to_note`'s result after the server ran it is answered
  "interrupted, may or may not have taken effect" and not run again.
- With `Hints::Trusted`, `search_notes` is `Safe`, and a kill while it ran sends it
  again, with the same key in `_meta`.
- An unbroken run records both calls `Unsafe` and sends each call's key and token; an
  agent whose tools come from `McpClientHandler` through `ToolSink` records them
  `Unsafe` too.

## 30. Changes made by D-15

Row D-15: "Forking a run (later.md section 3): `DurableAgent::fork(from, turn, to)`
copies the raw rows of the steps before turn `turn` into a new open run, found by a dry
replay of the source, and returns the dropped calls; `RunStarted.fork`; the next free
`LOG_FORMAT`, with an upcast; first, if not there yet, fixture logs in format 1 written
by the 0.1.0 release commit `993d13c` (tag `v0.1.0` once the owner makes it)". Done
when: "A fork before the last turn of the two-tool run gives a second answer and runs no
tool again, and returns the dropped calls; the source's stored rows are unchanged; a
fork at an open intent is refused; a new call's key and fencing token carry the fork's
`start`; a fork of a fork and a retried `fork` work; the kill tests pass on the fork;
the 0.1.0 fixture logs, open and finished, still resume".

later.md section 3 is the design; this section fixes what it left open. The advisor
reviewed the plan before the code (30.10). The row's text changed with that review: no
`v0.1.0` tag exists, so the fixtures come from the release commit (30.7).

### 30.1 The API

```rust
impl<S: Storage> DurableAgent<S> {
    /// Makes run `to` from `from`: its steps before turn `turn`, copied. `to` is then an
    /// open run, and `resume(to)` goes on with turn `turn`'s model call.
    pub async fn fork(&self, from: &RunId, turn: u32, to: RunId) -> Result<Forked, RunError>;
}

#[non_exhaustive]
pub struct Forked {
    /// The tool calls of `from` at and after `turn`: in `from`'s log, not in `to`'s.
    pub dropped: Vec<DroppedCall>,
}

#[non_exhaustive]
pub struct DroppedCall {
    pub turn: u32,
    pub index: u32,
    pub name: String,
    pub replay: ToolReplay, // from the call's attempt 1
    pub open: bool,         // its last attempt has no close in `from`'s log
}

pub enum RunError { /* .. */ ForkPoint { turn: u32 }, /* .. */ }
```

- One `DroppedCall` per call, not per attempt, in log order. Model calls are not
  listed: they have no effect outside the run.
- `turn` is Rig's turn number, from 1. A turn the dry replay never reaches, 0 included,
  is `ForkPoint`.
- `from == to` is `RunIdReused`, by the retry rule (30.6).
- The errors, all with nothing written to `to` and nothing ever written to `from`:
  `NotFound` (no event in `from`); `LogTooNew` (any event of `from` is too new);
  `ModelUnavailable` and `ModelChanged` (the agent's model is not `from`'s, so this
  agent could never resume `to`); `Divergence` or `Incompatible` (the dry replay);
  `Decode` (a dropped call's own fields do not read, 30.5); `ForkPoint`; `RunIdReused`;
  `Busy` (this value drives `to`); `Suspended` (a `suspend(to)` ended the wait for
  `to`'s lease); `LeaseLost` and `Storage`.

### 30.2 The event and the log format

```rust
pub struct RunStarted { /* the fields of sections 4 and 27 */
    /// `Some` for a run made by `fork`. For people and tools that read logs; no
    /// decision reads it.
    #[serde(deserialize_with = "Option::deserialize")] // required in format 2
    pub fork: Option<ForkOrigin>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ForkOrigin { pub run: RunId, pub start: String, pub turn: u32 }
```

- `LOG_FORMAT` is 2. Format 2 differs from format 1 in this field only. Whichever of
  D-15 and D-16 merges second takes the next number (later.md section 7), and its
  upcast runs from both older formats.
- Format 2 always writes `"fork"`, as `null` for a run that is not a fork, and a format
  2 `RunStarted` without the key is refused (section 13: readers refuse what the format
  does not allow).
- **The upcast.** `StoredEvent::decode` reads a format 1 `run_started` with a private
  `RunStartedV1`, the format 1 struct, with `deny_unknown_fields`, and upcasts it with
  `fork: None`. A format 1 body that holds a `fork` key is refused. A format 1 event of
  any other kind has the same struct in both formats and is decoded as it is.
- 0.1.0 reads only format 1. It refuses every run this build writes, fork or not, as
  `LogTooNew`, and leaves it untouched (section 13). The CHANGELOG says so.
- A fork's log can hold events of two formats: its `RunStarted` and `RunSuspended` in
  format 2, and the copied rows in the formats they were written in. Every reader
  checks the format per event. Its `at_ms` are not in order: the copied rows keep the
  times they were first written at. No reader checks them; `ForkOrigin`'s docs say so.
- `kind::of(&str) -> Option<&'static str>` (crate-private) maps a stored kind to its
  constant, for `NewEvent.kind`.

### 30.3 The dry replay

`fork` loads `from` once, with no lease: the source is only read, and may be running.
Then (`src/agent/fork.rs`, `DurableAgent::plan`, with the helpers in
`src/driver/fork.rs`):

1. **Look.** No event: `NotFound`. Every event's format: `LogTooNew`. `RunStarted`
   decoded (`Incompatible` when it does not decode and was written by other versions),
   and the agent's model bound and checked against it, as a take's look does.
2. **Cut.** The prefix is the rows before the first `model_call_started` of a turn at
   or after `turn`, read from the row's head, `{ turn }`, without Rig types; a head that
   does not parse is `Decode`. A `run_finished` is never in the prefix: with no cut, the
   prefix is the log less `RunFinished`. So the later turns of the source need not
   decode in this build, and a finished source replays as an open log.
3. **Decode, fatal and grammar.** The prefix is decoded. If it holds a `Fatal` tool
   outcome, which only comes before `RunFinished`, the run ended before the fork point:
   `ForkPoint`. Then `Log::replay` checks the grammar, as a resume does.
4. **Replay.** The machine is built from `RunStarted`, and `Take::steps` runs with a new
   field, `fork_at: Some(turn)`. The model step of `turn` returns at once, before it
   reads the log, with a new crate-private `Stop::ForkPoint`. Where a step would act
   live, it returns `RunError::ForkPoint` first, before any wait or send: the model
   step's `Next::Live`, and the tool step when the call's last attempt is open or there
   is none. `Take::commit`, which every effect follows, refuses in a dry take too. The
   take's `Writer` holds `from`'s id and a fence of epoch 0 that nothing reads: the
   guard in `Take::commit` comes before `Writer::commit`. `finish` is never called. The
   take has an empty tool context and the `Watch` of `to`'s busy entry.
5. **Verdict.**

   | The steps return | `fork` |
   |---|---|
   | `Stop::ForkPoint`, with no event other than `RunResumed` and `RunSuspended` unread | goes on: the fork point is found |
   | `Stop::ForkPoint` with an event unread | `Divergence` at that event |
   | `Done`, a run's end (`Stop::Run`), or a live step | `ForkPoint { turn }` |
   | a divergence or a decode error | `Divergence` or `Decode`, or `Incompatible` when `from` was written by other versions |

   So an open intent before the fork point is refused: the tool step of an open call,
   or the model step of an open call of an earlier turn, would act live. A model call
   of turn `turn` that is open is not before the fork point: it is dropped, like the
   rest of the turn.

   A source that crashed after turn `turn - 1`'s last tool outcome, before turn
   `turn`'s intent, reaches the fork point after its whole log: "asked for" in later.md
   is what the machine asks for on replay. A source that ended with a failure at turn
   `turn`, or at its restart limit or by `abandon` after the last call of turn
   `turn - 1` was closed, reaches it too: the fork is a retry from there.

### 30.4 What is copied, through `Storage`

The rows the dry replay read, before its cursor, other than `RunStarted`, `RunResumed`
and `RunSuspended`, are copied with their `format`, `kind`, `at_ms` and `body` as
stored. They are never decoded and encoded again. The fork is written in one `append`
under `to`'s lease:

| seq | Row | How it is made |
|---|---|---|
| 1 | `RunStarted` | `from`'s `RunStarted` body as JSON, with `start` set to a new start id and `fork` to `{ run: from, start: from's start, turn }`; in `LOG_FORMAT` |
| 2 .. n | the copied rows | as stored in `from` |
| n + 1 | `RunSuspended` | new, in `LOG_FORMAT` |

- **`RunStarted` by JSON patch.** The prompt, history, spec, options, model and
  versions are `from`'s values as `from` stored them, so no Rig type is serialised
  again. The new body is decoded before the append, as every event is. `versions` stays
  `from`'s: it names who wrote the Rig values, which is what `Incompatible` reports.
  The patch works because a format 1 `RunStarted` body is format 2's less `fork`; a
  later format that changes `RunStarted` must upcast the body before the patch
  (`fork_started` says so).
- **`RunSuspended` last.** The fork is a run stopped on purpose before turn `turn`. Its
  first take's `RunResumed` follows a `RunSuspended` and is not a restart (section 6),
  so a fork resumed with `restart_limit: 1` does not end at once. It is written, not
  copied: later.md's "`RunSuspended` is not copied" still holds. The grammar allows it,
  since no call is open at a fork point.
- **Keys and tokens.** A copied tool call is closed and never runs again. A new call in
  the fork gets `IdempotencyKey { run: to, start: fork's start, .. }` and
  `FencingToken { run: to, start: fork's start, epoch }`, with the epoch of the take
  that commits it: at least 2, since the fork's own append was epoch 1 or more. Nothing
  in the driver changed for this.
- **Seqs.** The fork's seqs are its own. A `Divergence` in the fork names its seq.

### 30.5 Leases, order of work and the dropped calls

1. Enter `to` in the busy map (`Busy`).
2. Load `to` with no lease. If it has events, the retry rule (30.6) answers, with no
   lease and nothing written.
3. Load `from` and run 30.3. No lease is taken on `from`, and none on `to` yet, so a
   refused fork leaves no lease row.
4. Take `to`'s lease, waiting while another worker holds it; a `suspend(to)` ends the
   wait. The lease is renewed beside the rest, as in every take.
5. Load `to` again under the lease. If it has events now, the retry rule answers.
6. Append the rows after `Seq::ZERO`, release the lease, return the dropped calls.

The dropped calls are read from `from`'s rows of turns at or after `turn`, by their
heads, this crate's own fields: `turn`, `index`, `attempt`, `name` and `replay` of each
`tool_call_started`, and `turn`, `index` and `attempt` of each close. A head that does
not parse is `Decode`, never a call left out: the list is the host's only warning of
effects that were not undone.

### 30.6 The retry rule

`fork` is retry-safe as `start` is. When `to` has events:

- Its `RunStarted` is read as JSON. Its `fork` must be `{ run: from, turn, .. }`, else
  `RunIdReused`. That covers a `to` that is not a fork, a fork of another run or turn,
  and `from == to`.
- If `from` has events, its formats are checked, and its `start` must be the origin's
  `start`, else `RunIdReused`: `from` was deleted and its id started again. Then `Ok`,
  with the dropped calls read again from `from`, which for a source still running may
  be more than the first call returned (the docs say so).
- If `from` has no event (deleted), `Ok` with an empty list.

A fork whose append failed after it committed is found this way by the retry; one whose
append did not commit left nothing but a lease, which the retry waits out.

### 30.7 The fixture logs of 0.1.0

No `v0.1.0` tag exists: the owner has not published. `git diff 993d13c HEAD -- src`
before this row is D-13 only, so the release pull request's merge commit, rig-durable
#28, `993d13c`, is 0.1.0's code. The logs are written by it, and the rows of D-15 and
D-16 say so. When the tag exists, a later row checks that `git diff v0.1.0 993d13c --
src` is empty.

- **The generator** is `tests/fixtures/format-1/generate.rs`. It is not compiled in this
  tree: cargo builds only `tests/*.rs` and `tests/*/main.rs`. Its doc comment says how
  it is run: in a worktree of `993d13c`, copied in as `tests/generate_fixtures.rs`,
  with `FIXTURES_OUT` set. It uses that commit's own `tests/common/world.rs`.
- **The logs**, one JSON file each, holding the commit, the crate version, the world
  and every stored row (`seq`, `format`, `kind`, `at_ms`, `body`), all format 1; for an
  open log also what 0.1.0 did when it went on with it, the answer and the tools it ran:

  | File | Run |
  |---|---|
  | `finished-unary.json`, `finished-streamed.json` | section 8's run, unbroken |
  | `open-unary.json` | section 8's run, killed with `append_to_note`'s intent open |
  | `open-streamed.json` | section 8's run, killed with turn 2's model call open |
  | `eventful-finished.json` | the flaky three-turn run: failed model attempts, a kill in `search_notes` (`Safe`, run again), in `append_to_note` (`Unsafe`, answered "interrupted") and in a model call, a suspend during a model call, the resumes after each, then its end |
  | `eventful-open.json` | the same, then killed with a model call open |

  Together they hold every event kind of format 1.
- **The test**, `tests/fixtures.rs`, stores the rows as they are, then: every row
  decodes; each log is taken by this build, and a finished one returns its recorded
  answer with nothing run, sent or written, an open one gives 0.1.0's answer and runs
  the tools 0.1.0 ran (none); the stored rows are left byte for byte; and forks of the
  logs before several turns resume, format 1 rows under a format 2 `RunStarted`.
- The files are under `tests/`, which `Cargo.toml`'s `include` leaves out of the
  package.

### 30.8 Tests, by clause of "Done when"

| Clause | Test |
|---|---|
| A fork before the last turn of the two-tool run gives a second answer and runs no tool again | `tests/fork.rs`, `a_fork_before_the_last_turn_answers_again_and_runs_no_tool`: section 8's run, forked before turn 2 and resumed, unary and streamed. Its log is the new `RunStarted` with its origin, turn 1's rows equal to the source's as stored, `RunSuspended`; then the take adds `RunResumed`, a new model call and `RunFinished`. One request is sent, equal to the source's turn 2 request; no tool runs |
| ... and returns the dropped calls | `a_fork_returns_the_calls_it_drops`: none before turn 2; both calls of turn 1, closed, with their classes, before turn 1; the three-turn run killed after `append_to_note` ran in turn 2, forked before turn 2: the call, open. That fork calls it again, under its own key: effects are not undone |
| The source's stored rows are unchanged | The source's rows compared before and after the fork and after the fork's run, in every test of `tests/fork.rs` and `tests/fixtures.rs`; an open source then goes on by itself |
| A fork at an open intent is refused | `a_fork_at_an_open_intent_is_refused_and_does_nothing`: section 8's run killed with `search_notes` (`Safe`) or `append_to_note` (`Unsafe`) open, forked before turn 2: `ForkPoint`; no tool ran, no request was sent, the source is unchanged, and `to` has no event and no lease row. Before turn 1 the same source forks, dropping the open call. `a_fork_point_the_run_does_not_reach_is_refused`: turns 0, 3 and 9, a missing source, a fatal tool outcome, a too-new event after the fork point, a prefix that diverges, and another model |
| A new call's key and fencing token carry the fork's `start` | `a_new_call_in_a_fork_carries_the_forks_start`: section 8 before turn 1 and the three-turn run before turn 2, both modes: every tool the fork runs sees `run: to` and the fork's `start` in its key and token, and the token's epoch is the take's. The kill tests check every key against the fork's `start` too |
| A fork of a fork works | `a_fork_of_a_fork`: a fork of an open fork, as `fork` left it, and of the same fork once finished, each resumed to the answer with no tool run |
| A retried `fork` works | `a_retried_fork_finds_its_fork`: the same `fork` again is `Ok`, with the same dropped calls and nothing written; another turn, another source, a plain run and `from == to` are `RunIdReused`; the source deleted is `Ok`, empty; deleted and started again, `RunIdReused`. `a_fork_cut_by_a_fault_is_made_by_the_retry`: a fault before and after the append commits. `a_fork_dropped_at_any_poll_is_made_by_the_retry`: `fork`'s own future dropped after each poll, then retried |
| The kill tests pass on the fork | `tests/kill.rs`: `a_fork_crashed_at_any_append`, `a_fork_dropped_at_any_poll` and `a_fork_suspended_at_any_poll_changes_nothing` (with `restart_limit: 1`). For section 8's run forked before turns 1 and 2 and the flaky three-turn run before turns 1 to 3, unary and streamed, the source runs unbroken, is forked, and the fork is cut at each append with both faults, at each poll by a drop, and at each poll by a suspend. Section 25's oracle compares it with the unbroken run: the same answer and normalised log, the requests of the turns from the fork point on, and only their tools run, under keys with the fork's `start` |
| The 0.1.0 fixture logs, open and finished, still resume | `tests/fixtures.rs` (30.7) |

Also: unit tests of the upcast and of format 2's required `fork`, of `kind::of`, of the
cut and of the dropped calls (`src/driver/fork.rs`, never short); `a_new_run_is_not_a_fork`.

Mutation check: without the fork's `RunSuspended`, the suspend matrix on the fork fails
with `RestartLimit`.

### 30.9 Docs

The docs of `fork`, `Forked`, `DroppedCall`, `ForkOrigin` and `RunError::ForkPoint` say
where the fork point is, that effects are not undone, that the fork keeps the source's
model, and how a retry behaves. The README and the crate docs gain a paragraph. The
CHANGELOG lists the method, the field, the error and log format 2, with the note that
0.1.0 refuses what this version writes. later.md section 3 points here for the two
points this section settles. Section 29's subsections were numbered 28.x; a separate
commit numbers them 29.x.

### 30.10 Review

The advisor reviewed the plan before the code and found it sound, with two blocking
points:

| # | Point | Done |
|---|---|---|
| 1 | Blocking. The four planned fixtures lack most format 1 kinds: `run_resumed`, `run_suspended`, both interrupts, a `Safe` rerun, a failed model attempt; they can only be written now | Two more logs, `eventful-finished` and `eventful-open`, hold all of them; the test checks every row decodes and that the stored rows stay byte-equal (30.7) |
| 2 | Blocking. The row says "the 0.1.0 tag", which does not exist | The rows of D-15 and D-16 in TASKS.md, and issues #29 and #30, say "the 0.1.0 release commit `993d13c` (tag `v0.1.0` once the owner makes it)"; each fixture file records the commit; no tag is made |
| 3 | `dropped` must not be silently short | A head that does not parse is `Decode`; unit-tested, and in `tests/fork.rs` |
| 4 | Do not turn the grammar's message about a fatal outcome into `ForkPoint` | The decoded prefix is checked for `Fatal` before `Log::replay` |
| 5 | Say what the dry take's `Writer` holds | 30.3, step 4 |
| 6 | A retry of a fork of a running source may return more dropped calls | In `fork`'s docs and 30.6 |
| 7 | `at_ms` is not monotone in a fork | In `ForkOrigin`'s docs and 30.2 |
| 8 | Write down why the JSON patch works | 30.4 and `fork_started` |
| 9 | The open dropped call needs the three-turn script; no lease row only for a refusal before the lease | 30.8 |
| 10 | Tests: a dry take runs nothing at a refused fork; rows after the cut that do not decode; `fork` dropped after each poll | All three, in `tests/fork.rs` |
| 11 | later.md section 3 still says what 30.3 and 30.4 settle | A line there points here |
| Q1 | `RunSuspended` as the fork's last row | Agreed |
| Q2 | JSON patch, keeping `from`'s `versions` | Agreed |
| Q3 | Decode only the prefix | Agreed: a way out of a run whose late turns no longer decode |
| Q4 | "Asked for" is what the machine asks on replay | Agreed |
| Q5 | Keep the model check in `fork` | Kept |
| Q6 | Refuse a format 2 `RunStarted` without `fork` | Refused, with `deserialize_with`; unit-tested both ways |
| Q7 | Single cuts are enough, plus drops inside `fork` | As planned, with the drops inside `fork` |
| Q8 | Fixtures from `993d13c` with the generator kept | With point 2 |
| - | Section 29's subsections numbered 28.x | Numbered 29.x, in a separate commit |

## 31. Changes made by D-16

Row D-16: "Long tool calls (later.md section 5): a tool publishes `Submitted { handle,
deadline_ms }` in its result context, dispatched through Rig's handler table; `LongPoll`
registered beside it; `ToolCallSubmitted`; resume polls a submitted call; a resume with
a handle open is not a restart; parking with `RunSuspended`; finish and abandon close a
submitted call and then `cancel` it; the next free `LOG_FORMAT`". Done when: "A long
`Unsafe` call killed after its handle is committed is polled after resume and its result
reaches the model, and its tool never runs twice; a `Safe` call killed before its handle
runs again with the same key; more kills than `restart_limit` while pending do not end
the run; a takeover while polling does not run the tool again; abandon and the deadline
close a submitted call; a refusing layer stops the tool; a parked run resumed early
parks again without running the tool; the kill tests at the new boundaries pass; the
0.1.0 fixture logs, open and finished, still resume".

later.md section 5 is the design, reviewed twice by the advisor. This section is the
plan of the code: it fixes what later.md left open. The advisor's review of the plan is
applied; 31.14 lists each point and what was done. The format 1 fixtures exist (30.7);
D-15 took format 2, so this row takes format 3 (later.md section 7).

### 31.1 The API

```rust
/// Published by a tool, with `ToolContext::insert_result`, when it started work that
/// outlives the call. Not recorded as a context value: the driver records its fields
/// in `ToolCallSubmitted`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive] // no deny_unknown_fields: a context value (section 27)
pub struct Submitted {
    /// Finds the work again. Recorded as it is; given to `poll` and `cancel`.
    pub handle: serde_json::Value,
    /// When the work is given up: Unix milliseconds, on the same scale as
    /// `Clock::now_ms`.
    pub deadline_ms: u64,
}
impl Submitted { pub fn new(handle: serde_json::Value, deadline_ms: u64) -> Self; }
impl ContextValue for Submitted { const KEY: &'static str = "rig_durable.submitted"; }

pub trait LongPoll: WasmCompatSend + WasmCompatSync {
    /// Reads the state of submitted work. Must have no side effect.
    fn poll<'a>(&'a self, handle: &'a serde_json::Value, context: &'a ToolContext)
        -> WasmBoxedFuture<'a, Polled>;
    /// Best effort: stops the work when the run gives it up. Default: nothing.
    fn cancel<'a>(&'a self, handle: &'a serde_json::Value, context: &'a ToolContext)
        -> WasmBoxedFuture<'a, ()> { Box::pin(async {}) }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Polled {
    /// Not done: poll again after `retry_after_ms`. `status` is shown on the stream.
    Pending { retry_after_ms: u64, status: Option<String> },
    /// Done: what the model is told.
    Done(ToolResult),
}

impl<S: Storage> DurableAgent<S> {
    /// Registers the poller of the tool `name`. A second call for one name replaces
    /// the first.
    pub fn with_long_poll(self, name: impl Into<String>, poller: impl LongPoll + 'static) -> Self;
}

pub struct DurableOptions { /* .. */
    /// A wait between polls longer than this parks the run (31.6). Default 60_000.
    /// Not recorded: the host's policy, like `suspend_grace_ms`.
    pub park_after_ms: u64,
    /// Restarts in a row while a submitted call is pending that end the run as
    /// `RestartLimit` (31.8). Default 100. Not recorded.
    pub pending_restart_limit: u32,
}

pub enum Progress { /* .. */
    /// A poll of the submitted call at `turn` and `index` answered `Pending`. Not
    /// recorded.
    Polled { turn: u32, index: u32, status: Option<String> },
}

pub enum RunError { /* .. */
    /// The run parked itself: a submitted call will not be done for `retry_after_ms`.
    /// `RunSuspended` is the log's last event and the lease is released. Resume the
    /// run after that time, or when the host learns the work is done.
    Parked { retry_after_ms: u64 },
}
```

- The types live in a new module, `src/long.rs`, re-exported at the crate root. The
  poll loop is `src/driver/poll.rs`.
- The pollers are a `BTreeMap<String, Arc<dyn LongPoll>>` on `DurableAgent`, by tool
  name, the name in `ToolCallStarted`. A name that no tool has is not refused: tools
  can be registered later, as MCP tools are.
- `Progress::Submitted` from later.md is not added: the `ToolCallSubmitted` event
  already reaches the stream as `Progress::Committed`. Only `Polled` is new.
- The `handle` is `serde_json::Value`, not a generic: the log stores it as JSON and
  the poller reads it back.

### 31.2 The event and log format 3

```rust
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ToolCallSubmitted {
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    pub handle: serde_json::Value,
    pub deadline_ms: u64,
}
```

- `Event::ToolCallSubmitted`, kind `tool_call_submitted`, in `kind` and `kind::of`.
- `LOG_FORMAT` is 3. Format 3 differs from format 2 in this kind only. Every event is
  written in format 3, so 0.1.0 and a build of format 2 refuse every run this build
  writes as `LogTooNew`, and leave it untouched. The CHANGELOG says so.
- **The upcast.** Format 1 `RunStarted` is upcast as in 30.2. Every other format 1 and
  format 2 event has the same struct in format 3 and is decoded as it is. A
  `tool_call_submitted` row of format 1 or 2 is refused: those formats do not have the
  kind. It gets a new `DecodeError::NotInFormat { seq, kind, format }`.
- `fork` copies rows as stored, so a fork's prefix may hold format 3
  `tool_call_submitted` rows of calls that were closed. Its `RunStarted` patch (30.4)
  is unchanged: format 3 does not change `RunStarted`.
- **Format 2 fixtures.** The upcast from format 2 changes nothing, so it does not need
  them. They are added anyway, because format 2 logs exist: robsidian follows the git
  repo, and main has written format 2 since D-15. `tests/fixtures/format-2/` gets a
  generator like format 1's, run in a worktree of `038cfb2`, and three logs:
  `finished-unary.json`, `open-unary.json` (section 8's run with `append_to_note`'s
  intent open) and `fork-open.json` (a fork of the finished run before turn 2, as
  `fork` left it: a `RunStarted` with `fork: Some`, copied rows, `RunSuspended`).
  `tests/fixtures.rs` runs the same checks on them as on format 1. Every other kind is
  the same struct in formats 1 to 3, and the format 1 logs hold all of them.

### 31.3 The live call

The submit is the ordinary tool call of section 7: intent committed, the tool run
through the handler table with its key and token, so a layer's refusal is answered
`Denied` and nothing is submitted. On `Ok(answer)` the driver reads
`answer.context.result::<Submitted>()`:

| What the tool published | Recorded | Then |
|---|---|---|
| nothing | `ToolCallFinished { Returned(result) }` | as now |
| `Submitted`, a poller registered for the name | `ToolCallSubmitted` | the poll loop (31.4); the returned result is ignored |
| `Submitted`, no poller | `ToolCallFinished { Returned(failed) }`: "`name` started its work, but no poller is registered for `name`, so the run cannot wait for it. It may still take effect. Check before trying again." | the model sees it; the work cannot be read or cancelled |
| a value under the key that does not decode | `ToolCallFinished { Returned(failed) }`, the same wording: "its handle does not decode" | as above |
| `Submitted` with a failed result, or the tool's `Err` | `ToolCallFinished { Returned(failed) }`, the tool's own result, checked before the poller | then `cancel`, after that commit, when a poller is registered: the work is not waited for |
| `Submitted` whose event cannot be recorded (the handle does not round-trip) | `ToolCallFinished { Returned(failed) }`, the same wording: "its handle cannot be recorded", in place of it | then `cancel` with the handle in memory, after that commit |

These keep the run going, as any failed tool result does: a long tool that is
misconfigured is the tool's failure, not the run's. Each says that the work was
started, so the model does not read it as "nothing happened". The work is polled only
for a result that is not failed.

`ToolCallSubmitted` is committed alone, after the tool returned. A suspend raised while
the tool ran gives it the grace of section 14, as now; if it submits within the grace,
`ToolCallSubmitted` is committed and the run parks at once with `RunSuspended` and
returns `Suspended`, without a poll.

### 31.4 The poll loop

The same code runs live, right after `ToolCallSubmitted`, and on resume, for a call
whose last attempt has a handle and no close. Each turn of the loop:

1. If `clock.now_ms() >= deadline_ms`: close the call (31.5), then `cancel`. The
   answer is "`name` did not finish before its deadline and the run stopped waiting.
   It may still take effect. Check before trying again."
2. Poll, through `Watch::run` without grace: a suspend drops the poll, commits
   `RunSuspended` and returns `Suspended`. The poll's context is the host's inbound
   context with the call's `IdempotencyKey` and a `FencingToken` of this take's epoch,
   as a tool attempt gets.
3. `Done(result)`: commit `ToolCallFinished { Returned(result) }` and answer the call.
   A poll that answers `Done` after the deadline passed during it is used: the
   deadline only stops polling.
4. `Pending { retry_after_ms, status }`: send `Progress::Polled`. The wait is
   `min(max(retry_after_ms, 1), deadline_ms - now)`. If the wait is above
   `park_after_ms`, park (31.6). Else sleep the wait on the clock through `Watch::run`
   without grace (a suspend: `RunSuspended`, `Suspended`), and go to 1.

The first poll comes at once after `ToolCallSubmitted`. A poll's answer is not an
event; only `Done` is, as `ToolCallFinished`. The lease is renewed beside the whole
take, so a long loop keeps it (section 26).

On resume the tool step reads the call's attempts as now. An attempt that is open and
has a `ToolCallSubmitted` is polled, `Unsafe` or `Safe` (later.md section 9, decision
4). One without a handle is closed as in section 7: `Unsafe` is "interrupted", `Safe`
runs again with the same key. If no poller is registered for the name now, the call is
answered `ToolCallInterrupted { Some(unavailable) }`: "`name` started work that the app
can no longer follow: no poller is registered for it now. It may still take effect.
Check before trying again." No `cancel` is possible.

**Forks.** A poll happens before any commit, so the commit guard of a dry replay (30.3)
does not cover it. The submitted branch of the tool step sits after `not_dry()`: a dry
replay for a fork stops at a submitted open call as at any open one, with `ForkPoint`,
and polls nothing. A fork that copies a closed submitted call reads its
`ToolCallFinished` and needs no poller. `fork`'s `dropped` lists a pending submitted
call as `open`.

### 31.5 Closing a submitted call, and `cancel` after the commit

| Who closes | Event | `cancel` |
|---|---|---|
| the deadline, live or on resume | `ToolCallInterrupted { Some(gave up) }`, with the wording of 31.4 | after that append returned `Ok`; the run then goes on |
| `abandon` | the close of section 6, `ToolCallInterrupted { Some(interrupted) }`, with `RunFinished { Abandoned }`, one append | after that append returned `Ok`, before the lease is released |
| the restart limit, or the pending restart limit (31.8) | the same, with `RunFinished { RestartLimit }` | the same |
| `finish`, for any other end of the run while a handle is open | the same, with the run's `RunFinished` | the same |

- The deadline is closed with `ToolCallInterrupted` and not `ToolCallFinished`: the
  work did not return. So it does not reset the restart count, as an answer of
  `ToolCallInterrupted` does not (section 6).
- `cancel` runs only after the append that closes the call returned `Ok`. A fenced
  append, or any failed one, never cancels: a stale worker at its deadline never stops
  work the new owner waits for. An append that committed and then reported an error
  does not cancel either; a retried `abandon` finds the run finished and does nothing,
  so that work is not cancelled. `cancel` is best effort, as later.md says.
- `cancel`'s context is the poll's. In `abandon`, which takes no context, it is an
  empty `ToolContext` with the call's key and a token of the abandon's epoch. The docs
  of `LongPoll::cancel` say so: a poller that needs credentials holds them itself.
- `cancel` is awaited inline, bounded on the clock by `suspend_grace_ms`, then left.
  So a `cancel` that hangs cannot hold `abandon`, or the lease, for long. Its docs say
  so.
- **The close looks back past the handle.** `Log::close_open_intent` (for `finish`)
  and `open::close_open` (for `abandon` and the restart limit, from row heads) walk
  back from the end skipping `RunResumed`, `RunSuspended` and `ToolCallSubmitted`, to
  the open intent. Today they skip only `RunResumed`. Without this, `RunFinished` would
  be written over an open call (later.md section 10, point 1). The walk stops at the
  first row that is none of these three. Past a `RunSuspended`, only an intent with a
  handle is closed: a plain suspended run and a fresh fork (`.. ToolCallFinished,
  RunSuspended`) close nothing. Unit tests hold both. `close_open` also returns the
  tool's name and the handle, read from the `tool_call_submitted` row's head, for
  `cancel`.

### 31.6 Parking

- A `Pending` whose wait (31.4) is above `park_after_ms` parks the run: the steps stop
  with a new `Stop::Park { retry_after_ms }`, `finish` commits `RunSuspended` alone and
  returns `RunError::Parked { retry_after_ms }` with the wait, and `drive` releases the
  lease as on every return. A `stream` ends with that error.
- A parked run is an open run. A take of it (`resume`, `start` with the same input)
  writes `RunResumed`, which follows `RunSuspended` and has a handle open, so it is not
  counted. The replay reaches the submitted call and polls once: `Done` goes on,
  `Pending` with a long wait parks again. No tool runs. Each early take adds
  `RunResumed` and `RunSuspended` to the log; the docs of `Parked` tell a host to wait
  `retry_after_ms`.
- `park_after_ms` is not recorded. Whether a take waits or parks changes only
  `RunResumed` and `RunSuspended` events, which replay skips.
- Default 60 s: a poller that says "in a few seconds" keeps the run, one that says "in
  an hour" parks it. A host that never wants to park sets `u64::MAX`.

### 31.7 The grammar

The checks of section 25, with these changes:

- `ToolCallSubmitted` comes directly after the `ToolCallStarted` of the same turn,
  index and attempt, with nothing between, at most once per attempt. Both are written
  by one take, and any other take's append in between would fence the second.
- While the open tool call has a handle, `RunResumed` and `RunSuspended` may follow it.
  `RunSuspended` is still refused while any other call is open, and while a tool call
  without a handle is open.
- A submitted call is closed by `ToolCallFinished { Returned }` or by
  `ToolCallInterrupted { Some(..) }`. `ToolCallInterrupted { None }` after a handle is
  refused: a submitted call is polled, never run again.
- The read cursor claims `ToolCallSubmitted` as part of its call's tool step, and
  `ToolAttempt` gains `submitted: Option<&ToolCallSubmitted>`.

### 31.8 The restart count

Restarts in a row (section 6) are counted from the stored kinds, as now, with two
changes:

- `tool_call_submitted` starts the count over, as `tool_call_finished` does: it is the
  outcome of the submit, an effect that returned.
- A `RunResumed` is not counted when the last event before it, other than `RunResumed`
  and `RunSuspended`, is `tool_call_submitted`: the open call has a committed handle.

So while a handle is open the restart count is 0, however often the app is killed,
taken over or parked. Once the call is closed by `ToolCallInterrupted` (deadline,
missing poller), crashes count again from the `ToolCallSubmitted`.

**The pending count.** The deadline alone does not bound a poll that crashes the app:
an approval tool may submit with a deadline a week away, and a poller that panics at
every poll would then kill the app at every start for a week. So a second count, also
from the stored kinds: the `RunResumed` events since the last `tool_call_submitted`,
while only `RunResumed` and `RunSuspended` follow it, not counting one that directly
follows `RunSuspended`. At `DurableOptions::pending_restart_limit` (not recorded,
default 100) the take ends the run as `RestartLimit` through 31.5's row: the close and
`RunFinished` in one append, then `cancel`. The limit applies only when the pending
count is above 0, so a run with no handle open is never ended by it, even at `0`. A
parked or suspended wait is never counted, so a week of parking is free. A takeover
counts like a crash; the field's docs tell a host with many workers to set it above the
takeovers it expects during one long call.

The restart limit itself can close a submitted call only with `restart_limit: 0`,
which ends a run at any take; it is still handled, by 31.5.

### 31.9 A missing poller

- Live, a tool publishes `Submitted` and no poller is registered: a failed result at
  once, `ToolCallFinished`, and no `ToolCallSubmitted` (31.3).
- On resume, a submitted call whose poller is gone: `ToolCallInterrupted {
  Some(unavailable) }`, as for a removed tool (section 7). No `cancel`.
- At `abandon` or the restart limit, a poller gone: the close is written, and nothing is
  cancelled.

### 31.10 Takeover while polling

Nothing new in the lease code. Worker A polls; frozen past its lease, worker B takes
the run, writes `RunResumed` (not counted), and polls the same handle. A and B may poll
at once; `poll` has no side effect (its contract). Whatever A does on thaw, its next
append is fenced or a renewal says the lease was taken, and it stops with `LeaseLost`:
its `Done` is not recorded, its deadline close is not recorded, and it never calls
`cancel`, since `cancel` follows a successful append only. The tool ran once, by A,
before the handle was committed.

### 31.11 Tests, by clause of "Done when"

The test world (`tests/common/world.rs`) gains long tools: with `World::made_long(..)`,
`search_notes` and `append_to_note` take their effect, then publish `Submitted` with
the call's idempotency key as the handle, so a second submit under one key finds the
same work on the world's server. The poller answers `Pending` for the first `n` polls
of a handle and then `Done`; the unbroken long run answers as the plain one. The
journal records each poll and cancel with its process, key and token, and the audit
(`tests/common/duel.rs`) checks that no take polls or cancels after it learned it lost
the lease, and that a cancel follows the commit of its call's close by the same epoch.
The poller, `n`, the wait, the deadline and what the tool publishes are set per test.

| Clause | Test |
|---|---|
| A long `Unsafe` call killed after its handle is committed is polled after resume and its result reaches the model, and its tool never runs twice | `tests/long.rs`, `an_unsafe_call_killed_after_its_handle_is_polled_after_resume`: crashes at and after the append of `append_to_note`'s handle, and a drop at each poll; every run cut after the handle answers as the unbroken run (not "I could not confirm"), with one submit and one run of the tool |
| A `Safe` call killed before its handle runs again with the same key | `a_safe_call_killed_before_its_handle_runs_again_with_its_key`: a `BeforeCommit` fault at `search_notes`'s handle; attempt 2 runs under the same key and submits the same handle. The `Unsafe` twin is answered "interrupted" and submits nothing |
| More kills than `restart_limit` while pending do not end the run | `kills_while_pending_are_not_restarts`: `restart_limit: 2`, six takes in a row dropped after a poll, each by a new process; the run ends with its answer and counts no restart. `the_pending_restart_limit_ends_a_poll_that_drops_the_take_every_time`: at `pending_restart_limit: 3`, the third resume ends the run as `RestartLimit`, closes the call and cancels it once. Unit tests of both counts |
| A takeover while polling does not run the tool again | `tests/takeover.rs`, `a_worker_frozen_while_polling_is_taken_over`: A frozen in a poll or in a wait; B takes over and polls the same handle to the answer; A thawed stops with `LeaseLost`; each tool ran once, the audit passes, nobody cancels. `a_worker_frozen_past_the_deadline_does_not_cancel`: B gives the calls up and cancels them; A's close is fenced and A cancels nothing |
| Abandon and the deadline close a submitted call | `abandon_closes_a_submitted_call_and_then_cancels`: a parked run abandoned: the close and `RunFinished { Abandoned }` in one append, then one `cancel`; a fault at that append, either way, cancels nothing, and a retried abandon cancels only if the close was not committed. `the_deadline_closes_a_submitted_call_and_then_cancels`: live, and on resume of a parked run after the deadline; the model answers. `the_restart_limit_at_zero_closes_a_submitted_call` |
| A refusing layer stops the tool | `a_denying_layer_stops_the_tool` and `a_proceeding_layer_passes_the_published_context_on` on a handler-table entry, then `a_refusing_layer_stops_a_long_tool` (no run, no submit, no poll; the run goes on) and `a_proceeding_layer_lets_a_long_tool_submit` (`ToolCallSubmitted` and the polled answer) on a durable run. The layer is put on through Rig's public API: `RegisteredTool::handler`, `ErasedHandler::layered`, `Handlers::register_erased` |
| A parked run resumed early parks again without running the tool | `a_parked_run_resumed_early_parks_again`: each take returns `Parked`, the log ends with `RunSuspended`, the lease is free; an early take adds `RunResumed`, one poll and `RunSuspended`, and runs no tool; a stream ends with `Progress::Polled` then `RunSuspended` committed; the run ends with its answer and counts no restart |
| The kill tests at the new boundaries pass | `tests/kill.rs` on the long world, unary and streamed, both shapes: `a_long_call_crashed_at_any_append` (both faults), `a_long_call_dropped_at_any_poll`, `a_long_call_suspended_at_any_poll_changes_nothing` (`restart_limit: 1`), `a_long_call_crashed_while_suspending`, `a_parking_long_call_dropped_at_any_poll`; each with the oracle and the audit. They cut after the tool returned and before its handle commits, after the handle, during a poll, in a wait, between `Done` and its commit, and in the append of a park |
| The 0.1.0 fixture logs, open and finished, still resume | `tests/fixtures.rs`, unchanged for format 1, and the format 2 logs of 31.2 |

Also in `tests/long.rs`: `a_suspend_while_submitting_polling_or_waiting` (a suspend in
the tool that submits within the grace commits `ToolCallSubmitted` and parks without a
poll; a suspend during a poll or a wait; none counted, at `restart_limit: 1`),
`no_poller_live_or_at_resume`, `a_failed_result_with_a_handle_is_recorded_and_cancelled`,
`a_handle_that_does_not_decode_is_a_failed_result`, and the three fork cases of 31.4.
Unit tests: the grammar (each rule of 31.7), both counts, `close_open` and
`close_open_intent` past a handle and not past a plain suspend, and decoding
`tool_call_submitted` in formats 1, 2 and 3.

`finish` closing a submitted call on a run error while polling is tested in parts, not
as a whole. The only ways in are a `Done` result that cannot be recorded and a context
that refuses the key, and neither can be built from outside. Its parts are tested
apart: `close_open_intent` past a handle (`src/driver/log/tests.rs`), and `give_up`
after a committed close (the deadline test).

### 31.12 Docs

The docs of `Submitted`, `LongPoll`, `Polled`, `with_long_poll`, `park_after_ms`,
`Progress::Polled` and `RunError::Parked` state the contract: `poll` has no side
effect, and for MCP `tasks/get` is the only request it may send; `Done` must be
repeatable until it is committed; a frozen worker and its successor may poll one handle
at once; a handle that expired must come back `Done` with a failed result; `cancel` is
best effort and runs after the close is committed. The README and the crate docs gain a
paragraph, and the CHANGELOG lists the items and log format 3. later.md section 5 gets
a line that points here.

### 31.13 Decisions on the open questions

The advisor's answers, taken as the decisions:

1. The deadline closes with `ToolCallInterrupted { Some(gave up) }`. The work did not
   return, and the count must not start over on it.
2. `ToolCallSubmitted` starts the restart count over, and a resume with a handle open
   is not counted. The pending count (31.8) starts at it too.
3. A misconfigured long tool gets a failed result and the run goes on. The result says
   that the work was started.
4. `cancel` in `abandon` gets an empty context with the key and the token. `cancel`
   keeps its context parameter: in a take it carries the host's values.
5. `park_after_ms` is 60 s by default, not recorded. `u64::MAX` opts out.
6. `ToolCallSubmitted` directly after its intent is right for now. A parallel-calls row
   will redo the tool grammar anyway.
7. The three format 2 fixtures are kept, written by `038cfb2`, which each file records.
8. No `Progress::Submitted`: `Progress::Committed` carries the event.
9. `DecodeError::NotInFormat` is a new variant: the row is well formed, in the wrong
   format.

### 31.14 Advisor review

| Point | What was done |
|---|---|
| Blocking 1: a poll that crashes the app is bounded only by the tool's deadline | The pending count and `DurableOptions::pending_restart_limit`, default 100, not recorded (31.8). At the limit the take ends the run as `RestartLimit`: close, then `cancel`. Test: `the_pending_restart_limit_ends_a_poll_that_drops_the_take_every_time` |
| Blocking 2: prove the layer path first, both ways | The first commit of the code is `tests/long.rs` with a proceeding and a denying layer over a handler-table entry, through Rig 0.47.2's public API. Both pass. The durable runs follow: `a_proceeding_layer_lets_a_long_tool_submit`, `a_refusing_layer_stops_a_long_tool`. Submit stays on the handler table |
| Forks: a poll is not covered by the commit guard | The submitted branch sits after `not_dry()` (31.4). Tests: a fork at a submitted open call is `ForkPoint` with no poll; a fork that copies a closed submitted call resumes with no poller; `dropped` lists a pending submitted call as open |
| The deadline's wording | "`name` did not finish before its deadline and the run stopped waiting. It may still take effect. Check before trying again." The no-poller answers say that the work was started (31.3, 31.4) |
| `cancel` inline can hang `abandon` | Bounded on the clock by `suspend_grace_ms`, then left (31.5) |
| A submit with a failed result or `Err` | Polled only on a result that is not failed; otherwise recorded as it is, then `cancel` (31.3). Test: `a_failed_result_with_a_handle_is_recorded_and_cancelled` |
| A suspend during the tool that submits within the grace | Commits `ToolCallSubmitted` and parks without a poll. Test: `a_suspend_while_submitting_polling_or_waiting` |
| The look-back's stop | Stops at the first row that is not `RunResumed`, `RunSuspended` or `ToolCallSubmitted`; a plain suspended run and a fresh fork close nothing. Unit tests in `src/driver/log/tests.rs` and `src/driver/open.rs` |
| A stream that ends with `Parked` | `a_parked_run_resumed_early_parks_again` checks `Progress::Polled`, then `RunSuspended` committed, then the end |
| `DroppedCall.submitted` | Not now, as advised: `DroppedCall` is `non_exhaustive` |
| Answers Q1 to Q9 | Taken as the decisions (31.13) |
| Review 2: `pending_restart_limit: 0` ended every run at its first resume | The limit applies only when the pending count is above 0, and the field's docs say so. Test: `a_pending_restart_limit_of_zero_ends_no_run_without_a_handle` |
| Review 2: a failed result with a handle and no poller read "cannot follow" | The failed result is checked before the poller: the tool's own failure is recorded, and `cancel` runs only when a poller exists. Tested in `a_failed_result_with_a_handle_is_recorded_and_cancelled` |
| Review 2: section 6 on `Divergence` | Section 6 names the exception: while a call is pending, the pending limit ends the run |
| Review 2: a streamed take that parks | `a_parking_long_call_dropped_at_any_poll` asserts that `Progress::Polled` comes before the end of each streamed take that parks |
| Review 2: takeovers count toward the pending limit | Said in the field's docs, with advice for hosts with many workers |
| Review 2: the `finish`-on-error path | 31.11 says it is tested in parts, not as a whole |


## 32. Changes made by D-17

Row D-17: "`OpfsStorage` in a directory the host names: today `OpfsStorage::open(name)`
installs one OPFS VFS over the directory `rig-durable`, so only one tab per origin can
run an agent, whatever vault it serves, and a host cannot keep the log beside its own
data because `SqliteStorage::init` is crate-private. Add `OpfsStorage::open_in(directory,
name)` (its own VFS pool per directory) and a public way to init the schema on a
connection the host opened". Done when: "Two workers in two tabs of one origin each run
an agent on their own directory at the same time and both resume after a kill; a log
opened on a host connection passes the storage conformance suite; `open(name)` keeps
working on existing logs". Found by Robsidian's agent loop, which wants one log per
vault, beside the vault's database in the vault's own sahpool.

### 32.1 The API

```rust
impl OpfsStorage {                    // feature `opfs`, wasm32-unknown-unknown
    pub async fn open(name: &str) -> Result<Self, StorageError>;   // = open_in("rig-durable", name)
    pub async fn open_in(directory: &str, name: &str) -> Result<Self, StorageError>;
    pub fn from_connection(conn: rusqlite::Connection) -> Result<Self, StorageError>;
}
impl SqliteStorage {                  // feature `sqlite`, native
    pub fn from_connection(conn: rusqlite::Connection) -> Result<Self, StorageError>;
}
pub use rusqlite;                     // with `sqlite` (native) or `opfs` (wasm32)
```

All additive. `open_in` and `from_connection` are associated functions of an existing
type, so no new type, option struct or setter is needed: the directory and the
connection are the only inputs, and neither has a sensible default to grow from.

### 32.2 One pool per directory

`open_in` normalizes `directory` as `sqlite-wasm-vfs` 0.3.0 does (empty components
dropped, joined by `/`; `.`, `..` and NUL refused, here with a clear error before the
pool sees them), and installs a sync-access-handle pool over it, named
`rig-durable-opfs:<directory>`. Over `rig-durable` the name stays `rig-durable-opfs`, so
`open(name)` is exactly the 0.1.0 open: same VFS name, same directory, same file name,
same schema. The VFS name is not stored on disk (the pool's file headers hold the
database names), so it could change, but keeping it costs nothing. A database is keyed
by `(directory, name)` in the worker's table of open databases, so two directories may
hold databases of the same name, and a second `open_in` of one returns the same
connection, as `open` did. Opens stay serialized by one async lock per worker.

The lock of section 11 is now per directory: a worker that has a directory's pool
installed holds an exclusive sync access handle on each file there, and another worker
of the origin is refused in that directory only. A host with one directory per vault
therefore runs one agent per vault, each in the worker that holds the vault, in any
number of tabs. A nested directory is fine: the pool skips subdirectories when it scans
its own.

**A directory whose pool is already installed in this worker.** `sqlite-wasm-vfs`
allows one pool per directory per worker and finds a pool by its VFS name:

- installed by an earlier `open_in` (or `open`) in this worker: the same VFS name, so
  the pool is reused, resumed first if it was paused, and given its spare slots;
- installed by the host under its own VFS name: `install` answers `DirectoryInUse`, and
  `open_in` fails with `StorageError::Backend` whose message names the directory and
  says to open the database on that pool and pass the connection to `from_connection`.
  Reusing the host's pool by guessing its VFS name was rejected: the pool's management
  (capacity, pause, clear) is the host's, and `sqlite-wasm-vfs` has no lookup by
  directory.

### 32.3 A connection the host opened

`from_connection` is the native `init` with the journal mode left to the host:

- It refuses `journal_mode` `OFF` and `MEMORY` (every in-memory database has the
  latter), since `append` returns `Ok` only once its events are durable. `DELETE`,
  `TRUNCATE`, `PERSIST` and, natively, `WAL` are kept as the host set them. The native
  `open` still requires WAL and `open_in` still sets `DELETE`.
- It sets a five-second busy timeout and `synchronous = FULL` on the connection, which
  is the storage's from then on.
- It refuses, untouched, a database with tables and no schema version of this crate
  (`user_version` 0). The schema lives in `PRAGMA user_version` and in tables named
  `events` and `leases`, so the log cannot share a database with the host's data; it
  shares the host's directory, pool or VFS instead, in a file of its own. `open` and
  `open_in` keep their 0.1.0 behaviour on such a file (tables added), since nothing has
  been reported there and it is not this row's.

On OPFS the host keeps free slots in its pool for the log: the database file, its
rollback journal during each write and one spare for a statement journal, the same
three that `open_in` keeps (section 23). The host also keeps to one connection per file,
which the pool VFS does not coordinate.

**`rusqlite` in the API.** The connection is a `rusqlite` 0.43 `Connection`, so
`rusqlite` is now in the public API, against the reason given for finding 14 of the API
review (keep `rusqlite`, 0.x, out of the API). There is no way round it for a connection
the host opened: `unsafe` is forbidden in this crate, so a raw `sqlite3*` is out, and a
VFS name alone (`open_on_vfs(vfs, name)`) would serve Robsidian but not a host that sets
up its connection itself (a key, its own flags or pragmas). The cost is small in
practice: `libsqlite3-sys` is a `links = "sqlite3"` crate, so a host that links SQLite
through `rusqlite` already has to use this crate's `rusqlite` minor version. `rusqlite` is
re-exported as `rig_durable::rusqlite`, and the "Versions and stability" lists say that
upgrading it is a new minor release, as for Rig.

### 32.4 Tests, by clause of "Done when"

- **Two tabs, two directories, one kill.** `tests/browser/run.mjs`, check 5. Two pages of
  one persistent Chromium context (two tabs of one origin), each with its own dedicated
  worker, call `agent_start` at the same time: the scripted agent of the examples, on
  the log `agent.sqlite3` in `app/vault-a` and in `app/vault-b`, runs until its
  `append_to_note` call has done its work and then waits inside the tool forever. Both
  calls return 1 (the tool ran once), so both runs are inside their tool and both
  workers hold their own directory's pool at once; the first tab's worker also holds
  the `rig-durable` pool of check 4. The browser and all its processes are then killed
  with SIGKILL. After a restart, two new tabs call `agent_resume` at the same time; each
  finds only its own run open, resumes it to the expected answer without running the
  tool again (0 runs), and leaves no run open. Owner ids are stable per directory, so
  each resume reclaims its own lease at once.
- **A log on a host connection passes the conformance suite.** In the browser, check 1
  runs the suite with faults three times: on `open`, on `open_in("app/conformance",
  ..)`, and on `from_connection` with connections opened on a pool the test installs as
  a host would (VFS `host-app`, directory `host-app/data`). Natively,
  `src/sqlite/tests.rs` runs it on `SqliteStorage::from_connection` over files in the
  default rollback-journal mode and in WAL mode. Also: `open_in` on the host pool's
  directory gives the error of 32.2 (browser); a host connection keeps its journal
  mode and gets `synchronous = FULL`; `OFF` and `MEMORY` are refused; a database with
  tables of its own is refused and left as it was; a log written by `open` is read
  through a host connection and the other way round (native).
- **`open(name)` keeps working on existing logs.** Checks 2 to 4 still open their logs
  with `open`, across a reload, a second worker and a browser restart. Beyond CI, a
  log written by the harness of `main` at `9b6386c` (before this row) in a persistent
  profile was read by this row's harness with `open` on the same origin: see 32.5.

### 32.5 What was observed

Headless Chromium from Playwright 1.63, Linux, one machine, on 2026-12-11:

- `node tests/browser/run.mjs` passes every check. The conformance suite with faults
  passes 22 of 22 cases on `open`, on `open_in` and on `from_connection`. In check 5 the
  kill took 8 processes; after the restart both resumes opened their directory at the
  first attempt and each tool had run once in all.
- With `open_in` changed to ignore its directory (every open in `rig-durable`, as
  before this row), check 5 fails: the second tab's `agent_start` is refused with
  `NoModificationAllowedError` while the first tab's worker holds the pool.
- A log written by the harness of `9b6386c` (`write("legacy.db")`, five events under two
  leases and a finished run) in a persistent profile, then read on the same origin and
  profile by this row's harness (`read("legacy.db")`, through `open`), reads back the
  same, and the next take is epoch 3. This was run once by hand, with a script outside
  the repository, and is not in CI: it needs two builds of the harness.
