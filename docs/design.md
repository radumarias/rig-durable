# rig-durable design

This note fixes the design that rows D-03 to D-09 build. It covers the events, the rule
that an event is committed before its effect happens, replay, idempotency keys for tool
calls, leases, log versioning, how Rig is wrapped without a fork, and the async model on
Wasm. It ends with what is taken from Pi Durable and what differs.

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

1. **Nothing is lost by a crash.** Every model answer and every tool result is in the log
   before anything is done with it. After a restart, `resume` rebuilds the run from its
   log and continues from where it stopped.
2. **A tool with side effects is started at most once per call.** A tool call is
   started again after a crash only if the tool is declared safe to run again
   (section 7). Every other interrupted call is answered "interrupted, may or may not
   have taken effect" and is never run a second time. This holds even when two workers
   race for one run (section 11).
3. **Replay is exact or it stops.** A resumed run either reaches exactly the state the
   log describes or stops with a divergence error. It never guesses.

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
  back with `model_response(ModelTurn)` and `answer(ToolAnswer)`. `rig-agent`'s README
  names hosts that drive runs themselves (an ECS schedule, a job system) as users of it.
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
| `run::prepare_request(spec, capabilities, prompt, history, tools, output_tool, None)` | Builds the request for a model call (pure) |
| `Agent::tool_definitions(Some(prompt))` | The tools offered for a turn |
| `AgentRun::advertise_tools(turn, defs)`, `set_previous_model(label)` | Called before each model answer is fed, live and on replay |
| `Agent::handlers().bind(agent.model_key())` → `ModelHandle::call` / `Handlers::dispatch_stream` | Sends the model call through the agent's handler table |
| `ModelTurn::from_policy(&response, prepared.policy)` | What is recorded and fed back |
| `AgentRun::model_response(turn) -> ModelTurnOutcome` | Feeds an answer; `NeedsResolution` is settled with `resolve_unhandled_invalid_tool_call()` |
| `PendingToolCall::{Execute(ExecCall), Malformed(MalformedCall)}` | `ExecCall` is run; `MalformedCall::answer(None)` answers without running |
| `Agent::tool_server_handle().snapshot().get(name).key()` → `Handlers::bind(key)` → `ToolHandle::call(name, args, ToolContext)` | Runs a tool through the handler table |
| `ToolContext::insert::<IdempotencyKey>(..)` | Gives the tool its idempotency key |
| `ToolDefinition::annotations` (`read_only_hint`, `idempotent_hint`) | Decides whether a tool may run again after a crash |
| `ExecCall::answer(ToolResult)` → `AgentRun::answer` | Feeds a tool result |
| `rig_core::wasm_compat::{WasmCompatSend, WasmCompatSync, WasmBoxedFuture, sleep}`, `rig_core::now_ms()` | The async bounds, the timer and the clock on both targets |

Because effects go through the agent's `Handlers`, Rig's handler layers
(`ErasedHandler::layered`, for example an approval gate) and a `Recorder` installed with
`Handlers::record_to` still see every model and tool call.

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

`rig-cassette`, Rig's own record and replay crate, records after the fact and replays
for tests. It is prior art for the shape of a recorded effect (`EffectRecord`) but not a
write-ahead log.

### 2.4 What this costs, and what would need Rig changes

The stock driver does three things that an outside driver cannot do with public API:

1. **Hooks.** `AgentHook`s run only inside the stock driver. An outside driver cannot
   run a `HookStack`, because `HookContext::new` is crate-private, and `Agent` does not
   expose its hook stack. v0 refuses an agent that has hooks rather than skip them
   silently. It finds them as `Agent::program_names()` minus the layer names in
   `Handlers::descriptors()`.
2. **Dynamic context** (`AgentBuilder::dynamic_context`, retrieval that adds documents
   to each request). The stock driver does it in a crate-private function. v0 refuses an
   agent that has it: those are the `Retrieve` entries of `Agent::required_row()` that
   are not in `ToolServerHandle::retrieval_keys()`. Retrieved tools are supported,
   because `Agent::tool_definitions` does that retrieval publicly and the result is
   recorded in the request.
3. **Conversation memory** (`AgentBuilder::memory`). The stock driver loads and saves a
   rig-memory store. `Agent` does not expose it, so v0 cannot detect it: rig-durable
   ignores it, and the caller passes history explicitly. The README must say so.

None of this needs a fork for v0. Two small additive upstream changes would lift limits
1 and 2: a public `HookContext` constructor with an `Agent::hooks()` accessor, and a
public per-turn request preparation that includes dynamic context. If hooks are
supported later, every hook decision that changes the run (a request patch, a model
choice, an invalid-call resolution, a turn retry) must be recorded as an event, so that
replay does not depend on hooks being deterministic.

### 2.5 The surface D-05 builds

```rust
pub struct DurableOptions {
    pub owner: String,       // lease owner id (section 11)
    pub lease_ttl_ms: u64,   // default 30_000
    pub run: RunOptions,     // copied into each new run's RunStarted (section 4)
}

impl<S: Storage> DurableAgent<S> {
    /// Refuses an agent with hooks or dynamic context (section 2.4).
    pub fn new(agent: rig_agent::Agent, storage: S, options: DurableOptions) -> Result<Self, BuildError>;
    /// Starts run `id`. If its log exists with the same prompt, resumes it instead;
    /// with another prompt, fails with `RunError::RunIdReused`.
    pub async fn start(&self, id: RunId, prompt: impl Into<Message>, history: Vec<Message>)
        -> Result<PromptResponse, RunError>;
    pub async fn resume(&self, id: &RunId) -> Result<PromptResponse, RunError>;
    /// `start` that also yields provisional text deltas and each committed event.
    pub fn stream(&self, id: RunId, prompt: impl Into<Message>, history: Vec<Message>)
        -> impl Stream<Item = Result<Progress, RunError>>;
    /// Stops a run being driven in this process, cleanly (section 14).
    pub async fn suspend(&self, id: &RunId) -> Result<(), RunError>;
    /// Ends a run that cannot go on: appends `RunFinished` with `Abandoned`.
    pub async fn abandon(&self, id: &RunId, reason: String) -> Result<(), RunError>;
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
pub struct RunId(String);

/// Position of an event in its run's log: 1, 2, 3, ... with no gaps.
/// `Seq::ZERO` means "before the first event".
pub struct Seq(u64);

/// Given to every tool call, and the same for every attempt of that call.
/// Display form: "{run}/{turn}/{index}".
pub struct IdempotencyKey {
    pub run: RunId,
    pub turn: u32,  // AgentRunStep::CallModel.turn of the reply that made the call
    pub index: u32, // position of the call in that turn's CallTools list
}
impl rig_core::tool::ContextValue for IdempotencyKey {
    const KEY: &'static str = "rig_durable.idempotency_key";
}
```

The index, not the provider's call id, names a call: Rig documents that calls in one
reply may share an id.

## 4. Events

One enum, serialised as JSON with serde. Every event struct has
`#[serde(deny_unknown_fields)]`. Rig types are stored with Rig's own serde.

```rust
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    RunStarted(RunStarted),
    ModelCallStarted(ModelCallStarted),
    ModelCallFinished(ModelCallFinished),
    ToolCallStarted(ToolCallStarted),
    ToolCallFinished(ToolCallFinished),
    RunFinished(RunFinished),
}

pub struct RunStarted {
    pub prompt: rig_core::completion::Message,
    pub history: Vec<rig_core::completion::Message>,
    pub spec: rig_agent::run::RunSpec,  // the run's own copy: authoritative on resume
    pub options: RunOptions,
    pub model: rig_core::completion::ModelRef, // the default model's label
    pub rig_run_format: u32,            // rig_agent::run::RUN_FORMAT when the run began
}

/// Everything that steers decisions, recorded so that replay decides the same way.
pub struct RunOptions {
    pub restart_limit: u32,          // interrupted attempts of one step in a row; default 3
    pub model_retry: RetryPolicy,    // for model errors Rig marks retryable
    pub tool_replay: BTreeMap<String, ToolReplay>, // overrides by tool name
}
pub struct RetryPolicy { pub max_attempts: u32, pub base_delay_ms: u64, pub max_delay_ms: u64 }

pub struct ModelCallStarted {          // the intent of a model call
    pub turn: u32,
    pub attempt: u32,                  // 1, 2, ... within the turn
    pub model: rig_core::completion::ModelRef,
    /// The exact request. `Some` on attempt 1; `None` on a later attempt, which
    /// sends attempt 1's request again.
    pub request: Option<rig_agent::run::PreparedRequest>,
}

pub struct ModelCallFinished {         // closes exactly one ModelCallStarted
    pub turn: u32,
    pub attempt: u32,
    pub outcome: ModelOutcome,
}
pub enum ModelOutcome {
    Answered(rig_agent::run::ModelTurn), // fed to AgentRun::model_response
    Failed(rig_core::error::ErrorReport),
    Interrupted, // written by resume: the process stopped during the call
    Suspended,   // written by suspend: stopped on purpose, not counted as a crash
}

pub struct ToolCallStarted {           // the intent of a tool call
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    pub call_id: rig_core::message::CallId,
    pub name: String,
    pub args: String,                  // raw JSON arguments, as dispatched
    pub replay: ToolReplay,            // decided at attempt 1, never changed after
}

pub struct ToolCallFinished {          // closes exactly one ToolCallStarted
    pub turn: u32,
    pub index: u32,
    pub attempt: u32,
    pub outcome: ToolOutcome,
}
pub enum ToolOutcome {
    /// The tool returned. `published` is what it published with
    /// `ToolContext::insert_result`; inbound context values are never recorded.
    Returned { result: rig_core::tool::ToolResult,
               published: Option<rig_core::tool::ToolResultContext> },
    /// Written by resume. `answer: Some` closes the call with that result (an unsafe
    /// tool, or a tool no longer registered). `answer: None` means it runs again.
    Interrupted { answer: Option<rig_core::tool::ToolResult> },
}

pub enum ToolReplay { Safe, Unsafe }

pub struct RunFinished {
    pub outcome: Result<rig_agent::run::PromptResponse, RunFailure>,
}
pub struct RunFailure { pub kind: FailureKind, pub message: String }
pub enum FailureKind { Model, MaxTurns, OutputSchema, RestartLimit, Abandoned, Other }
```

Each stored event also carries its `seq`, its log format (section 13) and `at_ms`, the
wall-clock time from `rig_core::now_ms()`. The time is for people. No decision reads it.

Invariants a reader can check:

- The first event is `RunStarted`; `RunFinished`, if present, is the last.
- Every `*Started` is closed by exactly one `*Finished` with the same turn, index and
  attempt. While tools run one at a time, an open intent can only be the last event.
- Attempts of one step are numbered 1, 2, 3 without gaps.

## 5. The commit rule

> An effect starts only after its intent event is durable. An effect's result is
> used only after its outcome event is durable.

In detail:

1. **Intent before effect.** A model call or tool call starts only after `append` of its
   `*Started` event returned `Ok`. `Ok` means the transaction committed with SQLite
   `synchronous = FULL`, so the event survives a power cut as well as a process crash.
2. **Outcome before use.** A model answer or tool result is fed to `AgentRun`, shown as
   committed, or followed by the next effect only after its `*Finished` event is
   durable. The final answer is returned to the caller only after `RunFinished` is
   durable.
3. **Outside inputs are events.** A decision that depends on anything outside the log
   (the current tool registry, the current options, the clock) is written as an event
   before it takes effect. The tool replay class is fixed in `ToolCallStarted`, the
   request in `ModelCallStarted`, the options in `RunStarted`.
4. **Only the lease holder appends** (section 11).

Streamed text from the model is shown to the user as it arrives, marked provisional,
and is never recorded. If the run crashes mid-stream, that text is dropped and the call
is made again. Only the finished `ModelTurn` is recorded, so a streamed and an unstreamed
call produce the same events.

Pure work is not an effect. Building a request with `prepare_request` or asking
`next_step()` happens in memory and may happen before the previous outcome is durable,
as long as nothing is sent or shown. A later optimisation may therefore commit one
outcome and the next intent in one transaction. v0 appends one event per transaction.

Reads made to build a request are not effects either: `Agent::tool_definitions`, and the
retrieval it runs for retrieved tools, change nothing, and what they returned is
recorded in the request.

## 6. Replay

Replay and live running are one code path. The driver always starts from
`AgentRun::from_spec` and asks `next_step()`. At every effect it first looks at the log:
if the log holds the outcome, it uses it; if the log is exhausted, it performs the effect
under the commit rule. The machine is pure and the driver reads no other input, so the
same log always gives the same state.

```rust
async fn drive(&self, id: &RunId) -> Result<PromptResponse, RunError> {
    let lease = self.acquire(id).await?;            // section 11; renewed while driving
    let mut log = Log::load(&self.storage, id).await?; // decode, upcast, check invariants
    if let Some(done) = log.finished() { return done; }
    let start = log.run_started()?;
    let history = start.history.iter().cloned().map(Arc::new).collect();
    let mut run = AgentRun::from_spec(&start.spec, start.prompt.clone(), Some(history));
    loop {
        match run.next_step() {
            Err(error) => return self.finish(&mut log, Err(error.into())).await,
            Ok(AgentRunStep::Done(response)) => return self.finish(&mut log, Ok(response)).await,
            Ok(AgentRunStep::CallModel { prompt, history, turn }) => {
                self.model_step(&mut log, &mut run, turn, prompt, history).await?
            }
            Ok(AgentRunStep::CallTools { calls }) => {
                for (index, call) in calls.into_iter().enumerate() {
                    match call {
                        PendingToolCall::Execute(call) => {
                            let result = self.tool_step(&mut log, &mut run, index, &call).await?;
                            run.answer(call.answer(result))?;
                        }
                        PendingToolCall::Malformed(call) => run.answer(call.answer(None))?,
                        _ => return Err(RunError::UnknownRigStep), // the enum is non_exhaustive
                    }
                }
            }
        }
    }
}
```

`model_step` for turn `t`:

1. Read the recorded attempts of turn `t` from the log, in order. Check attempt 1's
   request against the machine: its `chat_history` must be the `history` and then the
   `prompt` that `next_step()` gave, after the preamble message `prepare_request` puts
   first.
2. If the last attempt is open (started, not finished), the process stopped during it:
   append `ModelCallFinished { outcome: Interrupted }` for it. An open intent is always
   the last event of the log; anywhere else it is a divergence.
3. If the last attempt is `Answered`: call `advertise_tools(t, request.tools)` and
   `set_previous_model(model)` with the recorded request and model, then
   `model_response(turn)`, and return. Nothing is sent.
4. Otherwise decide from the recorded attempts and `RunStarted.options`. Two counts
   are kept apart. Interruptions in a row are the `Interrupted` attempts since the last
   attempt that ended any other way; `Suspended` attempts are skipped and do not end
   the row. If they number `restart_limit`, finish the run with `RestartLimit`. Failed
   attempts are the `Failed` ones; if the last one is not retryable, or they number
   `model_retry.max_attempts`, finish the run with `Model`.
5. Otherwise run attempt `n + 1` live. If the last attempt `Failed`, wait out the retry
   backoff first. On attempt 1, build the request with `prepare_request` for the model
   `RunStarted.model`; if that label is no longer registered, stop with
   `RunError::ModelMissing`. Append `ModelCallStarted`, send the request (attempt 1's on
   a later attempt), append `ModelCallFinished`, and go to step 3.

`tool_step` works the same way with section 7's rules.

**Divergence.** At every step the driver checks the log against the machine. The next
recorded event must be the intent the machine asks for: a `ModelCallStarted` with the
turn `next_step()` returned, or a `ToolCallStarted` whose index, name and arguments match
the call at that index. Events left over after `Done` are also a divergence. On a
divergence the driver appends nothing and returns `RunError::Divergence { seq, expected,
found }`. The host can then leave the run or abandon it (`abandon` appends a
`RunFinished` with `Abandoned`). A divergence means the log is damaged, or the run was
written by a version of Rig or of this crate whose machine behaves differently
(section 13).

**What is not replayed.** A finished run is never replayed; its `RunFinished` is the
answer. A run is never replayed from a saved `AgentRun`: Rig refuses a saved run of
another `RUN_FORMAT`, while the events can still be read. A snapshot of the `AgentRun`
to shorten replay is a later optimisation (D-14, log compaction). v0 runs are short.

## 7. Tool calls: replay classes and idempotency keys

When a tool call's intent is first written, its replay class is fixed:

- `Safe` if the tool's advertised `ToolDefinition` (recorded in the turn's request)
  says `read_only_hint: true` or `idempotent_hint: true`, or the run's
  `options.tool_replay` says `Safe`. These are Rig's tool annotations, which follow
  MCP's. Rig's own `Touches::Reads` reads the same way: "run again after a restart".
- `Unsafe` otherwise, including when nothing is stated.

Every attempt of a call gets the same `IdempotencyKey` in its `ToolContext`. A tool that
changes something outside the app passes the key on (for example as an HTTP
`Idempotency-Key`), or records the keys it has applied, and only then declares
`idempotent_hint: true`. The declaration is the tool's promise that a second call with
the same key and arguments has no further effect.

On resume, an open tool intent is closed like this:

| Class | Tool still registered | What resume appends | Then |
|---|---|---|---|
| `Safe` | yes, and fewer than `restart_limit` interruptions in a row | `ToolCallFinished { Interrupted { answer: None } }` | `ToolCallStarted { attempt + 1 }` and the tool runs again with the same key |
| `Safe` | yes, limit reached | `Interrupted { answer: Some(interrupted result) }` | The model gets the result; the call is not run again |
| `Unsafe` | either | `Interrupted { answer: Some(interrupted result) }` | The model gets the result; the call is not run again |
| `Safe` | no | `Interrupted { answer: Some(unavailable result) }` | The model gets the result |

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
history of runs already written.

A tool that returns an error is not a crash: its `ToolResult` is recorded as `Returned`
and the model sees it, as in a run without rig-durable.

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
in the order of the reply. Run id `r1`.

| seq | Event | Fields that matter |
|---|---|---|
| 1 | `RunStarted` | prompt, history `[]`, spec (with `max_turns: Some(3)`), options, model `default` |
| 2 | `ModelCallStarted` | turn 1, attempt 1, request with both tool definitions |
| 3 | `ModelCallFinished` | turn 1, attempt 1, `Answered`: two tool calls |
| 4 | `ToolCallStarted` | turn 1, index 0, attempt 1, `search_notes`, `{"query":"Lisbon"}`, `Safe` |
| 5 | `ToolCallFinished` | turn 1, index 0, attempt 1, `Returned`: two note names |
| 6 | `ToolCallStarted` | turn 1, index 1, attempt 1, `append_to_note`, `{"note":"Trip plan","text":"..."}`, `Unsafe` |
| 7 | `ToolCallFinished` | turn 1, index 1, attempt 1, `Returned`: ok |
| 8 | `ModelCallStarted` | turn 2, attempt 1, request ending in the two tool results |
| 9 | `ModelCallFinished` | turn 2, attempt 1, `Answered`: text |
| 10 | `RunFinished` | `Ok(PromptResponse)` |

The idempotency keys are `r1/1/0` and `r1/1/1`.

## 9. Worked example: a crash during a model call

Same run as section 8. The on-device model runs out of memory during the turn 2 call and
the operating system kills the app. The log on disk:

| seq | Event |
|---|---|
| 1-7 | as in section 8 |
| 8 | `ModelCallStarted { turn: 2, attempt: 1, request: Some(..) }` |

The app restarts. It asks `open_runs()`, finds `r1`, and calls `resume(r1)`:

1. `acquire(r1)` takes the lease. The app uses one stable owner id per installation, so
   it takes it at once, with a new epoch (section 11).
2. `load(r1, Seq::ZERO)` returns events 1 to 8. `AgentRun::from_spec` builds the
   machine from event 1.
3. `next_step()` returns `CallModel { turn: 1 }`. The log holds attempt 1 of turn 1,
   `Answered` (events 2, 3). The driver calls `advertise_tools`, `set_previous_model`
   and `model_response` with the recorded data. Nothing is sent.
4. `next_step()` returns `CallTools` with two calls. Index 0 matches event 4 and is
   answered with event 5's result. Index 1 matches event 6 and is answered with event
   7's result. No tool runs.
5. `next_step()` returns `CallModel { turn: 2 }`. Event 8 matches, and it is open.
   Resume appends `ModelCallFinished { turn: 2, attempt: 1, outcome: Interrupted }` as
   event 9. One interruption is below the limit of 3.
6. The driver appends `ModelCallStarted { turn: 2, attempt: 2, request: None }` as event
   10, sends attempt 1's request again, and on the answer appends `ModelCallFinished {
   turn: 2, attempt: 2, Answered }` as event 11. `model_response` is called.
7. `next_step()` returns `Done`. `RunFinished` is appended as event 12 and the answer is
   returned. The lease is released.

If the model crashes the app on that request every time, the third interruption in a row
ends the run with `RunFinished { Err(RestartLimit) }` instead of a crash loop. The user
sees an error, not an app that dies at every start.

If the user had moved the app to the background and the host had called `suspend(r1)`,
the call would have been closed with `Suspended`. A suspension does not count towards
the limit.

## 10. Worked example: a crash during a tool call

Same run. This time the app is killed while `append_to_note` runs. The log on disk:

| seq | Event |
|---|---|
| 1-5 | as in section 8 |
| 6 | `ToolCallStarted { turn: 1, index: 1, attempt: 1, name: "append_to_note", replay: Unsafe }` |

`resume(r1)` replays events 1 to 5 as in section 9: the model's first reply and the
`search_notes` result come from the log, and `search_notes` does not run again. Then the
`CallTools` step reaches index 1, which matches event 6, and event 6 is open.

**`append_to_note` is `Unsafe`.** The text may already be in the note. Resume appends:

| seq | Event |
|---|---|
| 7 | `ToolCallFinished { turn: 1, index: 1, attempt: 1, Interrupted { answer: Some(interrupted result) } }` |

and answers the call with that result. The tool does not run again. The driver goes on
live: event 8 is `ModelCallStarted { turn: 2 }`, and the model reads that the append was
interrupted. It can read the note and decide whether to append again, which would be a
new call with a new key. From event 8 on, the run goes on as in section 8.

**If `append_to_note` were declared idempotent.** Say the tool is
`set_note_property(note, key, value)` instead, annotated `idempotent_hint: true`, so
event 6 says `replay: Safe`. Resume appends:

| seq | Event |
|---|---|
| 7 | `ToolCallFinished { turn: 1, index: 1, attempt: 1, Interrupted { answer: None } }` |
| 8 | `ToolCallStarted { turn: 1, index: 1, attempt: 2, ... }` |

and runs the tool again with the same key `r1/1/1`. Setting a property to the same value
twice leaves the note as setting it once. Event 9 is `ToolCallFinished { attempt: 2,
Returned }`, and the run goes on from `ModelCallStarted { turn: 2 }`.

**If the app is killed after the tool returned, before event 7 was written.** The log
on disk is again events 1 to 6, so resume cannot tell this case from the first. That is
why an unsafe tool is never run again: here the note already has the text, and the
model is told "may or may not have taken effect".

## 11. Leases

A lease says which worker drives a run. It is a row next to the log, not an event.

```rust
pub struct Fence { pub owner: String, pub epoch: u64 }
pub struct Lease { pub run: RunId, pub fence: Fence, pub expires_at_ms: u64 }
pub enum Acquired { Taken(Lease), Held { owner: String, expires_at_ms: u64 } }
```

- `acquire(run, owner, ttl, now)` takes the lease when there is none, when it has
  expired, or when `owner` already holds it. Every take raises the epoch by one.
- `renew(lease, ttl, now)` extends the lease if the row still holds its owner and epoch.
  It succeeds after expiry as long as nobody took the lease meanwhile.
- `release(lease)` gives it up.
- `append` checks, in the same transaction as the insert, that the row still holds the
  caller's owner and epoch. A worker whose lease was taken over gets `Fenced` and stops.
  Expiry is never checked at append: only a takeover fences, and a takeover always
  changes the epoch.

While a run is driven, the driver renews every `ttl / 3`. Renewal runs beside the
current step (`futures::future::select`), with `rig_core::wasm_compat::sleep` as the
timer. If a renewal finds the lease taken, the driver drops the step and returns
`RunError::LeaseLost`. Default `ttl`: 30 s.

**Owner ids.** Robsidian runs one process per device, and in a browser the OPFS
database admits one connection, so the host should hold a Web Lock for its lifetime, as
Pi Durable advises for IndexedDB. Such a host uses one stable owner id per installation:
after a crash the restarted app re-takes its own lease at once instead of waiting for it
to expire, and the new epoch fences anything the old process might still write. A host
where several processes share one database uses one owner id per process and waits out
the `ttl` after a crash. Inside one process, `DurableAgent` keeps the set of runs it is
driving and answers a second `resume` of the same run with `RunError::Busy`, so that two
drivers in one process do not fence each other back and forth.

**Why leases do not carry promise 2.** Promise 2 rests on the commit rule and on never
running an `Unsafe` call again, not on lease timing. Take worker A, frozen by the
operating system between appending a tool's intent and running it. Its lease expires and
worker B takes the run. B finds the open intent and, for an `Unsafe` call, closes it as
interrupted without running it. When A wakes, it runs the tool once and then fails to
append (`Fenced`). The tool ran once, and the log says "may or may not have taken
effect", which is true. For a `Safe` call both may run it, with the same key. Leases
keep two workers from doing the same work and keep the log in one order. Fencing keeps a
late worker out of the log.

## 12. Storage

Storage stores encoded events and lease rows. It does not decode events: decoding and
upcasting happen once, in the crate. This replaces the sketch in TASKS.md: `append` is
fenced and checked against the last `Seq`, the clock is passed in so tests can control
time, and the futures are `Send` on native targets (section 14).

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
    fn acquire<'a>(&'a self, run: &'a RunId, owner: &'a str, ttl_ms: u64, now_ms: u64)
        -> BoxFuture<'a, Result<Acquired, StorageError>>;
    /// `None` when the lease was taken by someone else.
    fn renew<'a>(&'a self, lease: &'a Lease, ttl_ms: u64, now_ms: u64)
        -> BoxFuture<'a, Result<Option<Lease>, StorageError>>;
    fn release<'a>(&'a self, lease: &'a Lease) -> BoxFuture<'a, Result<(), StorageError>>;
    /// Runs whose last event is not `run_finished`.
    fn open_runs(&self) -> BoxFuture<'_, Result<Vec<RunId>, StorageError>>;
}

pub enum StorageError {
    Fenced,                    // the lease row holds another owner or epoch
    Conflict { last: Seq },    // `after` was not the last seq
    Backend(Box<dyn std::error::Error + Send + Sync>),
}
```

The SQLite backends share one schema:

```sql
CREATE TABLE events (
  run TEXT NOT NULL, seq INTEGER NOT NULL, format INTEGER NOT NULL,
  kind TEXT NOT NULL, at_ms INTEGER NOT NULL, body TEXT NOT NULL,
  PRIMARY KEY (run, seq)) WITHOUT ROWID;
CREATE TABLE leases (
  run TEXT PRIMARY KEY, owner TEXT NOT NULL, epoch INTEGER NOT NULL,
  expires_at_ms INTEGER NOT NULL) WITHOUT ROWID;
PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;
```

`append` is one `BEGIN IMMEDIATE ... COMMIT`: read the lease row and `max(seq)`, check
both, insert. `PRAGMA user_version` holds the schema version, and each backend migrates
its own tables.

A storage error during a run stops the run (`RunError::Storage`). The driver does not
retry: everything committed is consistent, and `resume` continues from it. Pi Durable
treats storage errors the same way (README, "Errors", rule 1).

The log holds prompts, note text and tool results in plain text, as Rig's own saved runs
do. It stays on the device and is never synced. Protecting the database file at rest is
the host's job. Inbound `ToolContext` values, which may hold credentials, are never
recorded.

## 13. Log versioning

Three things have versions.

**The event format.** `LOG_FORMAT: u16`, 1 at first, is stored on every event. It
changes whenever the event schema changes in any way. Readers refuse unknown event kinds
and unknown fields in rig-durable's own structs; Rig's types inside them follow Rig's
serde. On reading an event:

| Stored format | What the reader does |
|---|---|
| equal to `LOG_FORMAT` | decode |
| older | decode with that format's types, then upcast in memory, one version at a time, to the current types |
| newer | refuse the run (`RunError::LogTooNew`) and leave it untouched |

Stored events are never rewritten. A run refused as too new stays as it is, so a newer
build can still read it. This is Pi Durable's rule for documents and tasks (spec 3.6 and
5.1), applied to events.

**Rig's types inside events.** `Message`, `RunSpec`, `PreparedRequest`, `ModelTurn`,
`ToolResult` and `PromptResponse` are stored with Rig's serde, which changes when Rig
changes. `RunStarted.rig_run_format` records `rig_agent::run::RUN_FORMAT` (7 in Rig
0.47.2). An unfinished run written under another `RUN_FORMAT` is still resumed from its
events: if they decode and replay without divergence, it continues; if not, the run
stops with `RunError::Incompatible` and the host may abandon it. A finished run needs
only its `RunFinished` read. Upgrading Rig is therefore a decision for the crate's
release: the D-06 kill tests run against the logs of the previous release, kept as
fixtures, to show unfinished runs still resume.

**The table schema.** `PRAGMA user_version`, per backend, as in section 12.

## 14. The async model on Wasm

The crate has one code path for native and for `wasm32-unknown-unknown`. It uses Rig's
own bounds, so its bounds always match Rig's:

- `WasmCompatSend` and `WasmCompatSync` are `Send` and `Sync` on native targets and
  empty on `target_family = "wasm"`. `WasmBoxedFuture` is `Send` on native only.
  `rig-http` refuses threaded Wasm (`+atomics`) at compile time, so rig-durable does
  too.
- `Storage` returns `WasmBoxedFuture`. Natively, `DurableAgent::resume(..)` is a `Send`
  future that a host can `tokio::spawn`, mixing freely with Rig's handler futures, which
  are `Send` natively. The TASKS.md sketch used `#[async_trait(?Send)]` everywhere, which
  would make the run future `!Send` on native targets too and force native hosts onto a
  local executor. Boxed futures also keep `dyn Storage` usable.
- In the browser nothing is `Send`. A backend may hold `Rc<RefCell<..>>`; a run is
  started with `wasm_bindgen_futures::spawn_local`.
- No executor is required. Timers use `rig_core::wasm_compat::sleep` (a timer thread
  natively, `setTimeout` in a browser). Time comes from `rig_core::now_ms()`, because
  `std::time::SystemTime::now()` panics on `wasm32-unknown-unknown`.
- Inside one run, work is concurrent but not parallel: lease renewal and the current
  step are polled together with `futures::future::select`. Nothing is spawned.
- SQLite calls are synchronous and short. Natively the backend keeps
  `Mutex<rusqlite::Connection>` (a `Connection` is `Send` but not `Sync`) and never holds
  the guard across an `.await`. In a browser, `sqlite-wasm-rs` on OPFS needs a dedicated
  Web Worker, because OPFS sync access handles exist only there, so the crate's browser
  backend runs in a worker. A transaction runs inside one poll, so two runs' futures can
  never interleave inside a transaction on either target.
- Never hold a `RefCell` borrow or a mutex guard across an `.await`.
- Dropping a run's future drops the effect in flight, and Rig cancels a dispatch when
  its future is dropped. The outcome is not committed, so a drop is the same as a crash
  at that point, and `resume` handles it. `suspend` is the clean stop: it lets a running
  tool finish (with a grace period, after which the tool is dropped and counted as
  interrupted) and closes a running model call as `Suspended`.

## 15. Where the kill tests cut a run

D-06 and D-07 kill a run at every boundary. A kill drops the run's future and the
in-memory state, then calls `resume` on the same storage. Each effect has three cut
points:

- **K1**, during the append of its intent, which then does not commit. Resume sees no
  intent and runs the step as new.
- **K2**, after the intent committed and before the effect starts. Resume finds an open
  intent: a model call or `Safe` tool runs again, an `Unsafe` tool is answered
  "interrupted" though it never ran.
- **K3**, after the effect and before its outcome commits. Resume cannot tell K3 from
  K2, which is the case promise 2 is built for.

The tests count each tool's executions. They pass when every killed run ends with the
same `PromptResponse` as an unbroken run, except where an `Unsafe` call was interrupted,
and when no `Unsafe` tool ever ran twice.

## 16. What is taken from Pi Durable, and what differs

Taken:

| Pi Durable | Where | rig-durable |
|---|---|---|
| Commit intent, perform the effect, commit the outcome ("effect sandwich") | spec 5.2 | Section 5 |
| Nothing is shown before its commit is stored | README "Concepts"; spec 1 | Section 5, rule 2 |
| A tool call's intent is committed before `execute()`; after a crash it reruns only if declared `replay: "safe"`, otherwise the model gets an `interrupted` error result | README "Tools"; spec 8.4 | Section 7, with the safe declaration read from Rig's tool annotations |
| A model request the process died during is a failed attempt and is sent again | README "Failures and Recovery"; spec 8.3 | Section 9 |
| A retried request sends the same committed messages with the same pinned model and settings | spec 8.3 | `ModelCallStarted.request`, sent again unchanged |
| A crash loop is capped: interruptions in a row are counted and end the task at `restartLimit` | spec 5.4 | `restart_limit` (section 6) |
| A close is not a crash and is not counted | spec 5.4 | `Suspended` |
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
| SQLite in WAL mode with `synchronous = NORMAL`; the newest commits may be lost on power failure (README "Storage") | `synchronous = FULL` | With `NORMAL` a power cut can lose an intent whose tool already ran, and the tool would run again |
| Commits throttled partial model output, so a crash keeps it as an aborted entry (spec 8.3) | Streamed text is never recorded | Simpler, and the repeated call produces it again |
| A tool declares `replay: "safe"` in its own definition | Read from Rig's `read_only_hint` and `idempotent_hint`, with per-run overrides | Rig and MCP tools already carry these annotations |
| A tool mints its own idempotency key and memoizes it (`api.memo`, first writer wins) | The driver derives the key from run, turn and index and hands it to the tool | Derived keys need no extra write before the external call |
| The restart count is a field on the task record | Counted from the `Interrupted` outcomes in the log | Every attempt is closed by an event, so the log is self-describing |
| Group commit of many commits per storage call | One transaction per event in v0 | Simplicity first; batching is an optimisation (section 5) |

## 17. Not in v0

- Rig agent hooks, dynamic context and conversation memory (section 2.4).
- Parallel tool calls. The design allows them: the intents of a batch are appended in
  one transaction, the calls run together, and each outcome is appended when it comes.
  Answers are keyed by index, so the order they arrive in does not matter.
- Snapshots of the `AgentRun` and log compaction (D-14).
- Storing the inputs of a request instead of the whole request. Today every turn's
  `ModelCallStarted` holds the full history, so a log grows with the square of the
  turns. For runs of tens of turns with on-device context windows this is a few
  megabytes at most. D-14 can store the cut-off and the pinned inputs instead, as Pi
  Durable does (spec 8.3), and rebuild the request with `prepare_request`.
- MCP tools (D-13). They go through the same tool path; their annotations come from the
  MCP server, so a host may want to trust `idempotent_hint` only for servers it knows.

## 18. Decisions for the owner

1. **Hooks.** v0 drives `AgentRun` itself, so it refuses agents with `AgentHook`s or
   dynamic context and ignores conversation memory. The alternative, the stock driver,
   loses promise 2. Supporting hooks later needs the upstream changes in section 2.4 or
   a hook trait of rig-durable's own.
2. **Default `restart_limit`**: 3 interruptions in a row of one step. Pi Durable uses 5.
   A lower limit ends a crash loop sooner on a phone.
3. **`synchronous = FULL`**: one fsync per event, a few per step. It is the price of
   promise 2 across power loss.
