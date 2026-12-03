# D-05 implementation plan

Row D-05: `DurableAgent`, the wrapper that records each prompt, model response and tool
call as events before acting on them. Done when: a run with two tool calls produces the
event sequence of design note section 8. The note also gives D-05 the differential test
of section 2.2, `Clock`, `RunError`, `DurableOptions` and the `ToolContext` parameter.
This file is deleted before the pull request; what lasts goes into a "Changes made by
D-05" section of `docs/design.md`.

## 1. Where D-05 stops

The note's rule "replay and live running are one code path" is kept by building the
driver so that every outcome is fed to `AgentRun` from the event that was committed
(section 4 below). D-05 builds the live branch of that path; D-06 adds the branch that
reads a recorded outcome instead of performing the effect.

| Row | Gets |
|---|---|
| D-05 | `new` with the hooks and dynamic-context refusal; `start` and `stream` of a **new** run id; `delete`; `open_runs`; the busy guard; lease acquire (waiting for expiry when held) and release on every return path; the live model step, unary and streamed, with `model_retry`; the live tool step with the replay class, the idempotency key in the `ToolContext`, the "unavailable" answer and Rig's dispatch-error table; `finish`, which closes an open intent in the `RunFinished` transaction |
| D-06 | `resume`, `suspend`, `abandon`; `start`/`stream` of an id that has events (same input: resume, which returns a finished run's recorded outcome; other input: `RunIdReused`); `drive_leased` (formats, `LogTooNew`, `ModelChanged`, `RunResumed`, restart count, `RestartLimit`); the replay branch of the model step (history check, recorded answers, open model intents, failed attempts carried over); divergence and `Incompatible`; a real `Progress::Replayed { through }`; the kill tests |
| D-07 | The replay branch of the tool step (recorded results, the open-intent table of section 7, a `Safe` call run again with attempt + 1 and the same key); lease renewal every `ttl / 3` beside the step, `LeaseLost` from renewal; the exactly-once kill tests and the second-worker test |

Until D-06, `start` of an id whose log has any event returns `RunIdReused` (a superset of
the final rule: nothing is written, the lease is released). D-06 narrows it. This keeps
D-05 free of throwaway code.

Section 2.5 is titled "the surface D-05 builds", but `resume`, `suspend` and `abandon`
have no behaviour without D-06. D-05 leaves them out rather than ship stubs; their
signatures stay as in 2.5. **Question for the advisor:** agree, or should D-05 declare
them?

## 2. Public API (all additive; `RunError`, `BuildError`, `Progress` are `#[non_exhaustive]`)

```rust
pub trait Clock: WasmCompatSend + WasmCompatSync {
    fn now_ms(&self) -> u64;
    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()>;
}
pub struct SystemClock;   // rig_core::now_ms, rig_core::wasm_compat::sleep

#[derive(Clone)]          // Debug by hand; Default: owner None, reclaim false, 30_000, SystemClock, RunOptions::default()
pub struct DurableOptions { pub owner: Option<String>, pub reclaim_own_leases: bool,
                            pub lease_ttl_ms: u64, pub clock: Arc<dyn Clock>, pub run: RunOptions }

#[derive(Clone, Debug)]
pub struct RunInput { pub prompt: Message, pub history: Vec<Message> } // + new(prompt), with_history

pub enum Progress {
    Replayed { through: Seq },              // always first; Seq::ZERO for a new run
    Provisional(Item<StreamEvent>),         // a model stream item, not recorded
    Committed { seq: Seq, event: Event },   // after the append returned Ok
    Done(PromptResponse),                   // last, on success
}

pub enum RunError {
    Failed(RunFailure),          // the run ended; RunFinished { Err } is in the log
    RunIdReused, Busy, LeaseLost, // LeaseLost: append answered Fenced
    Storage(StorageError), Encode(serde_json::Error), Decode(DecodeError),
    ModelUnavailable(ErrorReport), // the agent's model key is not served; nothing written
    UnknownRigStep,              // a #[non_exhaustive] Rig enum gave a variant this build lacks
}
pub enum BuildError { Hooks(Vec<String>), DynamicContext(Vec<HandlerKey>) }

impl<S: Storage> DurableAgent<S> {
    pub fn new(agent: Agent, storage: S, options: DurableOptions) -> Result<Self, BuildError>;
    pub async fn start(&self, id: RunId, input: RunInput, context: ToolContext)
        -> Result<PromptResponse, RunError>;
    pub fn stream(&self, id: RunId, input: RunInput, context: ToolContext)
        -> impl Stream<Item = Result<Progress, RunError>> + WasmCompatSend + '_;
    pub async fn delete(&self, id: &RunId) -> Result<(), RunError>;
    pub async fn open_runs(&self) -> Result<Vec<RunId>, RunError>;
    pub fn agent(&self) -> &Agent;  pub fn storage(&self) -> &S;
}
```

`stream` ends with `Done` or with `Err(RunError::Failed)`, so it gives what `start` gives.
It runs the driver future and a `futures::channel::mpsc` receiver in one `poll_fn`;
the sender lives in the driver future, so the receiver is drained before the last item.
Dropping the stream drops the run, which is a crash at that point.

## 3. Module layout

- `clock.rs`: `Clock`, `SystemClock`.
- `error.rs`: `RunError`, `BuildError`, and `PromptError` to `RunFailure` (table below).
- `agent.rs`: `DurableAgent`, `DurableOptions`, `RunInput`, `Progress`; `new`, `start`,
  `stream`, `delete`, `open_runs`; the busy set (`Mutex<BTreeSet<RunId>>` with a drop
  guard); `acquire` (on `Held`, sleep on the clock until `expires_at_ms`, then retry) and
  `release`.
- `driver.rs`: `Take` (lease, `Log`, the bound `ModelHandle`, the decoded `RunStarted`,
  unary or streamed, the progress sender), `steps`, `commit`, `finish`, `Stop`.
- `driver/model.rs`: the model step, unary and streamed, retry and backoff, and
  `unforce_output_tool` (copied from rig-agent 0.47.2 with its MIT notice:
  "Copyright (c) 2024, Playgrounds Analytics Inc.").
- `driver/tool.rs`: the tool step, the replay class, the dispatch-error table, the
  interrupted and unavailable results.
- `Log`: the decoded events of the take with their seqs and the last seq. D-05 only
  appends to it; it has the queries D-06 needs (`request(turn)`, `open_intent()`).

The owner id for `owner: None` is a `uuid` v4 drawn once per `DurableAgent` value, not
per process: two `DurableAgent`s over one storage in one process then behave as two
workers, and the busy set (per value) is enough for the "always reclaim" rule of section
11. `rig_core::id::generate()` is not used: on `wasm32-unknown-unknown` it uses fastrand
without its `js` feature, which seeds with a fixed value, so every tab and reload would
draw the same id. `uuid` with `v4` (and `js` on wasm, as rig-core already enables) is in
the dependency graph already. `futures` moves from dev-dependencies to dependencies
(`std`: `select`, `mpsc`, `now_or_never`).

## 4. How the driver maps `AgentRun` steps to events

`start`: busy guard, bind `agent.handlers().bind(agent.model_key())` (`ModelUnavailable`
if it fails, before anything is written), acquire, `load`; any event means
`RunIdReused`. Otherwise commit `RunStarted { prompt, history, spec: agent.run_spec(),
options: options.run, model: handle.label(), versions }`, build the machine with
`AgentRun::from_spec` from the **decoded** `RunStarted`, run `steps`, then `finish`, then
release (also on host errors).

**Committed values are what the machine sees.** `commit` encodes the events, appends
them at the log's last seq, decodes the stored bodies back, pushes them onto the `Log`,
sends `Progress::Committed`, and returns the decoded events. The request sent to the model
and every outcome fed to `AgentRun` come from those decoded events. So a live take feeds
the machine exactly what a replay of the log would, and a Rig type whose serde does not
round-trip changes the live run too, where the differential test sees it, instead of
making the first resume diverge. The cost is one parse per event. **Question for the
advisor:** keep this, or feed the in-memory values and rely on D-06's tests?

`steps` loops on `next_step()`:

- `Done(response)`: return it; `finish` commits `RunFinished { summary, Ok(response) }`
  and only then is it returned.
- `CallModel { prompt, history, turn }`, model step:
  1. Attempt 1: tools from `agent.tool_definitions(query)`, query = `prompt.rag_text()`
     else the latest history message's (Rig's private `retrieval_query`); spec unforced
     for `handle.capabilities()`; `prepare_request(spec, caps, prompt, &history, tools,
     committed_output_tool, None)`. A failure here ends the run (`Other`).
  2. Commit `ModelCallStarted { turn, attempt, model, request }` (`Some` on attempt 1,
     `None` after); send attempt 1's decoded request with `handle.call` or
     `handle.stream`; commit `ModelCallFinished`.
  3. `Answered` / `Streamed`: `advertise_tools(turn, request.tools)`,
     `set_previous_model(model)`, then `model_response` and the `NeedsResolution` loop
     with `resolve_unhandled_invalid_tool_call`, or `record_streamed_completion_call`
     then `streamed_turn`. A machine error ends the run.
  4. `Failed(report)`: if not `report.retryable`, or the turn's failed attempts reach
     `model_retry.max_attempts`, end the run (`Model`). Else sleep
     `min(base * 2^(failed - 1), max)` on the clock and go to 2 with attempt + 1.
  5. Streamed: each stream item goes through `StreamedTurnAssembler::ingest`; emitted
     items go out as `Progress::Provisional`. An `InvalidToolCall` is first checked
     against the reply's cut-off calls (read ahead with `now_or_never` as Rig does, then
     `keep_pending_cut_off`), else settled by `RunStarted.spec.unhandled_invalid_tool_call`:
     `Ignore` calls `ignore_streamed_invalid_tool_call` and `resolve_pending_invalid`;
     `Fail` calls `resolve_streamed_invalid_tool_call(.., fail())`, whose error ends the
     run, and `finish` closes the open intent with `ModelCallInterrupted`. A stream error
     or a failed `finish()` of the stream is `Failed(ErrorReport::from(&error))`.
- `CallTools { calls }`, each call by its position `index` in the list, every call
  answered before `next_step()` runs again:
  - `Malformed`: `call.answer(None)`, no event (pure, as Rig's driver without hooks).
  - `Execute`, tool step: the turn is `run.turn()`. The catalog is
    `snapshot_with_dynamic(names)`, names = `policy.executable()` of the turn's recorded
    request. Not in it: commit `ToolCallStarted` and `ToolCallInterrupted { answer:
    Some(unavailable) }` in one transaction and answer with it. Else commit
    `ToolCallStarted { turn, index, attempt: 1, call_id, name, args:
    arguments_json(), replay }`, clone the host's `ToolContext`, insert
    `IdempotencyKey { run, turn, index }`, `handlers().bind(tool.key())` and
    `ToolHandle::call`. A bind error goes through the same table as a call error.
    `Ok` and the non-fatal errors are `Returned` (`Denied` as
    `ToolResult::failed(report.refused().into())`, others `report.into()`), committed
    as `ToolCallFinished`, then `run.answer(call.answer(result))` with the decoded
    result. `HandlerUnavailable` / `Divergence` (`ToolDispatch`) and `Cancelled`
    (`Cancelled`, history `run.canonical_history()`) are `Fatal`: `ToolCallFinished
    { Fatal }` and `RunFinished` in one transaction.
  - Any other variant: `RunError::UnknownRigStep`, the run stays open.

Replay class at attempt 1: `options.tool_replay[name]` when present (it wins both ways,
so a host can demote a tool whose annotations it does not trust, section 17), else
`Safe` if the recorded definition says `read_only_hint` or `idempotent_hint` is `true`,
else `Unsafe`. The note's wording ("or the run's `tool_replay` says `Safe`") does not
say what an `Unsafe` override does. **Question for the advisor.**

The unavailable result reuses Rig's wording for a missing tool:
`ToolExecutionError::not_found(..).with_model_feedback(unknown_tool_feedback(name, catalog.names()))`.
The interrupted result is the one of section 7.

`PromptError` to `RunFailure`: `MaxTurns` (history from the error), `Cancelled`
(history from the error), `OutputSchemaMismatch` to `OutputSchema`, `UnknownToolCall`
to `InvalidToolCall`, `Provider` / `Report` from the machine to `Model`, request
building to `Other`, anything else to `Other`. `RunSummary`: the answer's `output()` or
the failure's message, and the tokens of `response.usage` or `run.usage()`.

Turn and index are `usize` in Rig and `u32` in the events; a value that does not fit
ends the run (`Other`). Storage `Fenced` is `LeaseLost`; any other storage error is
`Storage`; neither writes `RunFinished`.

## 5. Where the note cannot be followed as written against Rig 0.47.2

1. **Tool dispatch.** Rig's driver runs a call on the registration its catalog pinned
   (`Beside.handler`, crate-private). `ToolHandle::call` runs on the table entry under
   that registration's key. The registry publishes the same handler there, so they
   differ only if a host replaced that generation key in the table.
2. **The agent's spec cannot set the invalid-call policy.** `unhandled_invalid_tool_call`
   and `max_consecutive_malformed_tool_calls` are `AgentRunner` settings; `AgentBuilder`
   has no setter, so `agent.run_spec()` always says `Fail` and no limit. The `Ignore`
   path of section 5 is then unreachable through the 2.5 API. Plan: the internal
   `drive_new` takes the `RunSpec` to record, `start` passes `agent.run_spec()`, and unit
   tests in the crate pass a changed spec to cover `Ignore` and the malformed-call limit.
   A public per-run spec override is left to D-11. **Question for the advisor.**
3. **Rig's streamed `FinalResponse`** carries the provider's raw choice of the last
   turn; the run's own `PromptResponse` carries the assembled choice. They differ only
   when the last turn had a call dropped by `Ignore`. `stream` returns the run's
   response; the differential test avoids that case and the difference is documented.
4. **`PromptResponse`** has no `PartialEq`, and `output_tool_calls` is
   `#[serde(skip)]` with a crate-private setter. The differential test compares the JSON
   and `output_tool_calls()`. A response read back from `RunFinished` (D-06) reports 0
   output-tool calls.
5. **Model errors.** Rig's driver ends a run on any model error; `model_retry` retries
   the retryable ones. The differential test uses scripts without model errors.
6. **Hooks detection** reads `program_names()` and `descriptors()` in two calls; a
   handler registered between them can skew the count. `dynamic_context` also installs a
   `DynamicContext` hook, so the hooks check catches it; the dynamic-context check of
   2.4 stays as a second line.
7. **Memory** cannot be detected (2.4.3): `new`'s documentation says it is ignored.

## 6. Tests

- `tests/events.rs`, **the Done-when check**: the section 8 run through `start`. Ten
  events in order with the fields of the table: `RunStarted` (history `[]`, `max_turns:
  Some(3)`, model `default`, `Versions::current()`), the turn 1 request with both tool
  definitions, `Answered` with two calls, `search_notes` `{"query":"Lisbon"}` `Safe`,
  `append_to_note` `Unsafe`, the turn 2 request ending in both results, `Answered` text,
  `RunFinished` `Ok` equal (as JSON) to the returned response. The tools saw the keys
  `r1/1/0` and `r1/1/1`. The same run through `stream`: `Streamed` at seq 3 and 9, and the
  progress order `Replayed`, then `Committed` in seq order with `Provisional` items only
  between a `ModelCallStarted` and its `ModelCallFinished`, then `Done`.
- `tests/differential.rs`: one scripted `MockCompletionModel` (rig-core `test-utils` as
  a dev-dependency) and the same tools, through `Agent::prompt` (`.await` and
  `.stream()`) and through `DurableAgent` (`start` and `stream`). Equal response JSON
  and `output_tool_calls()`, equal requests seen by the model, equal tool calls. Scripts:
  the section 8 run; text only; with history; malformed arguments; a tool that returns a
  failed result; a streamed reply cut off at the output limit; the output tool with a
  schema; `MaxTurns`, comparing `RunFailure.history` with Rig's `chat_history`.
- `tests/commit_rule.rs`, with `MemoryStorage::fail_append`: the `ModelCallStarted`
  append fails, the model gets no request; the `ToolCallStarted` append fails, the tool
  does not run; the `ModelCallFinished` or `ToolCallFinished` append fails, nothing
  after it runs; the `RunFinished` append fails, `start` returns an error, not the
  answer. A tool that, when called, finds its own `ToolCallStarted` as the last stored
  event.
- Unit tests in the crate: the replay class (annotations, overrides both ways); the
  backoff schedule; retryable errors retried with `request: None` on a test clock,
  non-retryable ones ending the run; `PromptError` mapping; `new` refusing hooks and
  dynamic context; `RunIdReused`; `Busy`; a tool removed from the registry between turns
  (two events in one append); a dispatch error after deregistering the tool's key
  (`Fatal` and `RunFinished` in one append); `Ignore` and `Fail` mid-stream (the latter
  closing with `ModelCallInterrupted`); a held lease waited out on a test clock; native
  `Send` of the `start` future and the `stream`.
- Checks: `cargo fmt --check`; `cargo clippy --all-targets --all-features -- -D
  warnings` natively and for `wasm32-unknown-unknown`; `cargo test`; `cargo build
  --target wasm32-unknown-unknown`; `cargo +1.97.1 build`; `cargo publish --dry-run`.
