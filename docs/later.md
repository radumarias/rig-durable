# What comes later

Row D-14: "Design note for what comes later, each with a go or no-go: a Durable Object
SQLite backend, forking a run, log compaction, submission states for long tool calls,
and a Wasm MCP client as its own crate". Done when: "Note merged; each accepted item has
a row in this file" (TASKS.md).

This note takes each item in turn: the problem, a design sketch, the cost, the risks,
what it depends on, and a go or no-go with reasons. Section numbers like "section 7"
refer to [design.md](design.md). The proposed rows are at the end, with the questions
for the advisor.

Sources were read on 2026-12-03. They are listed in section 8.

## 1. What decides a go

rig-durable is built for robsidian first and for any Rig user second. Two of
robsidian's fixed rules bear on these items:

- Every AI model runs on the device. There is no cloud model and no model proxy.
- No plaintext, key, note title or search index leaves a device.

The run log holds prompts, note text and tool results in plain text (section 12). It
stays on the device and is never synced. So an item that moves the log or the agent off
the device is of no use to robsidian, and must earn its place from other users alone.

An item is a go when it closes a gap a real host will hit, its design fits the commit
rule and replay as they are, and its cost is in proportion. An item that nobody needs
yet is a no-go with a named trigger for coming back to it. A no-go is not a "never".

| # | Item | Verdict |
|---|---|---|
| 2 | Durable Object SQLite backend | No-go now. Revisit when a user asks; it would be its own crate |
| 3 | Forking a run | Go: `fork` before a turn, for "answer again" without running tools again |
| 4 | Log compaction | No-go now. Snapshots are refused; smaller requests wait for a measured need |
| 5 | Submission states for long tool calls | Go: a committed handle per long call, polled after a restart instead of "interrupted" |
| 6 | Wasm MCP client as its own crate | No-go. Robsidian has no MCP, and any client can already be a Rig tool |

## 2. A Durable Object SQLite backend

### Problem

A Rig agent that runs in a Cloudflare Worker has no SQLite file. A Durable Object has
one: each SQLite-backed object has a private SQLite database, up to 10 GB on the paid
plan [1, 2]. A `Storage` on it would let a Worker host durable runs. The API review
named it as the reason `Storage` stays open (finding 13).

### Design sketch

- **Where the run lives.** The run is driven inside the object that stores its log: one
  object per run, or per user with many runs. Then every storage call is a local,
  synchronous `sql.exec` [1]. A driver outside the object would need a `Storage` that
  forwards each call over RPC, with a round trip per event.
- **Schema.** The schema of section 12, unchanged. `workers-rs` 0.9.0 has `SqlStorage`
  with `exec`, `database_size`, a `transaction` that takes an async closure, and
  `sync()` [3]. It has no binding of `transactionSync`.
- **Atomic append.** `sql.exec` cannot run `BEGIN` [1]. It does not need to: writes made
  without an `await` between them are combined and committed atomically [1]. `append`
  reads the lease row and `max(seq)`, checks both, and inserts, all with no `await`, so
  the check and the insert are one transaction, as `BEGIN IMMEDIATE` gives natively.
- **Durable on `Ok`.** A write goes to memory first and is flushed later. Outgoing
  network messages wait until earlier writes are flushed (the output gate) [1]. That
  covers a tool that calls the network, but not every effect, and not a model on the
  Workers AI binding. So `append` awaits `storage.sync()`, which resolves once every
  pending write is stored [1, 3]. Then `Ok` means durable, as section 12 requires.
- **Leases.** An object runs one thread [4]. The lease and its epoch stay anyway: an
  object can be evicted and built again [4], and an old instance must be fenced like a
  frozen worker (section 11). No change to the rules.
- **Resume.** After an eviction or a deploy, nothing runs until a request or an alarm
  wakes the object. The host sets an alarm for each open run, and the alarm calls
  `resume`.
- **Packaging.** Its own crate, `rig-durable-do`, depending on `worker`. The
  conformance suite runs inside `workerd` through `wrangler dev`, as robsidian's spike
  P0-S4 ran a Rust Durable Object.

### Cost

One Opus high row for the backend and a test harness in `workerd`. CI gains a Node and
`wrangler` job. The crate then follows `worker` releases.

### Risks

- CPU time per request is 30 s by default, up to 5 minutes [2]. Waiting on a model call
  over the network does not count, but a run inside one request is still bounded by it.
- A row is at most 8 MB [2]. Section 17 says a request event can reach a few megabytes
  in a long run. The backend must refuse a larger event with an error, not truncate it.
- A model in a Worker is a cloud model. That is fine for other users and ruled out for
  robsidian.

### Depends on

D-12. Nothing in the core changes.

### Verdict: no-go now

Robsidian cannot use it: the log would hold plaintext on a server, and the agent would
run off the device. No other user has asked. The trait is open and the conformance
suite is public, so anyone can build it outside this repo. The facts above show it
fits without a change to the core. **Revisit when** a user asks for it, or when the
owner wants a hosted example. It is then its own crate, as above.

## 3. Forking a run

### Problem

A chat app wants "answer again" and "go on from here". In rig-durable a chat is a
sequence of runs, and a host can already start a new run with any history. What it
cannot do is go back inside a run. Take a run whose turn 1 called `append_to_note` and
whose turn 2 gave the answer. To get a second answer, the host today must start the
run again from the prompt. The model then calls `append_to_note` again, and the text
is added twice. The host cannot start from "after turn 1" either: `AgentRun::from_spec`
takes a prompt and a history, not a state in the middle of a tool loop.

A fork copies the steps before a point into a new run, which goes on from there. Pi
Durable has forks of a conversation at an entry [5]. The
tools of the copied steps are never run again, and their results are reused.

### Design sketch

```rust
impl<S: Storage> DurableAgent<S> {
    /// Makes run `to` from `from`: its steps before turn `turn`, copied. `to` is then
    /// an open run; `resume(to)` goes on with turn `turn`'s model call.
    pub async fn fork(&self, from: &RunId, turn: u32, to: RunId) -> Result<(), RunError>;
}
```

- **The fork point is a turn.** "Before turn `t`" means after every tool call of turn
  `t - 1` is answered and before turn `t`'s model call. That is the only point where the
  machine waits on nothing: no tool index of a batch is half answered (section 3). To
  answer again, a host forks before the last turn. `t = 1` gives a run with the same
  prompt and no steps, which is the same as a new `start`.
- **What is copied.** A new `RunStarted` with the source's prompt, history, spec,
  options, model and versions, a new `start` (section 27), and a new field
  `fork: Option<ForkOrigin { run, start, turn }>` for people and tools that read logs.
  Then every `Model*` and `Tool*` event of turns below `t`, in order, with its `at_ms`.
  `RunResumed` and `RunSuspended` are not copied, so the fork starts with no restarts.
  The fork is written in one `append`, under the fork's own new lease.
- **What is refused.** A source this build cannot read (`LogTooNew`). A turn `t` that
  the source never asked for, or whose previous turn still has an open intent (the
  source is running, or crashed there): `RunError::ForkPoint`. A `to` that already
  exists: `RunIdReused`.
- **Replay.** The fork replays with the source's own machine from the same `RunStarted`
  data, so the history check of section 6 holds by construction, and it is checked as
  in every resume. Nothing about replay changes.
- **Keys.** Copied tool calls are closed and never run again, so their keys, which now
  carry the fork's `start`, are never used. A new call in the fork has a new key. The
  fencing token starts at the fork's first epoch.
- **The source is not touched.** It is only read, and may be running. It may be deleted
  later; the fork does not refer to it.
- **Log format.** The new `RunStarted` field changes `LOG_FORMAT` to 2. A format 1
  `RunStarted` is read as `fork: None` (section 13's upcast). A build that reads only
  format 1 refuses a fork as `LogTooNew`, as it must.

A changed model for the answer ("answer again with the bigger model") is not part of
this sketch: `RunStarted.model` binds every call of a run (section 6). See question 3.

### Cost

One row, Opus xhigh: it writes a log that replay must accept, and a mistake shows only
when a fork is resumed after a crash. The kill tests gain a fork at every turn of the
two-tool run, resumed and killed at every boundary.

### Risks

- A fork copies the requests of the copied turns, so its log is as big as the source's.
  Section 4 makes that cheap for the runs we expect.
- A copied `ToolCallInterrupted { answer: Some(..) }` keeps saying "may or may not have
  taken effect" in the fork. That is still true.
- The first log format change. It needs the fixture test of section 13 to keep format 1
  logs readable.

### Depends on

D-12. If item 5 is built too, the two format changes should ship in one release
(question 5).

### Verdict: go

It closes a real gap: without it, "answer again" in a run that changed something either
repeats a side effect or is not offered. It reuses replay as it is and adds one field and
one method. Robsidian's agent proposes edits and answers in a chat, where "answer again"
is expected.

## 4. Log compaction

### Problem

Two costs grow with a run. Every `ModelCallStarted` holds the whole request, so a log
grows with the square of the turns (section 17). And a resume replays every event from
the start, decoding each request and comparing its history (section 6). Pi Durable uses
"compaction" for a third thing: summarising older messages so that the model's context
fits its window [5]. That one is about what the model sees, not about the log.

### Three designs

1. **Snapshots of `AgentRun`.** Save the machine every few turns and replay from the
   snapshot. Rejected. Rig refuses a saved run of another `RUN_FORMAT`, which every Rig
   upgrade may change (section 6). And the history check, which is what makes replay
   exact or stop (promise 3), would then run only from the snapshot on.
2. **Smaller requests.** Store a request as the seq of the previous turn's request plus
   the messages and tools that differ, and rebuild the whole request when it is needed.
   The log then grows linearly. Replay still checks every turn. The risk is in the
   rebuild: it must give the exact request that was sent, across Rig upgrades. Section
   17 also names storing only the inputs and calling `prepare_request` again; that ties
   the log to `prepare_request` giving the same request after a Rig upgrade, which Rig
   does not promise (section 2.2).
3. **Context compaction.** Within one run, Rig's `AgentRun` has no step that replaces
   older history with a summary. Between runs, the host already chooses the history it
   passes to `start`, and may summarise it there. Nothing in this crate is needed for
   that.

### Cost

Design 2 is one Opus xhigh row and a log format change. Design 1 is not offered.
Design 3 is the host's.

### Risks

Design 2's rebuild is a new way for replay to go wrong silently: a request rebuilt
differently from the one sent is a divergence nobody sees, because the model's answer
was recorded against the original.

### Depends on

A measurement of real runs. Robsidian's P3-07 runs agents with on-device context
windows of a few thousand tokens. Such a window caps each request, so the log of a run
of `n` turns is at most `n` times one window.

### Verdict: no-go now

Section 17 estimates a few megabytes for tens of turns, and a small context window caps
it further. `delete` already removes finished runs. No host has shown a log or a replay
that is too slow. **Revisit when** a host measures a log above 8 MB for one run, or a
resume that takes longer than a second before its first live step. Design 2 is then the
way, and the measurement belongs in its row.

## 5. Submission states for long tool calls

### Problem

A tool call that takes minutes or hours today holds the run for all of that time. If
the app is killed meanwhile, as a phone kills a background app, the call's intent is
open on resume. An `Unsafe` call is then answered "interrupted, may or may not have
taken effect" (section 7), though the work may still be going on and may succeed. A
`Safe` call starts again, and starts the work again. Neither is what the tool wants:
it wants to find its work again and wait for it.

Examples: a CI job, a long download or conversion, a request for a person's approval
that the user answers tomorrow. MCP now has a standard shape for this. The Tasks
extension lets a server answer `tools/call` with a task id; the client polls
`tasks/get` for the states `working`, `input_required`, `completed`, `failed` and
`cancelled`, and should store the task id so that it can poll again after a restart
[6]. `rmcp` 3.12.1 has the types for it (`CreateTaskResult`) and a server-side task
manager. Pi Durable has "tools that park": a tool returns a park instead of a result,
holds no process, and runs again when woken [5].

### Design sketch

A long call is split in two effects. Submitting starts the work and returns a handle.
Polling reads the state of the work by its handle, and has no side effect.

```rust
pub trait LongTool: WasmCompatSend + WasmCompatSync {
    /// Starts the work, or finds it again by `key`. A result may come back at once.
    fn submit<'a>(&'a self, args: &'a str, key: &'a IdempotencyKey, context: &'a ToolContext)
        -> WasmBoxedFuture<'a, Result<Submitted, ToolResult>>;
    /// Reads the state of submitted work. Has no side effect, so it may run any number
    /// of times, also after a restart.
    fn poll<'a>(&'a self, handle: &'a serde_json::Value, context: &'a ToolContext)
        -> WasmBoxedFuture<'a, Polled>;
}
pub enum Submitted { Handle(serde_json::Value), Done(ToolResult) }
pub enum Polled { Pending { retry_after_ms: u64, status: Option<String> }, Done(ToolResult) }
```

- **Registering.** `DurableAgent::with_long_tool(name, tool)`. The agent must have a
  Rig tool of that name, which gives the definition the model sees. Calls of that name
  go to the `LongTool`, not through Rig's handler table.
- **A new event.** `ToolCallSubmitted { turn, index, attempt, handle }`, between
  `ToolCallStarted` and `ToolCallFinished`. Its order follows the commit rule: the
  intent is committed, `submit` runs, the handle is committed, then the driver polls,
  waiting `retry_after_ms` on the clock between polls. A poll's answer is not an event;
  only `Done` is, as `ToolCallFinished`. `Submitted::Done` skips the handle.
- **Resume.** An open call with a handle is polled again. This holds for `Unsafe`
  calls too: polling has no side effect, and the work was submitted once. An open call
  with no handle is closed as today (section 7): `Unsafe` is "interrupted", `Safe` runs
  `submit` again with the same key, which finds the work again.
- **Suspend.** A call with a committed handle is stopped at once, without the grace of
  section 14: nothing is lost by stopping a poll. `RunSuspended` is appended. This is
  the run "parked". The host resumes it at start-up or when it learns that the work is
  done.
- **Restart count.** `ToolCallSubmitted` is a committed outcome and starts the count
  over (section 6). A run that waits through many kills is not ended by them.
- **Progress.** `Progress::Submitted` and `Progress::Polled { status }` on the streams,
  not recorded, so a UI can show "waiting for approval".
- **MCP Tasks.** A later adapter, native only, makes an MCP tool a `LongTool`: `submit`
  sends `tools/call` with the Tasks capability, and the server's answer is either a
  result (`Done`) or a task id (`Handle`); `poll` is `tasks/get`. `input_required`
  needs an answer from the host and is out of scope for the first version: it is
  returned to the model as a failed result.

### Cost

One row, Opus xhigh, with the advisor: a new event, a change to resume and suspend,
and kill tests at the new boundaries (after submit and before the handle is committed,
after the handle, during a poll, during a suspend while parked). The MCP adapter is a
second, smaller row.

### Risks

- **Rig's handler layers are bypassed** for a long tool. An approval gate installed as
  a layer does not see its calls. The docs must say so; a long tool that needs a gate
  does it in `submit`. See question 2.
- **The window between submit and its handle's commit** is the K3 window of section 15.
  It stays as today: an `Unsafe` long tool that is killed there is "interrupted". A
  `LongTool` that finds work by key avoids it, and should declare itself `Safe`.
- **Handles may expire.** An MCP task has a TTL [6]. A poll of an expired handle must
  come back `Done` with a failed result, not `Pending` forever.
- **A run parked for days holds no lease**, but it is an open run in `open_runs`. A
  host that resumes every open run at start-up starts polling them all.

### Depends on

D-12. The MCP adapter also needs D-13.

### Verdict: go

Long tool calls are the one case where promise 2 tells the model "may or may not have
taken effect" about work that is fine. On a phone, killed apps make this common, not
rare. The design keeps the commit rule and adds one event. Pi Durable and MCP both
have this, so users will expect it. For robsidian, it is how an agent can wait for the
user's approval (P3-08a) across a closed app, if that row wants it.

The MCP Tasks adapter is a **no-go now**: robsidian uses no MCP, D-13 is not merged,
and Tasks is an extension that few servers support yet [6]. **Revisit when** D-13 is
merged and a user has a server that returns tasks.

## 6. A Wasm MCP client as its own crate

### Problem

The `mcp` feature (D-13) is native only, because `rig-rmcp` does not build for wasm32.
`rig-rmcp` 0.47.2 still depends on `rmcp` and `tokio` only when not on Wasm. The
fixed decisions say that a Wasm MCP client, if built, is its own crate.

### What exists

- `rmcp` 3.12.1 with `default-features = false` and the features `client` and `local`
  passes `cargo check --target wasm32-unknown-unknown` (checked for this note). It
  does not follow that it runs: it spawns its service with `tokio::task::spawn_local`
  and uses `tokio::time` and `std::time::Instant`, which need a Tokio runtime and a
  clock that a browser does not give. This was not run.
- Other Rust MCP crates build for the browser: `turbomcp-wasm` 3.7.2 says it is an MCP
  client for browsers and WASI [7], and `pmcp` 2.23.0 has a Wasm HTTP transport [8].
- In a browser, only the streamable HTTP transport can work: there is no stdio, and a
  server must allow the page's origin (CORS).

### Design sketch, if it were built

A crate `rig-durable-mcp-wasm` with a streamable HTTP client on `fetch`, which lists a
server's tools and registers each as a Rig tool with its annotations. rig-durable
records and replays the calls like any tool call, as D-13 does natively.

### Cost

One Opus high row, and a crate that must follow the MCP specification, which changes
several times a year.

### Risks

In robsidian, every MCP server a browser can reach is on the network. Note text sent to
it leaves the device. P3-08a makes that need approval each time.

### Depends on

D-13, for the recording of MCP calls and the annotation trust of section 17.

### Verdict: no-go

Robsidian has no MCP in its plan, and an MCP server in a browser is a remote service
that would receive note text. Any Wasm MCP client a user picks can already be wrapped
as a Rig tool, and rig-durable records it like any other: nothing in this crate needs
to change for it. A crate of our own would add maintenance and no capability. **Revisit
when** robsidian plans MCP tools, or `rig-rmcp` supports wasm32, in which case the
`mcp` feature simply stops being native only.

## 7. Proposed rows

For TASKS.md, under "After 0.1", once the note is reviewed. Model and effort follow
"How models and effort were chosen".

| ID | Work | Model | Effort | Fable | Needs | Done when |
|---|---|---|---|---|---|---|
| D-15 | Forking a run (later.md section 3): `DurableAgent::fork(from, turn, to)` copies the steps before turn `turn` into a new open run; `RunStarted.fork`; `LOG_FORMAT` 2 with an upcast of format 1 | Opus | xhigh | advise | D-12 | A fork before the last turn of the two-tool run gives a second answer and runs no tool again; the kill tests pass on the fork; a format 1 log still resumes |
| D-16 | Long tool calls (later.md section 5): `LongTool` with `submit` and `poll`, `ToolCallSubmitted`, resume polls a submitted call, `suspend` parks it at once, the restart count resets on it | Opus | xhigh | advise | D-12 | A long `Unsafe` call killed after its handle is committed is polled after resume and its result reaches the model; the kill tests at the new boundaries pass; no `submit` runs twice for an `Unsafe` tool |

D-15 and D-16 both change `LOG_FORMAT`. Shipped in one release, they can share format 2
(question 5).

Not proposed, with their triggers in the sections above: the Durable Object backend
(section 2), log compaction (section 4), the MCP Tasks adapter (section 5) and a Wasm
MCP client (section 6).

## 8. Sources

1. Cloudflare, "SQLite-backed Durable Object Storage":
   <https://developers.cloudflare.com/durable-objects/api/sql-storage> (synchronous
   `sql.exec`, no `BEGIN`, writes without an `await` combined atomically, output
   gates, `sync()`).
2. Cloudflare, "Durable Objects limits":
   <https://developers.cloudflare.com/durable-objects/platform/limits> (10 GB per
   object on the paid plan, 8 MB per row, 30 s of CPU per request by default, up to 5
   minutes).
3. `worker` (workers-rs) 0.9.0, read from the published crate: `src/sql.rs`
   (`SqlStorage::exec`), `src/durable.rs` (`Storage::sql`, `transaction`, `sync`).
4. Cloudflare, "Durable Objects FAQ":
   <https://developers.cloudflare.com/durable-objects/reference/faq/> (each object is
   single-threaded; an evicted object is built again; 1 GB on the free plan).
5. Pi Durable 1.7.0 README (npm `@earendil-works/pi-durable`), sections "Tools that
   park", "Compaction" and "More Conversations and Forks".
6. MCP, "Tasks" extension: <https://modelcontextprotocol.io/extensions/tasks/overview>
   (states, `tasks/get`, persisting task ids, TTL).
7. `turbomcp-wasm` 3.7.2 on crates.io: <https://lib.rs/crates/turbomcp-wasm>.
8. `pmcp` 2.23.0, Wasm HTTP transport:
   <https://docs.rs/crate/pmcp/2.9.0/source/src/shared/wasm_http.rs> (the file in an
   earlier version; the current version was checked on crates.io).
9. Versions on crates.io: `rig-core`, `rig-agent` and `rig-rmcp` 0.47.2, `rmcp`
   3.12.1, `worker` 0.9.0. `rig-rmcp`'s dependencies on `rmcp` and `tokio` are under
   `cfg(not(target_family = "wasm"))`.

## 9. Questions for the advisor

1. Is "before turn `t`" the right and only fork point? A fork inside a batch of tool
   calls would need answers for some indexes and not others, which section 3 forbids.
   Is there a use for forking after a tool call that this misses?
2. A `LongTool` bypasses Rig's handler table, so Rig layers such as an approval gate do
   not see it. Is that acceptable for a first version, or should `submit` go through
   the table with the handle passed back some other way?
3. Should `fork` allow a different model for the fork ("answer again with another
   model")? It would mean the fork's `RunStarted.model` differs from the model of its
   copied requests, which section 6 now treats as one model per run.
4. Should resume poll an `Unsafe` long call whose handle is committed? The sketch says
   yes, because polling has no side effect. Is there a case where a poll is not a pure
   read, for example an MCP server that starts work on `tasks/get`?
5. D-15 and D-16 both change `LOG_FORMAT`. Should they ship in one release with one
   format 2, which ties them together, or as formats 2 and 3?
6. The no-go triggers for compaction (a run log above 8 MB, a resume over a second
   before its first live step): are these the right thresholds, and should robsidian's
   P3-07 be asked to report them?
7. The Durable Object backend: is a no-go right, given that the API review named it as
   the reason `Storage` is open? Or is a small example crate worth it to prove the
   trait fits a third backend?
