# What comes later

Row D-14: "Design note for what comes later, each with a go or no-go: a Durable Object
SQLite backend, forking a run, log compaction, submission states for long tool calls,
and a Wasm MCP client as its own crate". Done when: "Note merged; each accepted item has
a row in this file" (TASKS.md).

This note takes each item in turn: the problem, a design sketch, the cost, the risks,
what it depends on, and a go or no-go with reasons. Section numbers like "section 7"
refer to [design.md](design.md), and "later.md section 3" to this note. The rows for
the items that are a go, the decisions and the advisor's review are at the end.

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
| 3 | Forking a run | Go (D-15): `fork` before a turn, for "answer again" without running tools again |
| 4 | Log compaction | No-go now. Snapshots are refused; smaller requests wait for a measured need |
| 5 | Submission states for long tool calls | Go (D-16): a committed handle per long call, polled after a restart instead of "interrupted" |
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
fits without a change to the core. The trait is already shown open by three backends
(memory, native SQLite and OPFS); an example crate would add a `workerd` job to CI for
a deployment robsidian's rules forbid. **Revisit when** a user asks for it, or when the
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
Durable has forks of a conversation at an entry [5]. The tools of the copied steps are
never run again, and their results are reused.

### Design sketch

```rust
impl<S: Storage> DurableAgent<S> {
    /// Makes run `to` from `from`: its steps before turn `turn`, copied. `to` is then
    /// an open run; `resume(to)` goes on with turn `turn`'s model call. Returns the
    /// tool calls of `from` at and after `turn`, which the fork drops from its log but
    /// not from the world.
    pub async fn fork(&self, from: &RunId, turn: u32, to: RunId) -> Result<Forked, RunError>;
}
#[non_exhaustive]
pub struct Forked { pub dropped: Vec<DroppedCall> }
#[non_exhaustive]
pub struct DroppedCall { pub turn: u32, pub index: u32, pub name: String,
                         pub replay: ToolReplay, pub open: bool }
```

- **The fork point is a turn, and the only one.** "Before turn `t`" means after every
  tool call of turn `t - 1` is answered and before turn `t`'s model call. That is the
  only point where the machine waits on nothing: no tool index of a batch is half
  answered (section 3). To answer again, a host forks before the last turn. "Redo one
  tool call" or "edit its arguments" is a different feature, a person in the loop, and
  not a fork.
- **Finding the point.** The fork point is found by a dry replay of the source: the
  driver feeds the source's events to a machine, as a resume does, without writing,
  until the machine asks for `CallModel { turn: t }`. A source that diverges, or is
  `Incompatible`, is refused that way too. A source that finished with a failure can be
  forked before the failed turn, which is a retry from there.
- **What is copied.** A new `RunStarted` with the source's prompt, history, spec,
  options, model and versions, a new `start` (section 27), and a new field
  `fork: Option<ForkOrigin { run, start, turn }>` for people and tools that read logs.
  Then every `Model*` and `Tool*` event of turns below `t`, in order. These are copied
  as raw rows: `format`, `kind`, `at_ms` and `body` as stored (`NewEvent` allows it).
  They are never decoded and encoded again, which would stamp the current format on
  them and serialise Rig types again under the source's `versions`. `RunResumed` and
  `RunSuspended` are not copied, so the fork starts with no restarts. The fork is
  written in one `append`, under the fork's own new lease.
- **What is refused.** A source this build cannot read (`LogTooNew`). A turn `t` that
  the source never asked for, or whose previous turn still has an open intent (the
  source is running, or crashed there): `RunError::ForkPoint`.
- **Retried forks.** `fork` is retry-safe as `start` is: a `to` that already exists
  with the same `ForkOrigin` is `Ok`, and with another origin, or as a run that is not a
  fork, it is `RunIdReused`. A retry returns the dropped calls again, read from the
  source; if the source was deleted meanwhile, it returns `Ok` with an empty list.
- **Effects are not undone.** The turns at and after `t` are dropped from the fork's
  log, not from the world. If the source's turn 2 called `append_to_note`, finished or
  left open by a crash, and the host forks before turn 2, the model may call it again
  under the fork's new key, and the text is added twice. Nobody is told "may or may not
  have taken effect": promise 1 holds per log. So `fork` returns the dropped calls, with
  their replay class and whether they were left open, and the host can warn or refuse.
  The docs say: fork after the last effect you want kept.
- **Replay.** The fork replays with the source's own machine from the same `RunStarted`
  data, so the history check of section 6 holds by construction, and it is checked as
  in every resume. Nothing about replay changes.
- **Keys.** Copied tool calls are closed and never run again, so their keys, which now
  carry the fork's `start`, are never used. A new call in the fork has a key and a
  fencing token with the fork's `start`, and the token starts at the fork's first epoch.
- **The source is not touched.** It is only read, and may be running. It may be deleted
  later; the fork does not refer to it.
- **One model per run.** A fork keeps the source's model. "Answer again with another
  model" is not in D-15: `ModelChanged` and `set_previous_model` assume one model per
  run (section 6). A later row could replay with each call's own
  `ModelCallStarted.model` instead. **Revisit when** a host asks.
- **Log format.** The new `RunStarted` field changes `LOG_FORMAT` to the next free
  number (later.md section 7). An older `RunStarted` is read as `fork: None` (section 13's
  upcast). A build that reads only format 1 refuses a fork as `LogTooNew`, as it must.

D-15 settled two points above differently, in [design.md](design.md) section 30: the
fork ends with a new `RunSuspended`, written and not copied, so that its first resume
is not a restart (30.4); and "a turn the source never asked for" means one the machine
does not ask for when the source is replayed (30.3).

### Cost

One row, Opus xhigh: it writes a log that replay must accept, and a mistake shows only
when a fork is resumed after a crash. The kill tests gain a fork at every turn of the
two-tool run, resumed and killed at every boundary.

### Risks

- A fork copies the requests of the copied turns, so its log is as big as the source's
  prefix (later.md section 4 counts forks).
- A copied `ToolCallInterrupted { answer: Some(..) }` keeps saying "may or may not have
  taken effect" in the fork. That is still true.
- The first log format change. Section 13 promises that CI resumes logs written by the
  previous release, but `tests/` has no such fixture yet. Whichever of D-15 and D-16
  merges first commits logs in format 1, one open and one finished, written by the 0.1.0
  release commit `993d13c` (tag `v0.1.0` once the owner makes it) and not by the row's
  own code, and a test that resumes them. D-15 did (design.md section 30.7).

### Depends on

D-12. D-16 also changes the log format; neither needs the other (later.md
section 7).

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
of `n` turns is at most `n` times one window. Every fork copies its source's prefix
(later.md section 3), so the bytes a chat keeps grow with its forks too.

### Verdict: no-go now

Section 17 estimates a few megabytes for tens of turns, and a small context window caps
it further. `delete` already removes finished runs. No host has shown a log or a replay
that is too slow. **Revisit when** a host measures either of these:

- a resume that takes more than a second before its first live step, measured on
  wasm32 with OPFS, which is the real threshold;
- the log of one run, forks counted, above a few megabytes, or growing faster than
  linearly in its turns.

Design 2 is then the way, and the measurement belongs in its row. **Request to
robsidian:** P3-07's report gives these two numbers for its longest scripted run. That
is a change to robsidian's plan, made there by the owner, not by this row.

## 5. Submission states for long tool calls

Done in row D-16; design.md section 31 is what was built, and where it differs from
this section, it wins.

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

- **Submit is the ordinary Rig tool.** It is dispatched through the handler table, as
  every tool call is now (section 2.2), so Rig layers see it and a layer's refusal
  (`Denied`) is honoured. An approval gate such as robsidian's P3-08a then stops it
  like any other call. The tool reports that it submitted by publishing a value in its
  result context with rig-core's `ToolContext::insert_result`:

  ```rust
  #[non_exhaustive]
  pub struct Submitted {
      pub handle: serde_json::Value,
      /// When the work is given up, on the clock. From the tool, or an MCP task's TTL.
      pub deadline_ms: u64,
  }
  impl rig_core::tool::ContextValue for Submitted { const KEY: &'static str = "rig_durable.submitted"; }
  ```

  Today the driver drops `ToolAnswer::context` (section 7). D-16 reads this one key
  from it. A tool that does not publish `Submitted` returned its result, which is used
  as now. When it does, the result it returned is ignored. A tool that publishes
  `Submitted` with no `LongPoll` registered for its name gets a failed result at once,
  recorded as `ToolCallFinished`: nothing could ever read its work.
- **Poll is registered beside it.** `DurableAgent::with_long_poll(name, poller)` for a
  tool of that name:

  ```rust
  pub trait LongPoll: WasmCompatSend + WasmCompatSync {
      /// Reads the state of submitted work. Must have no side effect.
      fn poll<'a>(&'a self, handle: &'a serde_json::Value, context: &'a ToolContext)
          -> WasmBoxedFuture<'a, Polled>;
      /// Best effort: stop the work when the run gives it up. Default: nothing.
      fn cancel<'a>(&'a self, handle: &'a serde_json::Value, context: &'a ToolContext)
          -> WasmBoxedFuture<'a, ()> { Box::pin(async {}) }
  }
  pub enum Polled { Pending { retry_after_ms: u64, status: Option<String> }, Done(ToolResult) }
  ```

  The contract, in its docs: `poll` has no side effect, which is the tool's promise as
  `idempotent_hint` is. For MCP, `tasks/get` is a status read; `tasks/update` and
  `tasks/cancel` are not and must never be sent from `poll`. `Done` must be repeatable
  until it is committed: a kill between `Done` and `ToolCallFinished` polls again. And
  a frozen worker and its successor may poll the same handle at the same time; the
  late one is fenced at its commit.
- **A new event.** `ToolCallSubmitted { turn, index, attempt, handle, deadline_ms }`,
  between `ToolCallStarted` and `ToolCallFinished`. Its order follows the commit rule:
  the intent is committed, the tool runs, the handle is committed, then the driver
  polls, waiting `retry_after_ms` on the clock between polls. A poll's answer is not an
  event; only `Done` is, as `ToolCallFinished`.
- **Resume.** An open call with a handle is polled again. This holds for `Unsafe`
  calls too: polling has no side effect, and the work was submitted once. An open call
  with no handle is closed as today (section 7): `Unsafe` is "interrupted", `Safe` runs
  the tool again with the same key, which finds the work again. If no `LongPoll` is
  registered for the call's name at resume, the call is answered with the
  "unavailable" result of section 7, as for a removed tool.
- **The deadline.** Once the clock passes `deadline_ms`, the driver stops polling, in a
  live poll loop as on resume. It closes the call with a failed result ("gave up
  waiting") and then calls `cancel`.
- **`cancel` comes after the commit.** On every path that gives up a submitted call
  (the deadline, `abandon`, the restart limit), the closing events, with `RunFinished`
  where it applies, are committed first, and `cancel` runs only once that append has
  returned `Ok`. A stale worker that reaches the deadline and is `Fenced` at its commit
  never cancels work that the new owner still waits for.
- **The restart count.** A `RunResumed` whose open call has a committed handle is not
  counted, as one after `RunSuspended` is not (section 6). Without this, an approval
  that waits through five kills of the app would end the run at the default
  `restart_limit`. The bound on a poll that kills the app every time is then the
  recorded deadline, not the count.
- **Parking.** A run that polls for hours would hold and renew its lease and never
  return. So a `Pending` with `retry_after_ms` above `DurableOptions::park_after_ms`
  parks the run: the driver appends `RunSuspended`, releases the lease and returns
  `RunError::Parked { retry_after_ms }`. That differs from `RunError::Suspended`, the
  answer to a host's `suspend`, so a host that resumes "until done" knows when to come
  back. A parked run resumed early polls once, and parks again without running the
  tool. `suspend` also parks a call with a committed handle at once,
  without the grace of section 14: nothing is lost by stopping a poll. The host resumes
  a parked run at start-up or when it learns that the work is done.
- **The log grammar changes.** Today `RunSuspended` is allowed only while no call is
  open (the invariants of section 4). D-16 allows it while the open call has a
  committed handle. Closing an open call, in `finish` and in `abandon`, looks back past
  `ToolCallSubmitted`, `RunResumed` and `RunSuspended` to the intent, where today it
  sees an intent only as the last event before the `RunResumed` events. Without this,
  `RunFinished` would be written over an open call. Ending a run with a handle open,
  by `abandon`, a deadline or the restart limit, calls `cancel`, best effort and after
  the commit, since the work would be orphaned otherwise.
- **Progress.** `Progress::Submitted` and `Progress::Polled { status }` on the streams,
  not recorded, so a UI can show "waiting for approval".
- **MCP Tasks.** A later adapter, native only, makes an MCP tool a long tool: the tool
  sends `tools/call` with the Tasks capability, and the server's answer is either a
  result or a task id, published as `Submitted` with the task's TTL as the deadline;
  `poll` is `tasks/get`. `input_required` needs an answer from the host and is out of
  scope for the first version: it is returned to the model as a failed result.

### Cost

One row, Opus xhigh, with the advisor: a new event, a changed grammar and restart
count, changes to resume, suspend, finish and abandon, and kill tests at the new
boundaries (after the tool returned and before the handle is committed, after the
handle, during a poll, between `Done` and its commit, during a suspend while parked).
It is the larger of the two rows. Its plan, the advisor's first consult, must give the
grammar and the count rule above.

### Risks

- **The window between the tool's return and its handle's commit** is the K3 window of
  section 15. It stays as today: an `Unsafe` long tool that is killed there is
  "interrupted". A long tool that finds its work by key avoids it, and should declare
  itself `Safe`.
- **Handles expire.** An MCP task has a TTL [6]. The deadline is recorded, so resume
  stops polling after it, and a poll of an expired handle must come back `Done` with a
  failed result, not `Pending` forever.
- **A parked run holds no lease**, but it is an open run in `open_runs`. A host that
  resumes every open run at start-up starts polling them all, and parks the slow ones
  again.
- **`cancel` is best effort.** Work whose run was abandoned while the device was
  offline is not stopped.

### Depends on

D-12. The MCP adapter also needs D-13. D-15 also changes the log format; neither needs
the other (later.md section 7).

### Verdict: go

Long tool calls are the one case where promise 2 tells the model "may or may not have
taken effect" about work that is fine. On a phone, killed apps make this common, not
rare. The design keeps the commit rule and adds one event. Pi Durable and MCP both
have this, so users will expect it. For robsidian, it is how an agent can wait for the
user's approval (P3-08a) across a closed app, if that row wants it, with the approval
layer still in front of every submit.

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

## 7. Rows

The rows for the items that are a go, D-15 (forking, later.md section 3) and D-16
(long tool calls, later.md section 5), are in [TASKS.md](../TASKS.md) under "After
0.1", with their work, model, effort and "Done when". They are kept there only, so
that a change to a row is made in one place.

**Log format numbers.** D-15 and D-16 do not depend on each other, and either may merge
first. Each takes the next free `LOG_FORMAT` when it merges: 2 for the first, 3 for the
second. 0.1.0 is published and robsidian follows the git repo, so a format never
changes in place once merged, and one release does not tie the two rows together. A
format whose only change is a new event kind has an upcast that changes nothing. The
row merged first adds the fixture logs, written by the 0.1.0 release commit `993d13c`
(later.md section 3, "Risks"); both rows' "Done when" requires that they still resume.

**The 0.1.0 tag.** The fixture logs were written by the 0.1.0 release commit `993d13c`,
since no `v0.1.0` tag existed (design.md section 30.7). When the owner makes the tag,
check that `git diff v0.1.0 993d13c -- src` is empty; if it is not, write the fixtures
again from the tag.

Not proposed, with their triggers in later.md: the Durable Object backend (section 2),
log compaction (section 4), the MCP Tasks adapter (section 5), a Wasm MCP client
(section 6), and a fork with another model (section 3).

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

## 9. Decisions

The questions put to the advisor, and its answers, taken as the decisions:

1. **The fork point.** Before a turn is the right and only point. Redoing one tool
   call or editing its arguments is a different feature. A source that finished with a
   failure may be forked before the failed turn (later.md section 3).
2. **Layers and long calls.** Bypassing the handler table is not acceptable: it would
   skip an approval gate. The tool runs through the table, reports its handle in its
   result context, and only `poll` is registered beside it (later.md section 5).
3. **A fork with another model.** Not in D-15. Revisit when a host asks (later.md section 3).
4. **Polling an `Unsafe` call with a committed handle.** Yes. A pure `poll` is the
   tool's promise, as `idempotent_hint` is. For MCP, only `tasks/get` may be sent from
   `poll` (later.md section 5).
5. **Log format numbers.** Separate numbers; the row merged second takes the next free
   one (later.md section 7).
6. **The compaction trigger.** A resume over one second to its first live step on
   wasm32 with OPFS, or a run's log above a few megabytes or growing faster than
   linearly. Robsidian's P3-07 is asked to report both (later.md section 4).
7. **The Durable Object backend.** No-go is right. The trait is already shown open by
   three backends and a public conformance suite (later.md section 2).

## 10. Advisor review

The advisor reviewed the note once before the rows were added. It found the five
verdicts right and the cited facts current, and three points in the two "go" sketches
that did not hold against the code.

| # | Point | Done |
|---|---|---|
| 1 | Blocking. A parked long call is ended by the restart limit: `ToolCallSubmitted` resets the count once and nothing is committed while polling. Closing an open call sees only an intent as the last event, so `RunFinished` would be written over a submitted call, in `finish` and in `abandon`. `RunSuspended` is allowed only while no call is open | A resume with a handle open is not counted; the bound is a recorded `deadline_ms`; closing looks back past `ToolCallSubmitted` to the intent; the grammar change is stated (later.md section 5) |
| 2 | Blocking. A `LongTool` outside the handler table skips Rig's layers, so an approval gate would not stop its submit: a hole in robsidian's privacy rule | Submit is the ordinary Rig tool through the table, reporting `Submitted` with `insert_result`; only `LongPoll` is registered beside it; a refusing layer is in D-16's "Done when" (later.md sections 5, 7) |
| 3 | Blocking. A fork can repeat an effect the source made at or after the fork point, and nobody is told | Stated; `fork` returns `Forked { dropped }`; the docs say to fork after the last effect to keep; in D-15's "Done when" (later.md sections 3, 7) |
| 4 | Copy raw rows, never decode and encode; find the fork point by a dry replay | Done (later.md section 3) |
| 5 | `fork` retry-safe like `start` | Same `ForkOrigin` is `Ok`, else `RunIdReused` (later.md section 3) |
| 6 | `poll` contract: `Done` repeatable until committed; concurrent polls by a frozen worker and its successor | Stated (later.md section 5) |
| 7 | A run polling for hours holds its lease; ending a run with a handle open orphans the work | `park_after_ms` parks with `RunSuspended` and a distinct error (`RunError::Parked`, second review point 5); optional `cancel` on abandon, deadline and restart limit (later.md section 5) |
| 8 | No fixture logs of the previous release exist, though section 13 promises them | The row merged first commits 0.1.0 logs, open and finished, and a test that resumes them (later.md sections 3, 7) |
| 9 | "Done when" additions for D-15 and D-16 | All added (the rows in TASKS.md) |
| 10 | D-16 is the larger row; its plan must give the grammar and the count rule | Kept as one row; stated in its cost (later.md section 5) |
| 11 | 8 MB is the Durable Object row limit, an odd anchor for a log; forks copy logs | Trigger reworded; forks counted (later.md section 4) |
| Q1-Q7 | Answers | Taken as decisions (later.md section 9) |

**Second review.** The advisor approved the revised note, with two fixes before merge.

| # | Point | Done |
|---|---|---|
| 1 | Blocking. D-16 may merge first, and only D-15 named the fixture logs | Both rows add the fixtures if they are not there yet and require that they resume; the fixtures are written by a build of the 0.1.0 tag (later.md sections 3, 7; TASKS.md) |
| 2 | Blocking. D-15 and D-16 have no issues | The owner opens them and links them in TASKS.md |
| 3 | `cancel` only after the closing commit succeeded | Stated (later.md section 5) |
| 4 | The deadline also ends a live poll loop | Stated (later.md section 5) |
| 5 | A self-parked run looks like a host `suspend` | `RunError::Parked { retry_after_ms }`; "a parked run resumed early parks again" in D-16's "Done when" (later.md section 5) |
| 6 | A tool that publishes `Submitted` with no poller; a poller gone at resume | A failed result at once; the "unavailable" answer (later.md section 5) |
| 7 | A retried `fork` whose source was deleted | `Ok` with an empty list (later.md section 3) |
| 8 | The rows were written twice | Kept in TASKS.md only; later.md section 7 points there |
| 9 | "Every fork (section 3)" names design.md's section 3 | Fixed (later.md section 4) |
