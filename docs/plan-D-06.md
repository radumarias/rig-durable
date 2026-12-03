# D-06 plan: replay and resume

Row D-06: "Replay and resume: rebuild a run's state from its log and continue it, with
tests that kill the run at every step boundary". Done when: "A run killed at any boundary
resumes and ends with the same result as an unbroken run, except where a call to a tool
not safe to repeat was cut off, which the model is told".

This file is the plan for the advisor's review. It is folded into a "Changes made by
D-06" section of `docs/design.md` and deleted before the pull request.

## 1. Public API

On `DurableAgent<S>`, with the signatures of section 2.5:

| Item | Behaviour |
|---|---|
| `start(id, input, context)` | Empty log: a new run, as in D-05. A log whose `RunStarted` holds the same prompt and history (canonical JSON): a finished run returns its recorded outcome, an open run is resumed. Another input: `RunIdReused`. The log is read before the lease is taken, so a refusal or a finished run never raises the epoch |
| `stream(id, input, context)` | The same, streamed |
| `resume(id, context)` | Drives an open run to its end; a finished run returns its recorded outcome; no events: `NotFound` |
| `resume_stream(id, context)` | **Proposed, not in 2.5** (question 1): `resume` streamed. Without it a host that resumes from `open_runs()` after a restart has no input to pass to `stream` |
| `suspend(id)` | Stops a run this value is driving, cleanly (section 14), and returns once its future has ended. A run not driven here: `Ok(())`, nothing written |
| `abandon(id, reason)` | Appends `RunFinished { Err(Abandoned) }`, with the close of an open intent, in one transaction. `Busy` while this value drives the run; `NotFound` for no events; `Ok(())` for a finished run; `LogTooNew` leaves the log untouched. Needs no decode of Rig types, so it works on a run refused as `Incompatible` |

New `RunError` variants: `NotFound`; `Suspended` (the take was stopped by `suspend`);
`Divergence { seq, expected, found }`; `Incompatible { written_by: Versions, cause:
Box<RunError> }`; `LogTooNew { seq, format }`; `ModelChanged { recorded, current }`.
`RunIdReused` is narrowed to "another input". New `DurableOptions::suspend_grace_ms`
(default 5 000), not recorded: it is host policy.

`Progress::Replayed { through }` on a used id is the last seq loaded before the take
wrote anything; the take's own `RunResumed` then comes as `Committed`, like `RunStarted`
of a new run. A finished run streams `Replayed`, then `Done` or the error.

## 2. One take, new or resumed (R5)

`start`, `stream`, `resume` and `resume_stream` share one `drive`:

1. Enter the busy set (`Busy`). Its entry now holds the suspend signal (section 4).
2. Load the log and classify it, without the lease: empty (new run, or `NotFound` for
   `resume`), finished (return the recorded outcome; only `RunFinished` is decoded), or
   open (for `start`, the input must match: `RunStarted` is decoded after its format
   check).
3. Acquire the lease (D-05's helper, waiting out a held lease on the clock; the wait also
   ends on `suspend`). Release on every return path.
4. Reload and classify again (the log may have moved while waiting). New: D-05's
   `open_new`. Open: `resume_leased`.

`resume_leased`, following section 6's `drive_leased`, writing nothing before step 5:

1. `check_format` on every stored event: a newer format is `LogTooNew`, format 0 is
   `Decode`.
2. Decode `RunStarted` only. Bind the agent's model: unserved is `ModelUnavailable`, a
   label other than `RunStarted.model` is `ModelChanged`.
3. Send `Replayed { through }`.
4. If `suspend` was already called, return `Suspended`.
5. Append `RunResumed { owner, epoch }` from the lease's fence.
6. Count restarts in a row from the stored kinds (section 6). At `restart_limit`:
   `end_unreplayed(RestartLimit)`.
7. Decode every event into the `Log` and check the log's grammar (section 3). Build the
   machine with `AgentRun::from_spec` from the decoded `RunStarted`, run D-05's `steps`,
   then D-05's `finish`.

A `Decode` error from step 7 on, and any `Divergence`, become `Incompatible` when
`RunStarted.versions` differs from `Versions::current()` (section 13). An unreadable
`RunStarted` is reported the same way when its `versions` field alone reads back.

`end_unreplayed(failure)`, used at the restart limit and by `abandon`, closes the open
intent without decoding Rig types: a private head struct reads `turn`, `index`,
`attempt` and `name` of the last intent (unknown fields ignored), giving
`ModelCallInterrupted` or `ToolCallInterrupted { answer: Some(interrupted) }`. The
summary has no token counts and the failure no history.

## 3. Replay reuses D-05's steps

D-05's steps already read their state from the `Log` ("none means live"). D-06 fills the
`Log` from storage and adds a read cursor:

- **The cursor.** `Log` gains `next` (the first event no step has read) and
  `step_start`. On entering a step, the log skips `RunResumed` and `RunSuspended`; if it
  is exhausted the step is live. Otherwise the event at the cursor must be the step's
  first intent, else `Divergence`: `ModelCallStarted { turn, attempt: 1 }` for a model
  step; for a tool step `ToolCallStarted { turn, index, attempt: 1 }` with the call's
  name and arguments equal as canonical JSON (`to_canonical_string`). The step claims
  the following events of its own turn (and index) and the between-events, and the
  cursor moves past them. `push` keeps the cursor at the end.
- **Nothing is appended over unread events.** `Writer::commit` refuses with
  `Divergence` while an event other than `RunResumed` or `RunSuspended` is unread. This
  one check also gives "events left over after `Done` are a divergence", and refuses a
  step that would go live (or a `finish`) while the log still holds later steps.
- **R6.** `model_attempts`, `tool_attempts` and the open-intent queries scan from
  `step_start`; `request(turn)` reads a turn-to-index map; `run_started` is event 1. A
  take is linear in its log.
- **The grammar**, checked once when the log is decoded (a broken one is a `Divergence`
  at the first bad event): seqs `1..n`; `RunStarted` first and only there, no
  `RunFinished`; every intent closed by exactly one close of the same turn, index and
  attempt, with only `RunResumed` between them; attempts of a step contiguous and
  numbered from 1; attempt 1 of a model call has a request, later ones none; every model
  call names `RunStarted.model`; tool attempts repeat attempt 1's name, arguments and
  class; `ToolCallInterrupted { answer: None }` is followed at once by the next
  attempt's intent; `RunSuspended` only while no intent is open.

**Model step, replay branch** (section 6), in `next_model_action`:

| Last recorded attempt | Then |
|---|---|
| none | live attempt 1 (D-05) |
| `Answered` / `Streamed` | `apply` (D-05), nothing sent |
| `Failed` | retry or stop by the recorded `model_retry`, waiting the backoff on the clock (D-05) |
| interrupted (after `suspend`) | live attempt `n + 1` at once, attempt 1's request |
| open | `ModelCallInterrupted` and `ModelCallStarted { n + 1, request: None }` in one append, then the call |

R3: on entering a model step that has recorded events, attempt 1's
`request.chat_history`, minus the leading preamble, must equal the machine's `history`
then `prompt`, as canonical JSON, else `Divergence` at attempt 1's seq. The preamble is
present exactly when the request has `history.len() + 2` messages, and is then a
system message; any other length is a divergence. This runs before an answer is
applied and before attempt 1's request is sent again.

**Tool step, replay branch.** The split gives the open-intent table of section 7 to
D-07, but the Done-when needs it, so D-06 builds all of it (question 2):

| Last recorded attempt | Then |
|---|---|
| `Returned(r)` / `Interrupted(Some(a))` | fed back, nothing runs (D-05) |
| open, `Unsafe` | `ToolCallInterrupted { Some(interrupted) }`; the model is told |
| open, `Safe`, in the turn's catalog | `ToolCallInterrupted { None }` and `ToolCallStarted { n + 1 }` in one append, then the tool runs with the same key |
| open, `Safe`, not in the catalog | `ToolCallInterrupted { Some(unavailable) }` |

R4: `live_tool_call` and `fatal` take the attempt, and an optional close event that goes
first in the intent's append.

## 4. Suspend

The busy set becomes a map from run to an entry with a signal (`AtomicBool` and
`AtomicWaker`, so it waits without borrowing the take) and the `suspend` callers waiting
for the take to end (oneshot senders dropped when the busy guard drops). The take sees
the signal at these points, and only once its log is exhausted, so replay is never
stopped half-way:

| Where | Written | Result |
|---|---|---|
| waiting for the lease, or before `RunResumed` | nothing | `Suspended` |
| before a new intent (attempt 1 of a step, or a model attempt `n + 1`) | `RunSuspended`, after the open attempt's `ModelCallInterrupted` if there is one, in one append | `Suspended` |
| during a backoff wait | `RunSuspended` | `Suspended` |
| during a model call, unary or streamed | `ModelCallInterrupted` and `RunSuspended` in one append; provisional items are void | `Suspended` |
| during a tool call | the tool may finish within `suspend_grace_ms` on the clock; its outcome is committed and the run suspends before the next intent. Past the grace the tool is dropped and nothing is written: a crash at that point | `Suspended` |

`Stop` gains `Suspend(Option<Event>)`, which `finish` commits with `RunSuspended`. The
one pairing that section 5 does not list is `ModelCallInterrupted` with `RunSuspended`.

## 5. Kill tests (the row's check: `tests/kill.rs`)

**The world.** One `MemoryStorage`, a `TestClock`, a `Probe` counting each tool's
executions with their keys, and a deterministic model: a `Transport` that answers from
the request alone (the prompt alone: both calls; tool results present: the final text,
"I added a link ..." when `append_to_note` returned ok, "I could not confirm ..." when
it was interrupted), so a request sent again gets the same reply. It records every
request. Tools are section 8's: `search_notes` (`Safe`) and `append_to_note`
(`Unsafe`).

**A process** is a new `DurableAgent` (a new owner id) over a wrapper of the shared
storage that dies at the first injected fault it sees: every later call of that process,
`release` included, fails, so its lease stays held as after a real crash, and the next
process waits it out on the clock (section 9, step 1). The host loop: while the run has
not ended, start a process and call `resume(id)` if `open_runs()` lists it, else
`start(id, same input)`. A variant always calls `start`. A third variant uses `stream`
and `resume_stream`. At most 12 processes.

**Schedules.**

- **Faults.** Every single fault: append `k` of the unbroken run (`k = 1..=10`), each
  `AppendFault` kind. That covers K1, K2 and K3 of both model calls and both tool calls,
  before and after `RunStarted` and `RunFinished`, and between each outcome and the next
  intent (`AfterCommit` on the outcome). Every double fault: for each single fault, a
  second fault at every append `m > k` of the resumed processes, both kinds. That covers
  the resume's own appends: `RunResumed`, each close-and-next-intent pair (which must
  leave both events or neither), the `Unsafe` close, and `RunFinished` after replay.
  About 400 runs per variant.
- **Drops.** The storage wrapper and the tools also yield once (`Pending`, then wake)
  before and after each storage call and after a tool has recorded its call, so that
  dropping the run's future after `N` polls cuts at every await point: before and after
  each append, and inside a tool after its effect. Every `N` up to completion, then the
  same for a second drop of the resumed process. This is the literal kill: no error
  path, no release.
- **Restart counting.** The fault matrix is run again with `restart_limit: 2`.

**The oracle**, for every schedule:

1. The run ends with `Ok(response)`; with `restart_limit: 2` it may instead end with
   `Failed(RestartLimit)`, and does so exactly when the final log's restarts in a row,
   counted by the test's own reading of section 6, reached 2 at its last `RunResumed`.
2. If no `ToolCallInterrupted { Some }` closes `append_to_note`, the response's JSON
   equals the unbroken run's. If one does, the model's last request holds "It may or may
   not have taken effect", and the answer is "I could not confirm ...".
3. `append_to_note` ran at most once, and exactly once when it was not interrupted;
   `search_notes` ran at least once; every run of a tool had its key, `r1/1/0` or
   `r1/1/1`.
4. Every request the model received is one of the at most two distinct requests (the
   same request was sent again, unchanged).
5. The log follows the grammar of section 3 (the test's own checker), ends with
   `RunFinished`, and `open_runs()` is empty. A further `start` with the same input
   returns the same outcome without a model or tool call.
6. Streamed: each process's items start with `Replayed { through }`, `Committed` seqs
   follow on from `through` and equal the stored events, `Done` comes last.

A third scenario adds a model that fails once with a retryable error per distinct
request, so kills land around a `Failed` outcome and inside the backoff.

## 6. Other tests

- `tests/differential.rs`: for every script, the durable run is also killed before
  `RunFinished` (a `BeforeCommit` fault on the last append) and resumed, unary and
  streamed: the whole run is replayed with no new request or tool call and gives the
  same answer or failure (D-05 review point 16, live equal to replay).
- `tests/resume.rs`: `start` of a used id (same input, other input, finished);
  `resume` of an unknown id; `Divergence` for changed tool arguments, a changed name, a
  model step where a tool step is recorded, a changed history (R3), and a leftover
  step after `Done`, each writing only `RunResumed`; repeated divergent takes end with
  `RestartLimit`; `Incompatible` for the same tampering under another `rig_agent`
  version, and an untampered log of another version that resumes; `LogTooNew` and
  `ModelChanged` (an agent built with `named_model`) write nothing and do not count;
  the restart limit with an open model call and with an open `Unsafe` tool call;
  outcomes reset the count and `RunSuspended` excuses the next `RunResumed`; `suspend`
  at each row of section 4's table, with a clock whose sleeps the test releases, and an
  injected fault on suspend's own append; `abandon` (open intent, finished, too new,
  busy, `Incompatible` log); a `RunFinished` committed after the caller saw an error
  (D-05's known edge) is returned by the next `start`.
- D-05 tests that expect `RunIdReused` for the same input change to the new rule.
- Unit tests: the restart count over kinds, the grammar checker on hand-made logs (one
  per rule), the history check with and without a preamble and with a history that
  starts with a system message, and the head decode.

## 7. Left for D-07

- Lease renewal beside each step every `ttl / 3`, `LeaseLost` when a renewal finds the
  lease taken, and R7 (a backoff longer than the TTL).
- The second-worker tests: a worker cannot take a leased run while it is renewed; a
  frozen worker A, between an intent and its effect, whose run B takes over: A's tool
  runs once and A is fenced.
- Exactly-once checks beyond one process at a time: overlapping `Safe` attempts with one
  key, and a tool that deduplicates by key.

D-06 needs none of these for its check: its processes never overlap, and every kill
releases the lease or lets it expire.

## 8. Questions for the advisor

1. Add `resume_stream(id, context)`, or leave streamed resume to `stream` with the same
   input?
2. D-06 builds the whole open-intent table of section 7 (and R4), not only what the
   split gave it, because a resume that cannot close an open tool call is not a resume.
   Agreed?
3. Suspend: `ModelCallInterrupted` with `RunSuspended` in one append; the grace period
   in `DurableOptions`; `suspend` of a run not driven here is `Ok(())`; the signal is
   seen only once replay is done. Any of these wrong?
4. `abandon`: no `RunResumed`; `Busy` while driven here rather than suspending it
   first; `Ok(())` on a finished run.
5. One `Divergence` error for a broken grammar and for a replay mismatch, or a separate
   `Corrupt`?
6. Restart limit and `abandon` end the run without replay, so the summary has no token
   counts. Acceptable?
7. Is the kill matrix (single and double faults, single and double drops, a second pass
   with `restart_limit: 2`) enough, or is a deeper random schedule worth its run time?
