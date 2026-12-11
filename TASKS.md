# rig-durable task plan

`rig-durable` wraps a [Rig](https://github.com/0xPlaygrounds/rig) agent so that a run
survives a crash. Every step of a run is appended to an event log before it takes
effect. After a restart the run is replayed from the log and continues where it stopped,
and no tool call with side effects runs twice. The design follows Pi Durable. The crate
is built to be published on crates.io and to be useful outside the project it was
started for.

Status and discussion live in this repo's issues, one issue per row below. This file is
the specification of each row. A change to a row is made here by pull request, and the
issue's labels are updated to match.

## How to read a row

| Column | Meaning |
|---|---|
| ID | `D-05` is step 05. A letter marks a substep |
| Work | What to build or write |
| Model | The model that does the work: Sonnet, Opus or Fable |
| Effort | The effort level to set for the session: low, medium, high or xhigh |
| Fable | `advise` means Fable is the advisor for this row. `-` means it is not used |
| Needs | Rows that must be merged first. `owner:` names something only the repo owner can provide |
| Done when | A check that a person or CI can run |

## How to run a row

1. Take the row's issue. Start a session on the row's model and effort and give it the
   row, the design note and this file.
2. One row, one pull request. Rows of one step that share a model and effort may share a
   session and a pull request. The pull request quotes "Done when", shows the check
   passing and closes the issue.
3. When the row says `advise`, the session consults Fable at two points and no more:
   after the design or plan is written and before any code, and on the finished diff
   before review. Fable reads and answers. It does not write the code. The pull request
   lists Fable's points and what was done about each.
4. If a session fails the same "Done when" check twice, or finds the row is wrong, it
   stops and says so. The row is then re-run one level up: Sonnet medium, Sonnet high,
   Opus high, Opus xhigh, Opus xhigh with Fable advising. Change the row and the issue's
   labels in the same pull request.

No row is done by Fable itself in this repo. Fable advises on the design, on the wrapper
and replay code, and on the public API before the first release.

## How models and effort were chosen

| Model and effort | Use it when |
|---|---|
| Sonnet, low | The work is mechanical and holds no decisions |
| Sonnet, medium | The spec is clear, a pattern exists in the repo, and a mistake shows up at once |
| Sonnet, high | The spec is clear but there are many edge cases |
| Opus, high | The row defines an interface others build on, or works in a thinly documented stack |
| Opus, xhigh | A bug would be silent and show up late, as in replay and exactly-once code |
| Fable advises | The row fixes a design that is costly to change once others build on it |

## Fixed decisions

These came from the owner. A row that seems to need a different answer stops and asks.

- The crate wraps Rig and does not fork it. Rig types stay visible where a user needs
  them.
- It owns its event log. Storage is a trait, with SQLite backends for native targets and
  for the browser.
- It compiles for `wasm32-unknown-unknown` and runs single-threaded there.
- Licence: `MIT OR Apache-2.0`.
- MCP support is an optional, native-only feature that comes after 0.1. A Wasm MCP
  client, if it is built, is its own crate.
- Only the owner runs `cargo publish`.

## v0: the first working version (about 1 to 2 weeks)

| ID | Work | Model | Effort | Fable | Needs | Done when |
|---|---|---|---|---|---|---|
| [D-01](https://github.com/radumarias/rig-durable/issues/1) | Repo setup: crate skeleton, `Cargo.toml` metadata for crates.io, both licence files, pinned toolchain and minimum supported Rust version, CI with fmt, clippy, tests and a `wasm32-unknown-unknown` build | Sonnet | medium | - | - | CI is green on a pull request; `cargo publish --dry-run` passes |
| [D-02](https://github.com/radumarias/rig-durable/issues/2) | Design note `docs/design.md`: the event types, the rule that an event is committed before its effect happens, replay, idempotency keys for tool calls, leases so that one worker owns a run, log versioning, how Rig is wrapped without a fork, and the async model on Wasm, where nothing is `Send`. It names what is taken from Pi Durable and what differs | Opus | xhigh | advise | D-01 | Note merged, with a worked crash-and-resume example for a model call and for a tool call |
| [D-03](https://github.com/radumarias/rig-durable/issues/3) | Core types from the note: `RunId`, `Seq`, the `Event` enum with a serialisation format and version field, the `Storage` trait, and an in-memory backend | Opus | high | - | D-02 | Builds for native and wasm32; serialisation round-trip tests pass |
| [D-04](https://github.com/radumarias/rig-durable/issues/4) | Conformance test suite that any `Storage` backend must pass: append is atomic, load is ordered, a lease excludes a second owner and expires | Opus | high | - | D-03 | The suite passes on the in-memory backend and fails on a seeded broken one |
| [D-05](https://github.com/radumarias/rig-durable/issues/5) | `DurableAgent`: the wrapper around a Rig agent that records each prompt, model response and tool call as events before acting on them | Opus | xhigh | advise | D-03 | A run with two tool calls produces the event sequence the design note gives |
| [D-06](https://github.com/radumarias/rig-durable/issues/6) | Replay and resume: rebuild a run's state from its log and continue it, closing each call a crash cut off as its tool's replay class says, with tests that kill the run at every step boundary | Opus | xhigh | advise | D-05 | A run killed at any boundary resumes and ends with the same result as an unbroken run, except where a call to a tool not safe to repeat was cut off, which the model is told |
| [D-07](https://github.com/radumarias/rig-durable/issues/7) | Exactly-once across workers: the lease renewed while a run is active, and kill tests in which a second worker takes a run over, also from a worker frozen between a tool call's intent and its effect | Opus | xhigh | advise | D-06 | In the kill tests no tool not safe to repeat runs twice, and a safe one is repeated only under the same idempotency key, also when a second worker takes a run over; a second worker cannot take a run whose lease is being renewed, and takes it over only once the lease has lapsed |
| [D-08](https://github.com/radumarias/rig-durable/issues/8) | Native SQLite backend with `rusqlite`, behind a feature | Sonnet | high | - | D-04 | The conformance suite passes on it; data survives a process restart |
| [D-09](https://github.com/radumarias/rig-durable/issues/9) | Browser SQLite backend with `sqlite-wasm-rs` on OPFS, behind a feature, with a test run in a headless browser | Opus | high | - | D-04 | The conformance suite passes in the browser; data survives a reload |

The `Storage` trait started from this sketch. D-02 changed it: see section 12 of
[docs/design.md](docs/design.md). There `append` is fenced by the lease and checked
against the last sequence number, the clock is passed in, finished runs can be deleted,
and the futures are `Send` on native targets.

```rust
#[async_trait(?Send)] // single-threaded on Wasm
pub trait Storage {
    /// Appends in one transaction and returns the last sequence number.
    async fn append(&self, run: RunId, events: &[Event]) -> Result<Seq>;
    async fn load(&self, run: RunId, after: Seq) -> Result<Vec<Event>>;
    /// Returns false when another owner holds the lease.
    async fn lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<bool>;
}
```

## 0.1: the first release

| ID | Work | Model | Effort | Fable | Needs | Done when |
|---|---|---|---|---|---|---|
| [D-10](https://github.com/radumarias/rig-durable/issues/10) | Examples and docs: a README with a quick start, crate-level docs, one native and one browser example, and credit to Pi Durable | Sonnet | medium | - | D-08, D-09 | The examples run in CI; `cargo doc` has no warnings |
| [D-11](https://github.com/radumarias/rig-durable/issues/11) | API review before the first release: naming, what is public, error types, feature flags, semver hazards. Findings are fixed in the same row | Opus | high | advise | D-10 | Review file merged; every finding is fixed or accepted by the owner |
| [D-12](https://github.com/radumarias/rig-durable/issues/12) | Release 0.1.0: version, changelog, `cargo publish --dry-run`. The owner publishes | Sonnet | low | - | D-11; owner: `cargo publish` | The dry run passes and the release pull request is ready |

## After 0.1

| ID | Work | Model | Effort | Fable | Needs | Done when |
|---|---|---|---|---|---|---|
| [D-13](https://github.com/radumarias/rig-durable/issues/13) | `mcp` feature, native only: MCP tools through `rig-rmcp`, recorded and replayed like any other tool call | Opus | high | - | D-12 | A run that calls an MCP tool resumes after a kill without calling it twice |
| [D-14](https://github.com/radumarias/rig-durable/issues/14) | Design note for what comes later, each with a go or no-go: a Durable Object SQLite backend, forking a run, log compaction, submission states for long tool calls, and a Wasm MCP client as its own crate | Opus | high | advise | D-12 | Note merged; each accepted item has a row in this file |
| [D-15](https://github.com/radumarias/rig-durable/issues/29) | Forking a run ([later.md](docs/later.md) section 3): `DurableAgent::fork(from, turn, to)` copies the raw rows of the steps before turn `turn` into a new open run, found by a dry replay of the source, and returns the dropped calls; `RunStarted.fork`; the next free `LOG_FORMAT`, with an upcast; first, if not there yet, fixture logs in format 1 written by the 0.1.0 release commit `993d13c` (tag `v0.1.0` once the owner makes it) | Opus | xhigh | advise | D-12 | A fork before the last turn of the two-tool run gives a second answer and runs no tool again, and returns the dropped calls; the source's stored rows are unchanged; a fork at an open intent is refused; a new call's key and fencing token carry the fork's `start`; a fork of a fork and a retried `fork` work; the kill tests pass on the fork; the 0.1.0 fixture logs, open and finished, still resume |
| [D-16](https://github.com/radumarias/rig-durable/issues/30) | Long tool calls ([later.md](docs/later.md) section 5): a tool publishes `Submitted { handle, deadline_ms }` in its result context, dispatched through Rig's handler table; `LongPoll` registered beside it; `ToolCallSubmitted`; resume polls a submitted call; a resume with a handle open is not a restart; parking with `RunSuspended`; finish and abandon close a submitted call and then `cancel` it; the next free `LOG_FORMAT`; first, if not there yet, fixture logs in format 1 written by the 0.1.0 release commit `993d13c` (tag `v0.1.0` once the owner makes it) | Opus | xhigh | advise | D-12 | A long `Unsafe` call killed after its handle is committed is polled after resume and its result reaches the model, and its tool never runs twice; a `Safe` call killed before its handle runs again with the same key; more kills than `restart_limit` while pending do not end the run; a takeover while polling does not run the tool again; abandon and the deadline close a submitted call; a refusing layer stops the tool; a parked run resumed early parks again without running the tool; the kill tests at the new boundaries pass; the 0.1.0 fixture logs, open and finished, still resume |
| [D-17](https://github.com/radumarias/rig-durable/issues/35) | `OpfsStorage` in a directory the host names: today `OpfsStorage::open(name)` installs one OPFS VFS over the directory `rig-durable`, so only one tab per origin can run an agent, whatever vault it serves, and a host cannot keep the log beside its own data because `SqliteStorage::init` is crate-private. Add `OpfsStorage::open_in(directory, name)` (its own VFS pool per directory) and a public way to init the schema on a connection the host opened. Found by robsidian P3-07 (radumarias/robsidian#65) | Opus | high | - | D-12 | Two workers in two tabs of one origin each run an agent on their own directory at the same time and both resume after a kill; a log opened on a host connection passes the storage conformance suite; `open(name)` keeps working on existing logs |

## Who waits for this crate

Robsidian's agent loop (row P3-07 in `radumarias/robsidian`, `docs/plan/tasks-v1.md`)
starts when D-09 is merged. It does not need the 0.1 release: it can depend on the git
repo until then.

## Notes for a session

- Re-check the current version of every dependency before pinning it. Rig's minimum
  supported Rust version is high, so pin the toolchain in D-01.
- On Wasm, `rusqlite` needs `sqlite-wasm-rs` with its `wasm-bindgen` feature as a direct
  dependency, or linking fails. Its OPFS driver allows one connection.
- `rig-rmcp` does not build for wasm32. That is why `mcp` is a native-only feature.
