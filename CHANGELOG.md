# Changelog

All notable changes to this crate are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate follows
[Semantic Versioning](https://semver.org/) with the 0.x rule that a minor release may
break. See "Versions and stability" in the README for what is promised across versions.

## [Unreleased]

### Added

- The `mcp` feature, native targets only: MCP tools through `rig-rmcp` (pinned
  `=0.47.2`, re-exported as `rig_durable::mcp::rig_rmcp`), recorded and replayed like any
  other tool call. `mcp::tool` registers one MCP tool and `mcp::ToolSink` wraps the
  agent's `ToolServerHandle` for `rig-rmcp`'s `McpClientHandler`. An MCP server's
  `readOnlyHint` and `idempotentHint` are not trusted by default (`Hints::Untrusted`), so
  a cut-off MCP call is answered "interrupted" and never sent again; `Hints::Trusted` or
  `RunOptions::with_tool_replay` opt in. Every MCP request carries the call's
  idempotency key and fencing token in `_meta`, under `mcp::IDEMPOTENCY_KEY_META`
  (`rig-durable/idempotency-key`) and `mcp::FENCING_TOKEN_META`
  (`rig-durable/fencing-token`). Enabling `mcp` on `wasm32` is a compile error. Design
  note, section 29.
- `DurableAgent::fork(from, turn, to)`: makes run `to` from the steps of run `from`
  before turn `turn`, copied as stored, for "answer again" without running the tools of
  the earlier turns again. `resume(to)` goes on with turn `turn`'s model call, and new
  tool calls get keys and fencing tokens with the fork's own start id. It returns the
  tool calls it dropped (`Forked`, `DroppedCall`), whose effects are not undone. It is
  retry-safe, refuses a fork point the source's replay does not reach
  (`RunError::ForkPoint`), and never writes to `from`. Design note, section 30.
- `RunStarted::fork: Option<ForkOrigin>`: where a forked run came from.
- Long tool calls. A tool that starts work which outlives the call publishes
  `Submitted { handle, deadline_ms }` in its result context, and a `LongPoll`
  registered for its name with `DurableAgent::with_long_poll` reads the work's state
  (`Polled::Pending` or `Polled::Done`) until it is done. The handle is recorded in a
  new event, `ToolCallSubmitted`, so a resume polls the same work and never runs the
  tool again. The tool is still dispatched through the handler table, so a layer that
  refuses it stops it before anything is submitted. A resume while the work is pending
  is not a restart; `DurableOptions::pending_restart_limit` (default 100) ends a run
  whose poll keeps crashing the app. A wait longer than `DurableOptions::park_after_ms`
  (default 60 s) parks the run: `RunSuspended` is committed and the take returns
  `RunError::Parked { retry_after_ms }`. The deadline, `abandon` and the restart limits
  close a submitted call, then call `LongPoll::cancel`, best effort. `Progress::Polled`
  shows each pending poll on the stream. Design note, section 31.
- `DecodeError::NotInFormat`: a row of a kind its log format does not have.
- `OpfsStorage::open_in(directory, name)`: the log in a pool over an OPFS directory the
  host names, one pool per directory, so that workers serving different directories (in
  different tabs of one origin) run agents side by side. `OpfsStorage::open(name)` is
  `open_in("rig-durable", name)` and opens the logs it wrote before. A directory that a
  pool of the host's already holds in the worker is refused with a message that points
  to `from_connection`. Design note, section 32.
- `OpfsStorage::from_connection(conn)` and `SqliteStorage::from_connection(conn)`: the
  log on a `rusqlite` connection the host opened, for example on the host's own OPFS
  pool, with the tables created or migrated. The host's journal mode is kept, and `OFF`
  and `MEMORY` are refused; a database with tables of its own and no schema version of
  this crate is refused and left as it is.
- `rusqlite` (0.43) is re-exported as `rig_durable::rusqlite` with `sqlite` or `opfs`,
  since its `Connection` is now in the API.

### Changed

- The log format is 3 (`LOG_FORMAT`). Format 2 added `RunStarted::fork`, and a format
  1 `RunStarted` is read with `fork: None`. Format 3 adds `tool_call_submitted`; every
  other event is the same in all three. Logs written by 0.1.0, and by builds of format
  2, open or finished, still resume, and CI resumes fixture logs written by both. 0.1.0
  and builds of format 2 refuse every run this version writes, as `LogTooNew`, and
  leave it untouched.

## [0.1.0] - 2026-12-03

The first release.

### Added

- `DurableAgent`, which wraps a Rig agent and drives its runs through Rig's `AgentRun`
  state machine. Every prompt, model call and tool call is appended to the run's event
  log before it takes effect, and each outcome before it is used. `start`, `stream`,
  `resume`, `resume_stream`, `suspend`, `abandon`, `delete` and `open_runs`. Starting a
  run with an id and input that were started before finds the run instead of starting
  another.
- Replay of a run from its log after a crash: recorded steps are not run again, a model
  call that was cut off is sent again with its recorded request, and a tool call that was
  cut off is not run again unless the tool is annotated read-only or idempotent; the model
  is told that it was interrupted. `RunOptions` holds the retry policy, the restart limit
  and the replay class of each tool.
- Leases with fencing, so that two workers do not drive one run. A worker renews its
  run's lease while it drives the run; a second worker takes the run over only once the
  lease has lapsed, and a worker that lost its lease stops with `RunError::LeaseLost`.
  Each take of a run has a higher epoch.
- `IdempotencyKey`, `{run}/{start}/{turn}/{index}`, and `FencingToken`
  (`{run, start, epoch}`) in every tool call's `ToolContext`. The key is the same on every
  attempt, to pass to a service that deduplicates; the token is higher in each later take
  of the run, to pass to a service that refuses a late effect of an older take.
- The `Storage` trait for the log, with `MemoryStorage` (always available), `SqliteStorage`
  (feature `sqlite`, native targets, bundled SQLite, WAL with `synchronous = FULL`) and
  `OpfsStorage` (feature `opfs`, `wasm32-unknown-unknown`, in a dedicated Web Worker, on
  the browser's Origin Private File System with a rollback journal).
- The `conformance` feature: the suite that every `Storage` backend must pass, in
  `rig_durable::conformance`, with fault injection through `AppendFaults`.
- The events of the log (`Event` and its structs), log format 1 (`LOG_FORMAT`), and a
  check that an older build refuses, untouched, a log written by a newer one
  (`RunError::LogTooNew`).
- `Clock` and `SystemClock`; `RunId`, `Seq` and `RunIdError`; `RunError`, `BuildError`,
  `StorageError` and `DecodeError`.
- `rig_core` and `rig_agent` are re-exported, as the Rig crates this build pins.
- Two examples that run offline on a scripted model: `resume` (native, SQLite) and
  `examples/browser` (`OpfsStorage` in headless Chromium).
- The design note in `docs/design.md` and the API review in `docs/api-review-0.1.md`.

### Notes

- Rig is pinned exactly: `rig-core` and `rig-agent` `=0.47.2`. A project that needs
  another Rig version fails to resolve. Upgrading Rig is a new minor release of this crate,
  and its changelog will say whether unfinished runs carry over.
- The minimum supported Rust version is 1.97.1. It is raised only in a minor release.
- `sqlite` and `opfs` are a compile error on the other target, so list features instead of
  using `--all-features`.
- Agents with hooks or dynamic context are refused, and conversation memory is ignored.
  Parallel tool calls, log compaction and MCP tools are not in this release.

[Unreleased]: https://github.com/radumarias/rig-durable/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/radumarias/rig-durable/releases/tag/v0.1.0
