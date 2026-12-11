# rig-durable

Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents,
in the style of Pi Durable. Every step of a run is appended to an event log before it
takes effect; after a restart the run is replayed and continues where it stopped.

## Quick start

```toml
[dependencies]
rig-durable = { version = "0.1.0", features = ["sqlite"] }
```

Build a Rig agent as usual, wrap it in a `DurableAgent` over a `Storage`, and give each run
an id of your choice. The Rig crates this build pins are re-exported as
`rig_durable::rig_core` and `rig_durable::rig_agent`.

```rust
let durable = DurableAgent::new(agent, SqliteStorage::open("runs.db")?, DurableOptions::default())?;
let run = RunId::new("chat-1")?;

// Starts the run, or finds it if this id was started with the same input before.
let response = durable.start(run, RunInput::new("Say hello"), ToolContext::new()).await?;
println!("{}", response.output());
```

After a crash, start the process again over the same file and continue what was cut off:

```rust
for run in durable.open_runs().await? {
    durable.resume(run, ToolContext::new()).await?;
}
```

The steps in the log are replayed without being run again. A model call that was cut off
is sent again. A tool call that was cut off is not run again, unless the tool is annotated
read-only or idempotent: the model is told that it was interrupted and may or may not have
taken effect. A tool finds the call's `IdempotencyKey` in its `ToolContext`, the same on
every attempt, to pass to a service that deduplicates, and a `FencingToken`, higher in
each later take of the run, to pass to a service that refuses a late effect of an older
take.

## Features

No feature is on by default.

| Feature | Targets | Gives |
|---|---|---|
| (none) | all | `MemoryStorage`: the log in memory |
| `sqlite` | native only | `SqliteStorage`: a SQLite file, with a bundled SQLite |
| `opfs` | `wasm32-unknown-unknown` only | `OpfsStorage`: a SQLite file in the browser's Origin Private File System |
| `conformance` | all | `rig_durable::conformance`: the suite every `Storage` backend must pass |
| `mcp` | native only | `rig_durable::mcp`: MCP tools through `rig-rmcp` 0.47.2, recorded and replayed like any other tool |

`sqlite` and `mcp` are a compile error on `wasm32`, and `opfs` on other targets, so list
the features instead of using `--all-features`.

With `mcp`, register an MCP server's tools through `rig_durable::mcp`: `mcp::tool` for
one tool, or `mcp::ToolSink` around the agent's `ToolServerHandle` for `rig-rmcp`'s
`McpClientHandler`. A server's `readOnlyHint` and `idempotentHint` are not trusted by
default, so a call to an MCP tool that a crash cut off is never sent again; pass
`Hints::Trusted` for a server you vouch for, or set one tool's class with
`RunOptions::with_tool_replay`. Every MCP request carries the call's idempotency key and
fencing token in its `_meta`, under `rig-durable/idempotency-key` and
`rig-durable/fencing-token`. `rig-rmcp` needs a Tokio runtime.

`DurableAgent::fork(from, turn, to)` makes a new run from the steps of another before a
turn, for "answer again": the fork goes on from there without running the tools of the
earlier turns again. Effects of the dropped turns are not undone; `fork` returns their
tool calls, so fork after the last effect you want kept.

A tool whose work outlives the call (a CI job, a long conversion, a person's approval)
publishes `Submitted { handle, deadline_ms }` in its result context; register a
`LongPoll` for it with `DurableAgent::with_long_poll`. The handle is recorded, so a
resume polls the same work and never runs the tool again. A long wait parks the run
(`RunError::Parked`): resume it later, or when you learn the work is done. `poll` must
only read; `cancel` is called, best effort, when the run gives the work up.

A `RunError` keeps the cause of a storage failure as its `source()`, not in its message:
print the chain, with `anyhow`'s `{:#}` or by walking `source()`.

## Examples

Both use a scripted model, so they run offline and need no key.

- [`examples/resume.rs`](examples/resume.rs), native, `SqliteStorage`: a run is started,
  the process "crashes" right after a tool with a side effect has run and before its
  result is logged, and a second process resumes the run. The tool runs once.

  ```sh
  cargo run --example resume --features sqlite
  ```

- [`examples/browser`](examples/browser), `wasm32`, `OpfsStorage` (`opfs` feature): the
  same run in a dedicated Web Worker, with the log in the browser's Origin Private File
  System. `run.mjs` builds it and runs it in headless Chromium; it needs the
  `wasm32-unknown-unknown` target, `wasm-bindgen-cli` 0.2.130 and Playwright (installed in
  `tests/browser`):

  ```sh
  node examples/browser/run.mjs
  ```

The API is documented in the crate docs (`cargo doc --open --features conformance,sqlite`),
and the design in [docs/design.md](docs/design.md).

## Status

Version 0.1.0, the first release; see [CHANGELOG.md](CHANGELOG.md). `DurableAgent` records and drives runs, and resumes a run that a crash or a
`suspend` stopped. A worker renews its run's lease while it drives the run, and a second
worker takes the run over only once the lease has lapsed. See [TASKS.md](TASKS.md) for
the plan.

## Versions and stability

- Each release pins one exact Rig version (`rig-core` and `rig-agent` `=0.47.2`), whose
  types are in this crate's API and in its log. A project that needs another Rig version
  fails to resolve. Upgrading Rig is a new minor release, and its changelog says whether
  unfinished runs carry over.
- A build reads the logs of older builds. An older build refuses a newer log and leaves
  it untouched.
- The form of an `IdempotencyKey`, the context keys tools read and the MCP `_meta` keys
  are stable.
- A conformance case is added or tightened only in a minor release.
- The minimum supported Rust version, 1.97.1, is raised only in a minor release.
- With `sqlite` or `opfs`, `rusqlite` 0.43 is in the API, through `from_connection`, and
  is re-exported as `rig_durable::rusqlite`. Upgrading it is a new minor release.

## Where the log is kept

- `sqlite` feature, native targets: a SQLite file in WAL mode with `synchronous = FULL`.
  A commit that returned is on disk, also across a power cut.
- `opfs` feature, `wasm32-unknown-unknown` in a dedicated Web Worker: a SQLite file in the browser's
  Origin Private File System, with a rollback journal and `synchronous = FULL` (OPFS
  offers no WAL). In Chromium the log survives a reload, a browser restart and the
  browser being killed while it writes, with no acknowledged write lost. A power cut
  was not tested and is not promised. Firefox and Safari have not been tested yet.
  Call `navigator.storage.persist()` so that the browser does not evict the data.
  `OpfsStorage::open(name)` keeps the file in the OPFS directory `rig-durable`, which
  one worker of the origin can hold at a time. `OpfsStorage::open_in(directory, name)`
  keeps it in a directory you name, such as one per vault or account, so that workers
  on different directories, in different tabs, run side by side.
- On a connection you opened: `SqliteStorage::from_connection` and
  `OpfsStorage::from_connection` keep the log on it, for example in a file beside your
  own data or on your own OPFS pool. The database must hold only the log; your journal
  mode is kept, except `OFF` and `MEMORY`, which are refused.

## Credits

The design follows [Pi Durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
(`@earendil-works/pi-durable`, MIT), a durable agent harness for the Pi coding agent:
commit the intent, perform the effect, commit the outcome. Thanks to its authors.
[docs/design.md](docs/design.md), section 16, says what is taken from it and what differs.

## Licence

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT licence ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in the work by you, as defined in the Apache-2.0 licence, shall be dual
licensed as above, without any additional terms or conditions.
