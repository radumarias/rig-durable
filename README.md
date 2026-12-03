# rig-durable

Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents,
in the style of Pi Durable. Every step of a run is appended to an event log before it
takes effect; after a restart the run is replayed and continues where it stopped.

Status: pre-release. `DurableAgent` records and drives runs, and resumes a run that a
crash or a `suspend` stopped. Leases are not renewed yet while a run is driven, so a
step that outlasts the lease lets a second worker take the run over. See
[TASKS.md](TASKS.md) for the plan.

## Where the log is kept

- `sqlite` feature, native targets: a SQLite file in WAL mode with `synchronous = FULL`.
  A commit that returned is on disk, also across a power cut.
- `browser` feature, `wasm32` in a dedicated Web Worker: a SQLite file in the browser's
  Origin Private File System, with a rollback journal and `synchronous = FULL` (OPFS
  offers no WAL). In Chromium the log survives a reload, a browser restart and the
  browser being killed while it writes, with no acknowledged write lost. A power cut
  was not tested and is not promised. Firefox and Safari have not been tested yet.
  Call `navigator.storage.persist()` so that the browser does not evict the data.

## Licence

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT licence ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in the work by you, as defined in the Apache-2.0 licence, shall be dual
licensed as above, without any additional terms or conditions.
