# rig-durable

Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents,
in the style of Pi Durable. Every step of a run is appended to an event log before it
takes effect; after a restart the run is replayed and continues where it stopped.

Status: skeleton. See [TASKS.md](TASKS.md) for the plan.

## Licence

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT licence ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in the work by you, as defined in the Apache-2.0 licence, shall be dual
licensed as above, without any additional terms or conditions.
