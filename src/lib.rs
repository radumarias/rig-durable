//! Durable, crash-and-resume runs for [Rig](https://github.com/0xPlaygrounds/rig) agents.
//!
//! `rig-durable` wraps a Rig agent so that every step of a run is appended to an event
//! log before it takes effect. After a restart the run is replayed from the log and
//! continues where it stopped, and no tool call runs twice.
//!
//! This crate is a skeleton: the API arrives in later releases.

#![forbid(unsafe_code)]

#[cfg(test)]
mod tests {
    #[test]
    fn it_builds() {}
}
