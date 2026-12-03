//! The [`Clock`] the driver reads the time from and waits on (design note, sections 2.5
//! and 14).

use std::time::Duration;

use rig_core::wasm_compat::{WasmBoxedFuture, WasmCompatSend, WasmCompatSync};

/// Wall-clock time and timers for the driver.
///
/// The clock decides only when a waiting worker may take a run over, how long a failed
/// model call waits before it is tried again, and the `at_ms` stamp of each event. No
/// decision about what a run does reads it. Tests pass their own clock to drive lease
/// expiry and backoff.
pub trait Clock: WasmCompatSend + WasmCompatSync {
    /// Milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;

    /// A future that completes after `ms` milliseconds.
    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()>;
}

/// The default [`Clock`]: [`rig_core::now_ms`] and [`rig_core::wasm_compat::sleep`], which
/// work natively and in a browser (`std::time::SystemTime::now()` panics on
/// `wasm32-unknown-unknown`).
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        rig_core::now_ms()
    }

    fn sleep(&self, ms: u64) -> WasmBoxedFuture<'static, ()> {
        Box::pin(rig_core::wasm_compat::sleep(Duration::from_millis(ms)))
    }
}
