//! Injected clock. All timing in the engine flows through this trait so tests
//! run on a manually advanced logical timeline and are fully deterministic.
//!
//! This trait is also the bridge between the deterministic core and the real
//! TCP proxy in [`serve`]. The core only ever reads the time through `Clock`,
//! so the same engine code runs on a `ManualClock` that tests drive by hand,
//! or on a `SystemClock` that reads the wall clock in serve mode. The bridge is
//! documented in DESIGN.md and in `serve`.

use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// A source of the current time in milliseconds.
pub trait Clock {
    fn now_millis(&self) -> u64;
}

impl<C: Clock + ?Sized> Clock for Rc<C> {
    fn now_millis(&self) -> u64 {
        (**self).now_millis()
    }
}

impl<C: Clock + ?Sized> Clock for Arc<C> {
    fn now_millis(&self) -> u64 {
        (**self).now_millis()
    }
}

impl<C: Clock + ?Sized> Clock for &C {
    fn now_millis(&self) -> u64 {
        (**self).now_millis()
    }
}

/// A clock the test (or CLI scenario) drives by hand. Backed by an atomic so a
/// single shared instance can be advanced from the test while the threaded
/// proxy reads it, keeping the deterministic timeline when sockets are real.
pub struct ManualClock {
    now: AtomicU64,
}

impl ManualClock {
    pub fn new(start_millis: u64) -> Self {
        Self {
            now: AtomicU64::new(start_millis),
        }
    }

    /// Move the timeline forward by `delta` milliseconds.
    pub fn advance(&self, delta: u64) {
        self.now.fetch_add(delta, Ordering::Relaxed);
    }

    /// Jump the timeline to an absolute millisecond value.
    pub fn set(&self, millis: u64) {
        self.now.store(millis, Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn now_millis(&self) -> u64 {
        self.now.load(Ordering::Relaxed)
    }
}

impl Default for ManualClock {
    fn default() -> Self {
        Self::new(0)
    }
}

/// A clock backed by the real wall clock, for a production style run.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_millis(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_advances_and_sets() {
        let c = ManualClock::new(1000);
        assert_eq!(c.now_millis(), 1000);
        c.advance(500);
        assert_eq!(c.now_millis(), 1500);
        c.set(42);
        assert_eq!(c.now_millis(), 42);
    }

    #[test]
    fn rc_clock_delegates() {
        let c: Rc<dyn Clock> = Rc::new(ManualClock::new(7));
        assert_eq!(c.now_millis(), 7);
    }
}
