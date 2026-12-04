//! Injected clocks.
//!
//! Protocol time is always read through [`Clock`]. The production implementation
//! ([`OsClock`], feature `os-clock`) reads `CLOCK_MONOTONIC_RAW` through `rustix`, because
//! `CLOCK_MONOTONIC` may be slewed by chrony by up to 83,333 ppm. The model and the
//! simulation inject their own clocks. `std::time::Instant` is banned by `clippy.toml`.

use crate::types::Nanos;

/// One reading of a local clock.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct ClockReading {
    /// The protocol clock (`CLOCK_MONOTONIC_RAW` in production).
    pub raw: Nanos,
    /// A clock that keeps counting while the machine is suspended (`CLOCK_BOOTTIME` on Linux).
    /// Used only to detect suspension: if it advanced much more than `raw`, the protocol
    /// clock stopped and the bound on clock rates may have been violated. `None` when the
    /// platform has no such clock.
    pub boot: Option<Nanos>,
}

impl ClockReading {
    pub const fn raw(raw: Nanos) -> Self {
        ClockReading { raw, boot: None }
    }
}

/// A source of local time.
pub trait Clock {
    fn read(&self) -> ClockReading;
}

/// A fixed reading; handy in tests and in the model (where time is part of the state).
#[derive(Clone, Copy, Debug)]
pub struct FixedClock(pub ClockReading);

impl Clock for FixedClock {
    fn read(&self) -> ClockReading {
        self.0
    }
}

/// Production clock: `CLOCK_MONOTONIC_RAW` plus `CLOCK_BOOTTIME` as suspension detector (Linux).
#[cfg(feature = "os-clock")]
#[derive(Clone, Copy, Debug, Default)]
pub struct OsClock;

#[cfg(feature = "os-clock")]
impl Clock for OsClock {
    fn read(&self) -> ClockReading {
        use rustix::time::{ClockId, clock_gettime};
        let ts = |t: rustix::time::Timespec| (t.tv_sec as u64) * 1_000_000_000 + t.tv_nsec as u64;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let raw = ts(clock_gettime(ClockId::MonotonicRaw));
            let boot = ts(clock_gettime(ClockId::Boottime));
            ClockReading {
                raw,
                boot: Some(boot),
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        {
            // Development platforms only (e.g. macOS): rustix exposes no MONOTONIC_RAW or
            // BOOTTIME there. Production targets Linux, where both are used.
            ClockReading {
                raw: ts(clock_gettime(ClockId::Monotonic)),
                boot: None,
            }
        }
    }
}
