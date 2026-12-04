//! A wall clock with a **declared** error bound, for Edges in another region.
//!
//! Within a region the Edge bounds the Sequencer clock by pinging: the error `ε` of that
//! bound is the ping's round trip. Across regions that round trip is the WAN round trip, so a
//! far Edge would need a lead `L·τ ≥ δ + h + RTT_WAN + 2τ` to read without waiting. With a wall
//! clock whose error is bounded and *declared* (ClockBound, PTP with a known error), `ε` is the
//! sum of the two declared errors instead, independent of the WAN.
//!
//! **Assumption.** Every reading of a [`WallClock`] that returns `Ok` is an interval `[earliest,
//! latest]` that contains the true time of the reading; and the Sequencer clock `g` runs at
//! most `1 + ρ` times as fast as true time. A clock that cannot vouch for its interval returns
//! an error; an interval wider than the configured limit is treated as an error (fail closed).
//!
//! **Sequencer stamp.** When it emits a heartbeat, the Sequencer reads its wall clock *before*
//! it reads `g` (inside the critical section that appends the heartbeat) and stamps the
//! heartbeat with `earliest` (`HB.wall`). Then the true time `T_a` at which `g` was read
//! satisfies `T_a ≥ earliest`.
//!
//! **Edge anchor.** Holding the stamp `(g_a, earliest_a)` of an applied heartbeat, the Edge
//! reads its local protocol clock `s` and *then* its wall clock (`latest`), and installs the
//! anchor `(G, s)` with `G = g_a + ⌈max(0, latest − earliest_a)·(1 + ρ)⌉`. From then on the
//! ping formula `U(t) = G + (t − s)(1 + ρ)` applies unchanged (it only needs the rate bound
//! between the local clock and `g`).
//!
//! *Lemma.* `G ≥ g(T_s)` where `T_s` is the true time of the reading `s`. *Proof.* `T_s ≤
//! T_w ≤ latest` (the wall clock was read after `s`). If `T_s ≤ T_a`, `g(T_s) ≤ g_a ≤ G`.
//! Otherwise `g(T_s) ≤ g_a + (T_s − T_a)(1 + ρ) ≤ g_a + (latest − earliest_a)(1 + ρ) = G`,
//! because `T_a ≥ earliest_a` (the stamp was read before `g`). Then `U(t) ≥ g(t)` follows as
//! for a ping. ∎
//!
//! Both upper bounds (ping and wall) are valid, so an Edge may use the smaller one; an Edge
//! configured for the wall source alone is fenced when its wall clock fails, when the declared
//! error exceeds the limit, or when the stamp is older than the limit on its age (the error of
//! the bound grows with `ρ·age`).

use crate::types::Nanos;

/// One reading of a bounded wall clock: nanoseconds since the UNIX epoch. The true time of
/// the reading lies in `[earliest, latest]`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct WallReading {
    pub earliest: Nanos,
    pub latest: Nanos,
}

impl WallReading {
    /// A reading `t` with declared error `err` either way.
    pub fn around(t: Nanos, err: Nanos) -> WallReading {
        WallReading {
            earliest: t.saturating_sub(err),
            latest: t.saturating_add(err),
        }
    }

    /// Half the width of the interval (the declared error).
    pub fn error(&self) -> Nanos {
        self.latest.saturating_sub(self.earliest).div_ceil(2)
    }

    /// The midpoint: what a clock that ignores its own error would report.
    pub fn midpoint(&self) -> Nanos {
        self.earliest + (self.latest - self.earliest) / 2
    }
}

/// Why a wall clock cannot be used.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum WallError {
    /// The clock cannot vouch for an interval (ClockBound status "unknown" / "free running"
    /// beyond its bound, no synchronization source).
    Unsynchronized,
    /// The declared error exceeds [`WallConfig::max_error`].
    BoundTooLarge,
    /// The Sequencer stamp the bound would be derived from is too old
    /// ([`WallConfig::max_stamp_age`]).
    StampTooOld,
    /// No stamped heartbeat applied yet.
    NoStamp,
}

/// A clock with a declared error bound (ClockBound-style interface).
pub trait WallClock {
    fn read(&self) -> Result<WallReading, WallError>;
}

/// Limits on the use of a wall clock.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct WallConfig {
    /// Largest accepted declared error (half width); a wider interval fences the source.
    pub max_error: Nanos,
    /// Largest accepted `latest − earliest_stamp` (age of the stamp plus both errors).
    pub max_stamp_age: Nanos,
}

impl Default for WallConfig {
    fn default() -> Self {
        WallConfig {
            max_error: 1_000_000,
            max_stamp_age: 1_000_000_000,
        }
    }
}

impl WallConfig {
    /// Read `w` and apply the limit on the declared error.
    pub fn read<W: WallClock + ?Sized>(&self, w: &W) -> Result<WallReading, WallError> {
        let r = w.read()?;
        if r.latest < r.earliest || r.error() > self.max_error {
            return Err(WallError::BoundTooLarge);
        }
        Ok(r)
    }
}

/// The anchor value `G = g_a + ⌈max(0, latest − earliest_a)·(1 + ρ)⌉` from a heartbeat
/// stamp `(g_a, earliest_a)` and a later reading's `latest`.
pub fn wall_upper(
    g_a: Nanos,
    earliest_a: Nanos,
    latest: Nanos,
    rho_num: u64,
    rho_den: u64,
) -> Nanos {
    let d = latest.saturating_sub(earliest_a) as u128;
    let slack = d + (d * rho_num as u128).div_ceil(rho_den as u128);
    g_a.saturating_add(slack.min(u64::MAX as u128) as u64)
}

/// A fixed reading (tests and the model, where time is part of the state).
#[derive(Clone, Copy, Debug)]
pub struct FixedWall(pub Result<WallReading, WallError>);

impl WallClock for FixedWall {
    fn read(&self) -> Result<WallReading, WallError> {
        self.0
    }
}

/// The system wall clock (`CLOCK_REALTIME`) with a declared error and an injectable true
/// error — a stand-in for ClockBound in local tests (the shared-memory ClockBound client is
/// not implemented). `offset_ns` is added to every reading (the injected error of the clock
/// itself), `declared_ns` is the error the clock claims; the declared bound holds while
/// `|offset_ns| ≤ declared_ns` (up to the host's own NTP error). Both can be changed at run
/// time (chaos tests); a negative `declared_ns` makes the clock report "unsynchronized".
#[cfg(feature = "os-clock")]
#[derive(Debug)]
pub struct SystemWall {
    pub offset_ns: std::sync::atomic::AtomicI64,
    pub declared_ns: std::sync::atomic::AtomicI64,
}

#[cfg(feature = "os-clock")]
impl SystemWall {
    pub fn new(offset_ns: i64, declared_ns: i64) -> SystemWall {
        SystemWall {
            offset_ns: std::sync::atomic::AtomicI64::new(offset_ns),
            declared_ns: std::sync::atomic::AtomicI64::new(declared_ns),
        }
    }

    pub fn set(&self, offset_ns: i64, declared_ns: i64) {
        use std::sync::atomic::Ordering::Relaxed;
        self.offset_ns.store(offset_ns, Relaxed);
        self.declared_ns.store(declared_ns, Relaxed);
    }
}

#[cfg(feature = "os-clock")]
impl WallClock for SystemWall {
    fn read(&self) -> Result<WallReading, WallError> {
        use rustix::time::{ClockId, clock_gettime};
        use std::sync::atomic::Ordering::Relaxed;
        let declared = self.declared_ns.load(Relaxed);
        if declared < 0 {
            return Err(WallError::Unsynchronized);
        }
        let ts = clock_gettime(ClockId::Realtime);
        let now = (ts.tv_sec as i128) * 1_000_000_000 + ts.tv_nsec as i128;
        let t = (now + self.offset_ns.load(Relaxed) as i128).max(0) as u64;
        Ok(WallReading::around(t, declared as u64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The anchor bound, exhaustively over small integer schedules: true time advances, the
    /// Sequencer clock runs at most `1 + ρ` times true time, both wall clocks err by at most their
    /// declared bound; the anchor never underestimates `g` at the Edge's reading.
    #[test]
    fn wall_anchor_upper_bounds_sequencer_clock() {
        let (rn, rd) = (1u64, 4u64); // ρ = 1/4
        let e_s = 3u64;
        let e_e = 2u64;
        for t_a in [100u64, 107] {
            for off_s in -(e_s as i64)..=(e_s as i64) {
                for off_e in -(e_e as i64)..=(e_e as i64) {
                    for dt in 0u64..20 {
                        for rate_num in [3u64, 4, 5] {
                            // g advances rate_num/4 per true unit: ≤ 1 + 1/4.
                            let g_a = 5000u64;
                            let earliest_a =
                                WallReading::around((t_a as i64 + off_s) as u64, e_s).earliest;
                            let t_s = t_a + dt;
                            let latest =
                                WallReading::around((t_s as i64 + off_e) as u64, e_e).latest;
                            let g_at_s = g_a + (dt * rate_num) / 4;
                            let u = wall_upper(g_a, earliest_a, latest, rn, rd);
                            assert!(u >= g_at_s, "t_a {t_a} off {off_s}/{off_e} dt {dt}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn limits_fail_closed() {
        let cfg = WallConfig {
            max_error: 10,
            max_stamp_age: 100,
        };
        assert!(
            cfg.read(&FixedWall(Ok(WallReading::around(50, 10))))
                .is_ok()
        );
        assert_eq!(
            cfg.read(&FixedWall(Ok(WallReading::around(50, 11)))),
            Err(WallError::BoundTooLarge)
        );
        assert_eq!(
            cfg.read(&FixedWall(Err(WallError::Unsynchronized))),
            Err(WallError::Unsynchronized)
        );
    }
}
