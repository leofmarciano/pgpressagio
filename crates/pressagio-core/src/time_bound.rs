//! Upper bound `U_E(t)` of the Sequencer clock, computed on an Edge (or NodeAgent).
//!
//! A ping is sent at local instant `s`; the reply carries `G`, an upper bound of the Sequencer
//! clock at some instant `>= s` (the Sequencer simply reads its own clock when answering).
//! Then `U_E(t) = G + (t - s)(1 + rho)`. The reply must be matched to the send instant of
//! *its own* ping (nonce): pairing an old `G` with a newer `s` would underestimate.
//!
//! Several pings may be in flight (the round trip can exceed the ping interval); each reply is
//! accepted only for its own nonce, and the anchor `(G, s)` only moves to a later `s`.
//!
//! The Edge is **fenced** (serves nothing locally) when there is no valid ping younger than
//! `p_max`, when the local clock went backwards, or when the suspension detector
//! (`boot - raw` grew by more than `boot_jump_max` since the ping) fires.

use std::collections::VecDeque;

use crate::clock::ClockReading;
use crate::types::Nanos;

/// Pings remembered while waiting for their replies; older ones are forgotten.
pub const MAX_OUTSTANDING: usize = 64;

/// Configuration of the time bound.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct TimeConfig {
    /// `rho = rho_num / rho_den` (default 5e-4).
    pub rho_num: u64,
    pub rho_den: u64,
    /// `P_max` (default 50 ms).
    pub p_max: Nanos,
    /// Maximum tolerated growth of `boot - raw` between the ping and now.
    pub boot_jump_max: Nanos,
}

impl Default for TimeConfig {
    fn default() -> Self {
        TimeConfig {
            rho_num: 5,
            rho_den: 10_000,
            p_max: 50_000_000,
            boot_jump_max: 1_000_000,
        }
    }
}

/// Why the Edge is fenced.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Fenced {
    NoPing,
    PingTooOld,
    ClockWentBackwards,
    SuspensionDetected,
    /// The wall-clock source failed (unsynchronized, declared error above the limit, stamp
    /// too old) and no other bound is valid.
    WallClock,
}

/// The Edge's upper bound of the Sequencer clock, anchored on pings and wall stamps.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct TimeBound {
    cfg: TimeConfig,
    next_nonce: u64,
    outstanding: VecDeque<(u64, ClockReading)>,
    /// `(G, s)` of the last valid ping.
    last: Option<(Nanos, ClockReading)>,
    /// `(G, s)` derived from a heartbeat's wall stamp (see [`crate::wall`]).
    wall: Option<(Nanos, ClockReading)>,
    /// The wall source failed at its last refresh (and its anchor was dropped).
    wall_failed: bool,
    /// Round trip of the ping `last` came from, when the reply's arrival was recorded
    /// ([`TimeBound::on_pong_at`]): the measured `ε` (observability and lead tuning).
    anchor_rtt: Option<Nanos>,
}

impl TimeBound {
    pub fn new(cfg: TimeConfig) -> Self {
        TimeBound {
            cfg,
            next_nonce: 0,
            outstanding: VecDeque::new(),
            last: None,
            wall: None,
            wall_failed: false,
            anchor_rtt: None,
        }
    }

    pub fn config(&self) -> &TimeConfig {
        &self.cfg
    }

    /// Start a ping at local instant `s`. Returns the nonce to send. Up to
    /// [`MAX_OUTSTANDING`] pings are remembered; the oldest is forgotten beyond that (its reply
    /// will then be ignored).
    pub fn start_ping(&mut self, s: ClockReading) -> u64 {
        let n = self.next_nonce;
        self.next_nonce = self.next_nonce.wrapping_add(1);
        if self.outstanding.len() == MAX_OUTSTANDING {
            self.outstanding.pop_front();
        }
        self.outstanding.push_back((n, s));
        n
    }

    /// Install the reply `G` for ping `nonce` (paired with the send instant of that very
    /// ping). Returns false if no outstanding ping has this nonce. Pings sent before
    /// it are forgotten; the anchor only moves forward in local time.
    pub fn on_pong(&mut self, nonce: u64, g_upper: Nanos) -> bool {
        let Some(i) = self.outstanding.iter().position(|(n, _)| *n == nonce) else {
            return false;
        };
        let (_, s) = self.outstanding[i];
        self.outstanding.drain(..=i);
        if self.last.is_none_or(|(_, prev)| s.raw >= prev.raw) {
            self.last = Some((g_upper, s));
        }
        true
    }

    /// Like [`TimeBound::on_pong`], recording the round trip (`received − s`) of the ping when it
    /// becomes the anchor.
    pub fn on_pong_at(&mut self, nonce: u64, g_upper: Nanos, received: ClockReading) -> bool {
        let s = self
            .outstanding
            .iter()
            .find(|(n, _)| *n == nonce)
            .map(|(_, s)| *s);
        let before = self.last;
        let ok = self.on_pong(nonce, g_upper);
        if ok
            && self.last != before
            && let Some(s) = s
        {
            self.anchor_rtt = Some(received.raw.saturating_sub(s.raw));
        }
        ok
    }

    /// Round trip of the anchor ping (the measured `ε`), if recorded.
    pub fn anchor_rtt(&self) -> Option<Nanos> {
        self.anchor_rtt
    }

    /// Forget everything (used when a heartbeat shows the clock-rate bound was violated).
    pub fn clear(&mut self) {
        self.outstanding.clear();
        self.last = None;
        self.wall = None;
        self.wall_failed = false;
        self.anchor_rtt = None;
    }

    /// The anchor `(G, s)` of the last valid ping.
    pub fn anchor(&self) -> Option<(Nanos, ClockReading)> {
        self.last
    }

    /// Install `(G, s)` derived from a wall-clock reading taken after `s`. The
    /// wall anchor only moves forward in local time.
    pub fn install_wall(&mut self, g_upper: Nanos, s: ClockReading) {
        if self.wall.is_none_or(|(_, prev)| s.raw >= prev.raw) {
            self.wall = Some((g_upper, s));
        }
        self.wall_failed = false;
    }

    /// A resubscription: the wall anchor was derived from the old stream's stamp; drop it
    /// (without marking the source failed — the next stamp re-derives it).
    pub fn fail_wall_if_derived(&mut self) {
        self.wall = None;
    }

    /// The wall source failed: drop its anchor (fail closed).
    pub fn fail_wall(&mut self) {
        self.wall = None;
        self.wall_failed = true;
    }

    /// The anchor giving the smaller valid bound at `t` (what a node agent publishes for its
    /// pods: either anchor is a valid upper bound, so the smaller one is).
    pub fn best_anchor(&self, t: ClockReading) -> Option<(Nanos, ClockReading)> {
        match (
            upper_at(&self.cfg, self.last, t),
            upper_at(&self.cfg, self.wall, t),
        ) {
            (Ok(a), Ok(b)) if b < a => self.wall,
            (Ok(_), _) => self.last,
            (Err(_), Ok(_)) => self.wall,
            (Err(_), Err(_)) => self.last.or(self.wall),
        }
    }

    /// `U_E(t)`, or why the Edge is fenced: the smaller of the valid bounds (ping, wall).
    pub fn upper(&self, t: ClockReading) -> Result<Nanos, Fenced> {
        match (
            upper_at(&self.cfg, self.last, t),
            upper_at(&self.cfg, self.wall, t),
        ) {
            (Ok(a), Ok(b)) => Ok(a.min(b)),
            (Ok(a), Err(_)) => Ok(a),
            (Err(_), Ok(b)) => Ok(b),
            (Err(e), Err(_)) if self.last.is_some() || !self.wall_failed => Err(e),
            (Err(_), Err(_)) => Err(Fenced::WallClock),
        }
    }
}

/// `U_E(t) = G + (t - s)(1 + rho)` from an anchor `(G, s)`; also used by the pods of a
/// node agent, which read the agent's anchor from shared memory (same machine, same clock).
pub fn upper_at(
    cfg: &TimeConfig,
    anchor: Option<(Nanos, ClockReading)>,
    t: ClockReading,
) -> Result<Nanos, Fenced> {
    {
        let (g, s) = anchor.ok_or(Fenced::NoPing)?;
        if t.raw < s.raw {
            return Err(Fenced::ClockWentBackwards);
        }
        let age = t.raw - s.raw;
        if age > cfg.p_max {
            return Err(Fenced::PingTooOld);
        }
        if let (Some(tb), Some(sb)) = (t.boot, s.boot) {
            let boot_age = tb.checked_sub(sb).ok_or(Fenced::ClockWentBackwards)?;
            if boot_age.saturating_sub(age) > cfg.boot_jump_max {
                return Err(Fenced::SuspensionDetected);
            }
        }
        // ceil(age * rho): never round the bound down.
        let slack = (age as u128 * cfg.rho_num as u128).div_ceil(cfg.rho_den as u128);
        Ok(g.saturating_add(age).saturating_add(slack as u64))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> TimeConfig {
        TimeConfig {
            rho_num: 1,
            rho_den: 3,
            p_max: 100,
            boot_jump_max: 5,
        }
    }

    #[test]
    fn bound_grows_with_rho_and_fences() {
        let mut tb = TimeBound::new(cfg());
        assert_eq!(tb.upper(ClockReading::raw(0)), Err(Fenced::NoPing));
        let n = tb.start_ping(ClockReading::raw(10));
        assert!(!tb.on_pong(n + 1, 1000));
        assert!(tb.on_pong(n, 1000));
        assert_eq!(tb.upper(ClockReading::raw(10)), Ok(1000));
        // age 30 -> 30 + ceil(10) = 40
        assert_eq!(tb.upper(ClockReading::raw(40)), Ok(1040));
        // age 1 -> 1 + ceil(1/3) = 2
        assert_eq!(tb.upper(ClockReading::raw(11)), Ok(1002));
        assert_eq!(tb.upper(ClockReading::raw(111)), Err(Fenced::PingTooOld));
        assert_eq!(
            tb.upper(ClockReading::raw(9)),
            Err(Fenced::ClockWentBackwards)
        );
    }

    #[test]
    fn several_pings_in_flight() {
        let mut tb = TimeBound::new(cfg());
        let a = tb.start_ping(ClockReading::raw(10));
        let b = tb.start_ping(ClockReading::raw(20));
        // B's reply first: anchored at s = 20.
        assert!(tb.on_pong(b, 500));
        assert_eq!(tb.upper(ClockReading::raw(20)), Ok(500));
        // A was forgotten when B (sent later) was answered.
        assert!(!tb.on_pong(a, 400));
        let c = tb.start_ping(ClockReading::raw(30));
        let d = tb.start_ping(ClockReading::raw(40));
        assert!(tb.on_pong(c, 510));
        assert_eq!(tb.upper(ClockReading::raw(30)), Ok(510));
        assert!(tb.on_pong(d, 520));
        assert_eq!(tb.upper(ClockReading::raw(40)), Ok(520));
    }

    #[test]
    fn suspension_detector() {
        let mut tb = TimeBound::new(cfg());
        let n = tb.start_ping(ClockReading {
            raw: 0,
            boot: Some(0),
        });
        tb.on_pong(n, 0);
        let ok = ClockReading {
            raw: 10,
            boot: Some(14),
        };
        assert!(tb.upper(ok).is_ok());
        let slept = ClockReading {
            raw: 10,
            boot: Some(16),
        };
        assert_eq!(tb.upper(slept), Err(Fenced::SuspensionDetected));
    }

    /// If the Sequencer clock advances at most (1+rho) times the local clock between pings,
    /// U(t) >= g(t). Exhaustive over small integer schedules.
    #[test]
    fn time_bound_upper_bounds_sequencer_clock() {
        let c = cfg();
        for local_steps in [[3u64, 3, 3, 3], [3, 4, 5, 3], [5, 5, 5, 5], [4, 3, 4, 3]] {
            let mut tb = TimeBound::new(c);
            let (mut local, mut g) = (100u64, 7000u64);
            let n = tb.start_ping(ClockReading::raw(local));
            // Reply read at a later Sequencer instant: G >= g(s).
            g += 4;
            local += 3;
            tb.on_pong(n, g);
            for st in local_steps {
                local += st;
                g += 4; // Sequencer advances 4 per step; local >= 3 => 4 <= 3*(1+1/3).
                assert!(tb.upper(ClockReading::raw(local)).unwrap() >= g);
            }
        }
    }
}
