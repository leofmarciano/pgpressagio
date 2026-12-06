//! Upper bound `U_E(t)` of the Sequencer clock, computed on an Edge (or NodeAgent).
//!
//! A ping is sent at local instant `s`; the reply carries `G`, an upper bound of the Sequencer
//! clock at some instant `>= s` (the Sequencer simply reads its own clock when answering).
//! Then `U_E(t) = G + (t - s)(1 + rho)`. The reply must be matched to the send instant of
//! *its own* ping (nonce): pairing an old `G` with a newer `s` would underestimate.
//!
//! Several pings may be in flight (the round trip can exceed the ping interval); each reply is
//! accepted only for its own nonce, and anchors are only added at a later `s`.
//!
//! Every answered ping is an upper bound on its own, so the bound is the smallest of the recent
//! ones ([`MAX_ANCHORS`]): a ping answered slowly (queueing, a scheduler hiccup) does not loosen
//! the bound while an earlier, faster one is still young enough.
//!
//! The Edge is **fenced** (serves nothing locally) when there is no valid ping younger than
//! `p_max`, when the local clock went backwards, or when the suspension detector
//! (`boot - raw` grew by more than `boot_jump_max` since the ping) fires.

use std::collections::VecDeque;

use crate::clock::ClockReading;
use crate::types::Nanos;

/// Pings remembered while waiting for their replies; older ones are forgotten.
pub const MAX_OUTSTANDING: usize = 64;

/// Answered pings kept as anchors; the bound is the smallest of their valid bounds.
pub const MAX_ANCHORS: usize = 8;

/// An answered ping: `G`, its send instant `s` and, when recorded, its round trip.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct Anchor {
    g: Nanos,
    s: ClockReading,
    rtt: Option<Nanos>,
}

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
    /// The recent answered pings, oldest first (at most [`MAX_ANCHORS`]).
    pings: VecDeque<Anchor>,
    /// `(G, s)` derived from a heartbeat's wall stamp (see [`crate::wall`]).
    wall: Option<(Nanos, ClockReading)>,
    /// The wall source failed at its last refresh (and its anchor was dropped).
    wall_failed: bool,
}

impl TimeBound {
    pub fn new(cfg: TimeConfig) -> Self {
        TimeBound {
            cfg,
            next_nonce: 0,
            outstanding: VecDeque::new(),
            pings: VecDeque::new(),
            wall: None,
            wall_failed: false,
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
    /// it are forgotten; anchors are only added at a later local time.
    pub fn on_pong(&mut self, nonce: u64, g_upper: Nanos) -> bool {
        self.answer(nonce, g_upper, None)
    }

    /// Like [`TimeBound::on_pong`], recording the round trip (`received − s`) of the ping.
    pub fn on_pong_at(&mut self, nonce: u64, g_upper: Nanos, received: ClockReading) -> bool {
        self.answer(nonce, g_upper, Some(received))
    }

    fn answer(&mut self, nonce: u64, g: Nanos, received: Option<ClockReading>) -> bool {
        let Some(i) = self.outstanding.iter().position(|(n, _)| *n == nonce) else {
            return false;
        };
        let (_, s) = self.outstanding[i];
        self.outstanding.drain(..=i);
        if self.pings.back().is_none_or(|prev| s.raw >= prev.s.raw) {
            let rtt = received.map(|r| r.raw.saturating_sub(s.raw));
            let new = Anchor { g, s, rtt };
            // An older anchor that is not tighter than the new one never gives the smaller
            // bound again (it expires first): drop it. What stays is tighter the older it is.
            let cfg = self.cfg;
            let k = key(&cfg, &new);
            self.pings.retain(|a| key(&cfg, a) < k);
            if self.pings.len() == MAX_ANCHORS {
                self.pings.pop_front();
            }
            self.pings.push_back(new);
        }
        true
    }

    /// The ping anchor with the smallest valid bound at `t`, or why none is valid (the reason
    /// of the latest ping). Pings sent after `t` do not apply to it. Any applicable ping that
    /// sees the clock go backwards or the host suspended fails the bound, even if an older one
    /// does not: an older ping's own sample may hide the jump (a boot clock read late after the
    /// raw one), and relying on it would undo the check of the newer one.
    fn best_ping(&self, t: ClockReading) -> Result<(Nanos, Anchor), Fenced> {
        let mut best: Option<(Nanos, Anchor)> = None;
        for a in self.pings.iter().filter(|a| a.s.raw <= t.raw) {
            match upper_at(&self.cfg, Some((a.g, a.s)), t) {
                Ok(u) => {
                    if best.is_none_or(|(b, _)| u < b) {
                        best = Some((u, *a));
                    }
                }
                Err(Fenced::PingTooOld) => {}
                Err(e) => return Err(e),
            }
        }
        match best {
            Some(b) => Ok(b),
            None => Err(upper_at(&self.cfg, self.anchor(), t)
                .err()
                .unwrap_or(Fenced::PingTooOld)),
        }
    }

    /// Round trip of the ping that gives the tightest bound at `t` (the measured `ε`:
    /// observability and lead tuning), if recorded.
    pub fn anchor_rtt(&self, t: ClockReading) -> Option<Nanos> {
        self.best_ping(t).ok().and_then(|(_, a)| a.rtt)
    }

    /// Forget everything (used when a heartbeat shows the clock-rate bound was violated).
    pub fn clear(&mut self) {
        self.outstanding.clear();
        self.pings.clear();
        self.wall = None;
        self.wall_failed = false;
    }

    /// The anchor `(G, s)` of the last answered ping.
    pub fn anchor(&self) -> Option<(Nanos, ClockReading)> {
        self.pings.back().map(|a| (a.g, a.s))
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
        match (self.best_ping(t), upper_at(&self.cfg, self.wall, t)) {
            (Ok((a, _)), Ok(b)) if b < a => self.wall,
            (Ok((_, p)), _) => Some((p.g, p.s)),
            (Err(_), Ok(_)) => self.wall,
            (Err(_), Err(_)) => self.anchor().or(self.wall),
        }
    }

    /// `U_E(t)`, or why the Edge is fenced: the smaller of the valid bounds (ping, wall).
    pub fn upper(&self, t: ClockReading) -> Result<Nanos, Fenced> {
        match (
            self.best_ping(t).map(|(u, _)| u),
            upper_at(&self.cfg, self.wall, t),
        ) {
            (Ok(a), Ok(b)) => Ok(a.min(b)),
            (Ok(a), Err(_)) => Ok(a),
            (Err(_), Ok(b)) => Ok(b),
            (Err(e), Err(_)) if !self.pings.is_empty() || !self.wall_failed => Err(e),
            (Err(_), Err(_)) => Err(Fenced::WallClock),
        }
    }
}

/// `(G − s·(1 + ρ))·ρ_den`: the order of the anchors' bounds, the same at every `t` (they all
/// grow at the rate `1 + ρ`).
fn key(cfg: &TimeConfig, a: &Anchor) -> i128 {
    a.g as i128 * cfg.rho_den as i128 - a.s.raw as i128 * (cfg.rho_den + cfg.rho_num) as i128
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
    fn smallest_bound_of_recent_pings() {
        let mut tb = TimeBound::new(cfg());
        // A fast ping, then a slow one (its reply waited: G far above the clock at s).
        let a = tb.start_ping(ClockReading::raw(10));
        assert!(tb.on_pong(a, 1000));
        let b = tb.start_ping(ClockReading::raw(20));
        assert!(tb.on_pong(b, 1050));
        // At 30: a gives 1000 + 20 + ceil(20/3) = 1027, b gives 1050 + 10 + 4 = 1064.
        assert_eq!(tb.upper(ClockReading::raw(30)), Ok(1027));
        assert_eq!(
            tb.best_anchor(ClockReading::raw(30)),
            Some((1000, ClockReading::raw(10)))
        );
        // Once a is too old (age > 100), b's bound is used.
        assert_eq!(tb.upper(ClockReading::raw(111)), Ok(1050 + 91 + 31));
        // A ping at least as tight as every older one replaces them.
        let c = tb.start_ping(ClockReading::raw(40));
        assert!(tb.on_pong(c, 1030));
        assert_eq!(tb.pings.len(), 1);
        assert_eq!(tb.upper(ClockReading::raw(40)), Ok(1030));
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

    #[test]
    fn a_newer_ping_that_sees_a_suspension_fails_the_bound() {
        let at = |raw, boot| ClockReading {
            raw,
            boot: Some(boot),
        };
        let mut tb = TimeBound::new(cfg());
        // Ping a was sampled with its boot clock read late (8 after the raw one); b is exact
        // and looser, so both are kept.
        let a = tb.start_ping(at(0, 8));
        assert!(tb.on_pong(a, 8));
        let b = tb.start_ping(at(14, 14));
        assert!(tb.on_pong(b, 40));
        assert_eq!(tb.pings.len(), 2);
        // A read before b was sent: only a applies.
        assert_eq!(tb.upper(at(10, 18)), Ok(8 + 10 + 4));
        // The host slept 12: b sees it, a's skewed sample hides it. The bound fails.
        assert_eq!(tb.upper(at(31, 43)), Err(Fenced::SuspensionDetected));
        assert_eq!(tb.anchor_rtt(at(31, 43)), None);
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
