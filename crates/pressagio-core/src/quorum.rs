//! A quorum of announcers.
//!
//! Several announcers (Sequencers, each with its own clock, stream and touch table at the
//! Edges) run side by side; each is a **lane**, identified by its incarnation (a restarted
//! announcer is a new lane). The base protocol runs unchanged inside every lane. On top:
//!
//! * **Gate.** A Gate registers each omen at the lanes of its view (it may skip lanes it
//!   cannot reach) and forwards the `COMMIT` only with `RELEASE` from a majority of every
//!   configuration of its view ([`GateView::release_ok`]); it resolves at every lane where it
//!   registered.
//! * **Edge.** The Edge keeps `touch`, the marks and the time bound **per lane**, and an
//!   entry keeps `c` per lane (one fill ticket per lane, read before the query is sent). It
//!   serves only when the serve check holds in a quorum of lanes of the newest configuration it saw
//!   ([`edge_quorum_ok`]).
//! * **Replacement (joint quorum).** Replacing a member `C` by a new lane `C′`
//!   (configuration `V−1 → V`):
//!   1. every Gate switches to the joint view `{old: V−1, new: V}` (registers at `C′` too,
//!      releases only with a majority of both) and acknowledges;
//!   2. **drain**: wait until every omen pending, at that moment, at a member of `V−1` that is
//!      also in `V` is resolved (no `COMMIT` decided under `V−1` alone is still to become
//!      visible);
//!   3. register at every lane of `V` the configuration omen `CFG(V)`, footprint `{ALL}`,
//!      immediately followed in each lane's stream by the frame `Config(V, members, k)`;
//!   4. once `CFG(V)` is released at a majority of `V−1`, Gates may switch to `{V}` alone.
//!
//!   The Edge takes as `V` the newest `Config` it applied in any lane. A quorum `Q` of passing
//!   lanes is accepted if `Q ⊆ V` is a majority of `V` and either `Q` is also a majority of
//!   `V−1`, or `Q` holds a lane of `V−1` and every lane of `V−1` in `Q` has `CFG(V)` due
//!   (`k_j(CFG) ≤ target_j`, so the serve check there forced `c_j ≥ k_j(CFG)`: the entry's
//!   snapshot is later than the drain).
//!
//! The arguments are in `docs/PROOFS.md`; the model (`pressagio-model`, `quorum`) checks
//! them with a mutation per rule.

use crate::edge::{MissReason, ServeDecision};
use crate::types::Tick;

/// A lane: one announcer (its epochs, lease and session locks are the lane's own). Every
/// incarnation of the lane continues it after running the epoch fence inside the lane.
pub type LaneId = u64;

/// Lane ids are `0..MAX_LANES` (`pressagio.lane_epoch` allows lanes 0–15).
pub const MAX_LANES: usize = 16;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct LaneConfig {
    pub version: u64,
    /// Sorted, without duplicates.
    pub members: Vec<LaneId>,
}

impl LaneConfig {
    pub fn new(version: u64, mut members: Vec<LaneId>) -> LaneConfig {
        members.sort_unstable();
        members.dedup();
        LaneConfig { version, members }
    }

    pub fn majority(&self) -> usize {
        self.members.len() / 2 + 1
    }

    pub fn contains(&self, l: LaneId) -> bool {
        self.members.binary_search(&l).is_ok()
    }

    /// How many of `lanes` (without duplicates) are members.
    pub fn count(&self, lanes: &[LaneId]) -> usize {
        lanes.iter().filter(|l| self.contains(**l)).count()
    }

    pub fn is_majority(&self, lanes: &[LaneId]) -> bool {
        self.count(lanes) >= self.majority()
    }
}

/// One member of a configuration and where to reach it (comma list of `host:port`; empty: the
/// addresses each Gate or Edge has configured for the lane).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct LaneMember {
    pub lane: LaneId,
    pub addrs: String,
}

/// What a lane announces about the configuration: the frame `Config(V, members, k)` that
/// follows `CFG(V)` in the lane's stream, or, sent to a subscriber right after `WELCOME`, the
/// newest configuration the lane announced before the subscriber's first frame.
///
/// `k` is the tick of `CFG(V)` in this lane, or 0 when this incarnation of the lane started
/// (read the membership) after the drain of `V`: every heartbeat of the incarnation then
/// follows the drain, so every fill ticket of the lane does (the Edge's replacement rule holds
/// with `k = 0`).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct ConfigNotice {
    pub version: u64,
    pub members: Vec<LaneMember>,
    /// The members of `V−1` (empty: none known, the notice is then a plain configuration).
    pub previous: Vec<LaneId>,
    pub k: Tick,
}

impl ConfigNotice {
    pub fn config(&self) -> LaneConfig {
        LaneConfig::new(self.version, self.members.iter().map(|m| m.lane).collect())
    }

    /// `V−1`, if the notice carries it.
    pub fn previous_config(&self) -> Option<LaneConfig> {
        (!self.previous.is_empty() && self.version > 1)
            .then(|| LaneConfig::new(self.version - 1, self.previous.clone()))
    }
}

/// Phase of the durable membership (`pressagio.lane_membership`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Phase {
    /// Gates release against `V` alone.
    Stable,
    /// Replacement step 1 committed: Gates move to the joint view `(V−1, V)`; the drain is not
    /// done yet.
    Joint,
    /// Replacement step 2 (the drain) done: `CFG(V)` may be registered; Gates still use the
    /// joint view.
    Cfg,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Stable => "stable",
            Phase::Joint => "joint",
            Phase::Cfg => "cfg",
        }
    }

    pub fn parse(s: &str) -> Option<Phase> {
        match s {
            "stable" => Some(Phase::Stable),
            "joint" => Some(Phase::Joint),
            "cfg" => Some(Phase::Cfg),
            _ => None,
        }
    }
}

/// The durable membership: the newest configuration `V`, the one before it, the phase of
/// the change, and a sequence number that grows at every phase change (Gate sessions hold the
/// session lock of the `seq` their view comes from, [`crate::fence::membership_lock_key`]).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Membership {
    pub seq: u64,
    pub config: LaneConfig,
    pub previous: Option<LaneConfig>,
    pub phase: Phase,
}

/// Why a replacement cannot start.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum ReplaceError {
    /// A change is already in progress.
    InProgress,
    NotMember(LaneId),
    AlreadyMember(LaneId),
    /// A lane id outside `0..MAX_LANES`, or the replaced lane is the new one.
    BadLane(LaneId),
}

impl Membership {
    /// Configuration 1: lanes `0..n`.
    pub fn initial(n: usize) -> Membership {
        Membership {
            seq: 1,
            config: LaneConfig::new(1, (0..n as LaneId).collect()),
            previous: None,
            phase: Phase::Stable,
        }
    }

    /// What a Gate session releases against.
    pub fn gate_view(&self) -> GateView {
        match (self.phase, &self.previous) {
            (Phase::Joint | Phase::Cfg, Some(old)) => GateView::Joint {
                old: old.clone(),
                new: self.config.clone(),
            },
            _ => GateView::Stable(self.config.clone()),
        }
    }

    /// The version a lane incarnation that starts now announces, with `k = 0`: `V` once the
    /// drain of `V` is done (phases `Cfg` and `Stable`), `V−1` before (phase `Joint`).
    pub fn announced_version(&self) -> u64 {
        match self.phase {
            Phase::Joint => self.config.version - 1,
            Phase::Cfg | Phase::Stable => self.config.version,
        }
    }

    /// Replacement step 1: the joint membership replacing `old` by `new`.
    pub fn begin_replace(&self, old: LaneId, new: LaneId) -> Result<Membership, ReplaceError> {
        if self.phase != Phase::Stable {
            return Err(ReplaceError::InProgress);
        }
        for l in [old, new] {
            if l as usize >= MAX_LANES || old == new {
                return Err(ReplaceError::BadLane(l));
            }
        }
        if !self.config.contains(old) {
            return Err(ReplaceError::NotMember(old));
        }
        if self.config.contains(new) {
            return Err(ReplaceError::AlreadyMember(new));
        }
        let mut members: Vec<LaneId> = self
            .config
            .members
            .iter()
            .copied()
            .filter(|m| *m != old)
            .collect();
        members.push(new);
        Ok(Membership {
            seq: self.seq + 1,
            config: LaneConfig::new(self.config.version + 1, members),
            previous: Some(self.config.clone()),
            phase: Phase::Joint,
        })
    }

    /// The next phase: `Joint → Cfg` (after the drain), `Cfg → Stable` (after `CFG(V)` was released
    /// at a majority of `V−1`).
    pub fn advance(&self) -> Membership {
        let phase = match self.phase {
            Phase::Joint => Phase::Cfg,
            Phase::Cfg | Phase::Stable => Phase::Stable,
        };
        Membership {
            seq: self.seq + 1,
            phase,
            ..self.clone()
        }
    }
}

/// One step the replacement coordinator asks its environment to perform (several may be performed
/// concurrently; each completes with a [`CoordEvent`]).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum CoordAction {
    /// Commit this membership row (autocommit): completes with [`CoordEvent::Committed`].
    Commit(Membership),
    /// Replacement step 1, acknowledgement: no Gate session may still hold a view of a membership
    /// older than `seq` (terminate holders of `membership_lock_key(s)`, `s < seq`, after a grace
    /// period, then take each such lock exclusively, as the epoch fence does):
    /// [`CoordEvent::Fenced`].
    FenceViewsBefore(u64),
    /// Replacement step 2 (the drain) at one lane of `V−1 ∩ V`: wait until every omen pending at
    /// the lane when the request arrives is resolved (or the lane changed epoch: the epoch fence in
    /// the lane ended them): [`CoordEvent::Drained`].
    Drain(LaneId),
    /// Replacement step 3 at one lane of `V`: register `CFG(V)` (`{ALL}`) followed by `Config`:
    /// [`CoordEvent::CfgRegistered`] (or [`CoordEvent::CfgLost`]).
    RegisterCfg(LaneId),
    /// Replacement step 4: wait for `RELEASE(CFG(V))` at one lane, then resolve it (nothing
    /// commits): [`CoordEvent::CfgReleased`] (or [`CoordEvent::CfgLost`]).
    AwaitCfgRelease(LaneId),
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum CoordEvent {
    Committed,
    Fenced,
    Drained(LaneId),
    CfgRegistered(LaneId),
    CfgReleased(LaneId),
    /// The lane lost the registration (link lost, lane restarted): register again.
    CfgLost(LaneId),
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum CoordState {
    CommitJoint,
    Fence,
    Drain {
        drained: Vec<LaneId>,
    },
    CommitCfg,
    Cfg {
        registered: Vec<LaneId>,
        released: Vec<LaneId>,
    },
    CommitStable,
    Done,
}

/// The replacement coordinator (the `pressagio announcers replace` command), without I/O: the order
/// of the steps and their guards. The model drives the same state machine (`pressagio-model`, test
/// `coordinator_refines_the_model`).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Coordinator {
    /// The membership being moved to (its `seq`/`phase` follow the commits).
    target: Membership,
    state: CoordState,
}

impl Coordinator {
    /// Start replacing `old` by `new` in the stable membership `current`.
    pub fn replace(
        current: &Membership,
        old: LaneId,
        new: LaneId,
    ) -> Result<Coordinator, ReplaceError> {
        Ok(Coordinator {
            target: current.begin_replace(old, new)?,
            state: CoordState::CommitJoint,
        })
    }

    /// Continue a change left in progress (`None` when `current` is stable): from the
    /// acknowledgement in phase `Joint` (fence and drain again), from the registrations in phase
    /// `Cfg` (registering `CFG(V)` again is harmless: one more `ALL` omen).
    pub fn resume(current: &Membership) -> Option<Coordinator> {
        let state = match current.phase {
            Phase::Stable => return None,
            Phase::Joint => CoordState::Fence,
            Phase::Cfg => CoordState::Cfg {
                registered: vec![],
                released: vec![],
            },
        };
        current.previous.as_ref()?;
        Some(Coordinator {
            target: current.clone(),
            state,
        })
    }

    /// The membership as committed so far (or about to be, during a `Commit`).
    pub fn membership(&self) -> &Membership {
        &self.target
    }

    fn old(&self) -> &LaneConfig {
        self.target.previous.as_ref().expect("a change has V−1")
    }

    /// Lanes of `V−1 ∩ V` (the lanes to drain).
    pub fn drain_lanes(&self) -> Vec<LaneId> {
        self.old()
            .members
            .iter()
            .copied()
            .filter(|l| self.target.config.contains(*l))
            .collect()
    }

    pub fn is_done(&self) -> bool {
        self.state == CoordState::Done
    }

    /// The steps that may be performed now.
    pub fn actions(&self) -> Vec<CoordAction> {
        match &self.state {
            CoordState::CommitJoint | CoordState::CommitCfg | CoordState::CommitStable => {
                vec![CoordAction::Commit(self.target.clone())]
            }
            CoordState::Fence => vec![CoordAction::FenceViewsBefore(self.target.seq)],
            CoordState::Drain { drained } => self
                .drain_lanes()
                .into_iter()
                .filter(|l| !drained.contains(l))
                .map(CoordAction::Drain)
                .collect(),
            CoordState::Cfg {
                registered,
                released,
            } => {
                let mut v: Vec<CoordAction> = self
                    .target
                    .config
                    .members
                    .iter()
                    .filter(|l| !registered.contains(l) && !released.contains(l))
                    .map(|l| CoordAction::RegisterCfg(*l))
                    .collect();
                v.extend(
                    registered
                        .iter()
                        .filter(|l| !released.contains(l))
                        .map(|l| CoordAction::AwaitCfgRelease(*l)),
                );
                v
            }
            CoordState::Done => vec![],
        }
    }

    /// Record the completion of a step.
    pub fn on(&mut self, ev: CoordEvent) {
        let drain = self.drain_lanes();
        let old = self.old().clone();
        match (&mut self.state, ev) {
            (CoordState::CommitJoint, CoordEvent::Committed) => self.state = CoordState::Fence,
            (CoordState::Fence, CoordEvent::Fenced) => {
                self.state = CoordState::Drain { drained: vec![] }
            }
            (CoordState::Drain { drained }, CoordEvent::Drained(l)) => {
                if !drained.contains(&l) {
                    drained.push(l);
                }
                if drain.iter().all(|l| drained.contains(l)) {
                    // Drain done: commit phase `Cfg` before any `CFG(V)` is registered (a lane
                    // incarnation that reads it may announce `V` with `k = 0`).
                    self.target = self.target.advance();
                    self.state = CoordState::CommitCfg;
                }
            }
            (CoordState::CommitCfg, CoordEvent::Committed) => {
                self.state = CoordState::Cfg {
                    registered: vec![],
                    released: vec![],
                }
            }
            (CoordState::Cfg { registered, .. }, CoordEvent::CfgRegistered(l)) => {
                if !registered.contains(&l) {
                    registered.push(l);
                }
            }
            (
                CoordState::Cfg {
                    registered,
                    released,
                },
                CoordEvent::CfgLost(l),
            ) => {
                if !released.contains(&l) {
                    registered.retain(|r| *r != l);
                }
            }
            (CoordState::Cfg { released, .. }, CoordEvent::CfgReleased(l)) => {
                if !released.contains(&l) {
                    released.push(l);
                }
                // Step 4: a majority of `V−1` released `CFG(V)`.
                if old.is_majority(released) {
                    self.target = self.target.advance();
                    self.state = CoordState::CommitStable;
                }
            }
            (CoordState::CommitStable, CoordEvent::Committed) => self.state = CoordState::Done,
            _ => {}
        }
    }
}

/// Mutation switches of the quorum rules (always false outside the model's mutation tests).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct QuorumMutations {
    /// The Gate releases with a single `RELEASE`.
    pub gate_release_on_one: bool,
    /// The Edge serves with a single passing lane.
    pub edge_serve_on_one: bool,
    /// The Gate counts the new lane at once (the joint view releases with a
    /// majority of the new configuration alone).
    pub replace_without_joint: bool,
    /// At the Edge, a quorum with the new lane is accepted without `CFG(V)` being due
    /// at its old lanes.
    pub edge_no_cfg_due: bool,
}

/// What a Gate releases against.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum GateView {
    Stable(LaneConfig),
    Joint { old: LaneConfig, new: LaneConfig },
}

impl GateView {
    /// The lanes to register at.
    pub fn lanes(&self) -> Vec<LaneId> {
        match self {
            GateView::Stable(c) => c.members.clone(),
            GateView::Joint { old, new } => {
                let mut v = old.members.clone();
                v.extend(&new.members);
                v.sort_unstable();
                v.dedup();
                v
            }
        }
    }

    /// The newest configuration of the view.
    pub fn newest(&self) -> &LaneConfig {
        match self {
            GateView::Stable(c) | GateView::Joint { new: c, .. } => c,
        }
    }

    /// May the `COMMIT` be forwarded, with `RELEASE` from `released`?
    pub fn release_ok(&self, released: &[LaneId], m: QuorumMutations) -> bool {
        if m.gate_release_on_one {
            return self.lanes().iter().any(|l| released.contains(l));
        }
        match self {
            GateView::Stable(c) => c.is_majority(released),
            GateView::Joint { new, .. } if m.replace_without_joint => new.is_majority(released),
            GateView::Joint { old, new } => old.is_majority(released) && new.is_majority(released),
        }
    }
}

/// One lane as the Edge sees it for one read.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct LaneCheck {
    pub lane: LaneId,
    /// The serve check holds in this lane (its own `c`, `touch`, marks and time bound).
    pub passes: bool,
    /// `target` of this lane at the read (`None`: fenced).
    pub target: Option<Tick>,
    /// `k` of `CFG(newest)` in this lane, if the lane's stream carried it.
    pub cfg_k: Option<Tick>,
}

/// May the entry be served at the Edge, given the newest configuration `newest`
/// the Edge applied, the one before it (`None` for the initial configuration), and the lanes?
pub fn edge_quorum_ok(
    newest: &LaneConfig,
    previous: Option<&LaneConfig>,
    lanes: &[LaneCheck],
    m: QuorumMutations,
) -> bool {
    let passing: Vec<LaneId> = lanes
        .iter()
        .filter(|l| l.passes && newest.contains(l.lane))
        .map(|l| l.lane)
        .collect();
    if m.edge_serve_on_one {
        return !passing.is_empty();
    }
    let Some(old) = previous else {
        return newest.is_majority(&passing);
    };
    if old.is_majority(&passing) && newest.is_majority(&passing) {
        return true;
    }
    // A quorum with new lanes: every old lane in it must have CFG(newest) due.
    let due = |l: &LaneCheck| match (l.cfg_k, l.target) {
        (Some(k), Some(t)) => k <= t,
        _ => false,
    };
    let q: Vec<LaneId> = lanes
        .iter()
        .filter(|l| l.passes && newest.contains(l.lane))
        .filter(|l| !old.contains(l.lane) || m.edge_no_cfg_due || due(l))
        .map(|l| l.lane)
        .collect();
    newest.is_majority(&q) && q.iter().any(|l| old.contains(*l))
}

/// One lane's serve-check outcome for one read, with what a replacement needs
/// ([`edge_decide_membership`]).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct LaneOutcome {
    pub lane: LaneId,
    /// The serve check in the lane with the entry's certificate of that lane; `None`: the entry has
    /// none, or the Edge does not know the lane's configuration notice yet (the lane does not
    /// count).
    pub decision: Option<ServeDecision>,
    /// `target` of the lane at the read (`None`: fenced).
    pub target: Option<Tick>,
    /// `k` of `CFG(newest)` in the lane, if the lane announced the newest configuration.
    pub cfg_k: Option<Tick>,
}

/// At an Edge whose configuration does not change (no replacement in flight): combine the
/// serve decisions of the lanes (`None`: the entry has no ticket of that lane).
pub fn edge_decide(cfg: &LaneConfig, lanes: &[(LaneId, Option<ServeDecision>)]) -> ServeDecision {
    let outcomes: Vec<LaneOutcome> = lanes
        .iter()
        .map(|(lane, d)| LaneOutcome {
            lane: *lane,
            decision: *d,
            target: None,
            cfg_k: None,
        })
        .collect();
    edge_decide_membership(cfg, None, &outcomes)
}

/// The Edge's decision over lanes: the newest configuration it applied (`newest`), the one before
/// it (`None` for a plain configuration), and the outcome in every lane. A quorum of `Hit` accepted
/// by [`edge_quorum_ok`] is a hit; otherwise the best outcome a quorum could still reach (only
/// liveness and metrics depend on it): `Wait` if an accepted quorum could pass by waiting (counting
/// `CFG(newest)` as due wherever the lane announced it: waiting makes it due), `Miss(Touched)` if a
/// refill could make one pass, else the first lane's reason.
pub fn edge_decide_membership(
    newest: &LaneConfig,
    previous: Option<&LaneConfig>,
    lanes: &[LaneOutcome],
) -> ServeDecision {
    let checks = |pass: &dyn Fn(&ServeDecision) -> bool, relaxed: bool| -> Vec<LaneCheck> {
        lanes
            .iter()
            .map(|l| LaneCheck {
                lane: l.lane,
                passes: l.decision.as_ref().is_some_and(pass),
                target: if relaxed && l.cfg_k.is_some() {
                    Some(Tick(u64::MAX))
                } else {
                    l.target
                },
                cfg_k: l.cfg_k,
            })
            .collect()
    };
    let none = QuorumMutations::default();
    let hit = |d: &ServeDecision| matches!(d, ServeDecision::Hit { .. });
    if edge_quorum_ok(newest, previous, &checks(&hit, false), none) {
        let to = lanes
            .iter()
            .filter(|l| newest.contains(l.lane))
            .filter_map(|l| match l.decision {
                Some(ServeDecision::Hit { recertify_to }) => Some(recertify_to),
                _ => None,
            })
            .min()
            .unwrap_or(Tick(0));
        return ServeDecision::Hit { recertify_to: to };
    }
    let wait =
        |d: &ServeDecision| matches!(d, ServeDecision::Hit { .. } | ServeDecision::Wait { .. });
    if edge_quorum_ok(newest, previous, &checks(&wait, true), none) {
        let waiting = lanes.iter().find_map(|l| match l.decision {
            Some(ServeDecision::Wait { closed, target }) => Some((closed, target)),
            _ => None,
        });
        let (closed, target) = waiting.unwrap_or((None, Tick(0)));
        return ServeDecision::Wait { closed, target };
    }
    let refill = |d: &ServeDecision| {
        matches!(
            d,
            ServeDecision::Hit { .. }
                | ServeDecision::Wait { .. }
                | ServeDecision::Miss(MissReason::Touched)
        )
    };
    if edge_quorum_ok(newest, previous, &checks(&refill, true), none) {
        return ServeDecision::Miss(MissReason::Touched);
    }
    lanes
        .iter()
        .find_map(|l| match l.decision {
            Some(ServeDecision::Miss(r @ (MissReason::Fenced(_) | MissReason::Context))) => {
                Some(ServeDecision::Miss(r))
            }
            _ => None,
        })
        .unwrap_or(ServeDecision::Miss(MissReason::Context))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(v: u64, m: &[LaneId]) -> LaneConfig {
        LaneConfig::new(v, m.to_vec())
    }

    #[test]
    fn gate_majorities() {
        let none = QuorumMutations::default();
        let s = GateView::Stable(cfg(1, &[1, 2, 3]));
        assert!(!s.release_ok(&[1], none));
        assert!(s.release_ok(&[1, 3], none));
        let j = GateView::Joint {
            old: cfg(1, &[1, 2, 3]),
            new: cfg(2, &[1, 2, 4]),
        };
        assert_eq!(j.lanes(), vec![1, 2, 3, 4]);
        // {1, 3}: a majority of the old one only; {2, 4}: of the new one only.
        assert!(!j.release_ok(&[1, 3], none));
        assert!(!j.release_ok(&[2, 4], none));
        assert!(j.release_ok(&[1, 2], none));
        assert!(j.release_ok(&[1, 3, 4], none));
    }

    #[test]
    fn edge_decisions() {
        let c = cfg(1, &[0, 1, 2]);
        let hit = Some(ServeDecision::Hit {
            recertify_to: Tick(5),
        });
        let wait = Some(ServeDecision::Wait {
            closed: Some(Tick(3)),
            target: Tick(4),
        });
        let touched = Some(ServeDecision::Miss(MissReason::Touched));
        assert!(matches!(
            edge_decide(&c, &[(0, hit), (1, touched), (2, hit)]),
            ServeDecision::Hit { .. }
        ));
        assert!(matches!(
            edge_decide(&c, &[(0, hit), (1, touched), (2, wait)]),
            ServeDecision::Wait { .. }
        ));
        assert_eq!(
            edge_decide(&c, &[(0, hit), (1, touched), (2, None)]),
            ServeDecision::Miss(MissReason::Touched)
        );
        assert!(matches!(
            edge_decide(&c, &[(0, hit), (1, None), (2, None)]),
            ServeDecision::Miss(_)
        ));
    }

    #[test]
    fn edge_quorums() {
        let none = QuorumMutations::default();
        let old = cfg(1, &[1, 2, 3]);
        let new = cfg(2, &[1, 2, 4]);
        let lane = |lane, passes, target: u64, cfg_k: Option<u64>| LaneCheck {
            lane,
            passes,
            target: Some(Tick(target)),
            cfg_k: cfg_k.map(Tick),
        };
        // Initial configuration: a plain majority.
        assert!(edge_quorum_ok(
            &old,
            None,
            &[lane(1, true, 5, None), lane(3, true, 5, None)],
            none
        ));
        // {1, 2}: a majority of both.
        assert!(edge_quorum_ok(
            &new,
            Some(&old),
            &[lane(1, true, 5, None), lane(2, true, 5, None)],
            none
        ));
        // {2, 4}: only with CFG due at 2.
        assert!(!edge_quorum_ok(
            &new,
            Some(&old),
            &[lane(2, true, 5, Some(6)), lane(4, true, 5, Some(6))],
            none
        ));
        assert!(edge_quorum_ok(
            &new,
            Some(&old),
            &[lane(2, true, 6, Some(6)), lane(4, true, 6, Some(6))],
            none
        ));
        // A lane of the old configuration no longer in the new one does not count.
        assert!(!edge_quorum_ok(
            &new,
            Some(&old),
            &[lane(3, true, 9, Some(6)), lane(4, true, 9, Some(6))],
            none
        ));
    }

    #[test]
    fn membership_phases() {
        let m = Membership::initial(3);
        assert_eq!(m.gate_view(), GateView::Stable(cfg(1, &[0, 1, 2])));
        assert_eq!(m.begin_replace(0, 0), Err(ReplaceError::BadLane(0)));
        assert_eq!(m.begin_replace(5, 3), Err(ReplaceError::NotMember(5)));
        assert_eq!(m.begin_replace(2, 1), Err(ReplaceError::AlreadyMember(1)));
        assert_eq!(m.begin_replace(2, 16), Err(ReplaceError::BadLane(16)));
        let j = m.begin_replace(2, 3).unwrap();
        assert_eq!(
            (j.seq, j.phase, j.announced_version()),
            (2, Phase::Joint, 1)
        );
        assert_eq!(
            j.gate_view(),
            GateView::Joint {
                old: cfg(1, &[0, 1, 2]),
                new: cfg(2, &[0, 1, 3])
            }
        );
        assert_eq!(j.begin_replace(0, 4), Err(ReplaceError::InProgress));
        let c = j.advance();
        assert_eq!((c.seq, c.phase, c.announced_version()), (3, Phase::Cfg, 2));
        assert_eq!(c.gate_view(), j.gate_view());
        let s = c.advance();
        assert_eq!((s.seq, s.phase), (4, Phase::Stable));
        assert_eq!(s.gate_view(), GateView::Stable(cfg(2, &[0, 1, 3])));
        for p in [Phase::Stable, Phase::Joint, Phase::Cfg] {
            assert_eq!(Phase::parse(p.as_str()), Some(p));
        }
        assert_eq!(Phase::parse("other"), None);
    }

    #[test]
    fn coordinator_steps_in_order() {
        let mut c = Coordinator::replace(&Membership::initial(3), 2, 3).unwrap();
        let commit = |c: &Coordinator| match c.actions().as_slice() {
            [CoordAction::Commit(m)] => m.clone(),
            a => panic!("expected one commit, got {a:?}"),
        };
        assert_eq!(commit(&c).phase, Phase::Joint);
        // Out-of-order events change nothing.
        c.on(CoordEvent::CfgReleased(0));
        c.on(CoordEvent::Drained(0));
        assert_eq!(commit(&c).phase, Phase::Joint);
        c.on(CoordEvent::Committed);
        assert_eq!(c.actions(), vec![CoordAction::FenceViewsBefore(2)]);
        c.on(CoordEvent::Fenced);
        assert_eq!(c.drain_lanes(), vec![0, 1]);
        assert_eq!(
            c.actions(),
            vec![CoordAction::Drain(0), CoordAction::Drain(1)]
        );
        c.on(CoordEvent::Drained(1));
        assert_eq!(c.actions(), vec![CoordAction::Drain(0)]);
        c.on(CoordEvent::Drained(0));
        // Phase `cfg` is committed before any `CFG(V)`.
        assert_eq!(commit(&c).phase, Phase::Cfg);
        c.on(CoordEvent::Committed);
        assert_eq!(
            c.actions(),
            vec![
                CoordAction::RegisterCfg(0),
                CoordAction::RegisterCfg(1),
                CoordAction::RegisterCfg(3)
            ]
        );
        c.on(CoordEvent::CfgRegistered(0));
        c.on(CoordEvent::CfgRegistered(3));
        c.on(CoordEvent::CfgLost(3));
        assert!(c.actions().contains(&CoordAction::RegisterCfg(3)));
        assert!(c.actions().contains(&CoordAction::AwaitCfgRelease(0)));
        // A majority of `V−1` = two of {0, 1, 2}: the new lane does not count.
        c.on(CoordEvent::CfgRegistered(3));
        c.on(CoordEvent::CfgReleased(3));
        c.on(CoordEvent::CfgReleased(0));
        assert!(!matches!(c.actions().as_slice(), [CoordAction::Commit(_)]));
        c.on(CoordEvent::CfgRegistered(1));
        c.on(CoordEvent::CfgReleased(1));
        let m = commit(&c);
        assert_eq!((m.seq, m.phase), (4, Phase::Stable));
        c.on(CoordEvent::Committed);
        assert!(c.is_done() && c.actions().is_empty());
    }

    #[test]
    fn coordinator_resumes() {
        let m = Membership::initial(3);
        assert!(Coordinator::resume(&m).is_none());
        let j = m.begin_replace(1, 4).unwrap();
        let c = Coordinator::resume(&j).unwrap();
        assert_eq!(c.actions(), vec![CoordAction::FenceViewsBefore(2)]);
        let c = Coordinator::resume(&j.advance()).unwrap();
        assert_eq!(c.actions().len(), 3);
        assert!(
            c.actions()
                .iter()
                .all(|a| matches!(a, CoordAction::RegisterCfg(_)))
        );
    }

    #[test]
    fn edge_rule_during_membership_change() {
        let new = cfg(2, &[0, 1, 3]);
        let old = cfg(1, &[0, 1, 2]);
        let hit = Some(ServeDecision::Hit {
            recertify_to: Tick(5),
        });
        let lane = |l, d: Option<ServeDecision>, target: u64, k: Option<u64>| LaneOutcome {
            lane: l,
            decision: d,
            target: Some(Tick(target)),
            cfg_k: k.map(Tick),
        };
        // {0, 1}: a majority of both.
        let d = edge_decide_membership(
            &new,
            Some(&old),
            &[lane(0, hit, 9, None), lane(1, hit, 9, None)],
        );
        assert!(matches!(d, ServeDecision::Hit { .. }));
        // {0, 3}: CFG(V) must be due at lane 0.
        let not_due = [lane(0, hit, 9, Some(10)), lane(3, hit, 9, None)];
        assert!(!matches!(
            edge_decide_membership(&new, Some(&old), &not_due),
            ServeDecision::Hit { .. }
        ));
        let due = [lane(0, hit, 10, Some(10)), lane(3, hit, 9, None)];
        assert!(matches!(
            edge_decide_membership(&new, Some(&old), &due),
            ServeDecision::Hit { .. }
        ));
        // Lane 2 left: it never counts toward `V`.
        let gone = [lane(2, hit, 9, None), lane(3, hit, 9, None)];
        assert!(!matches!(
            edge_decide_membership(&new, Some(&old), &gone),
            ServeDecision::Hit { .. }
        ));
        // A lane whose notice is not known yet (no decision) does not count.
        let unknown = [lane(0, None, 9, None), lane(1, hit, 9, None)];
        assert!(!matches!(
            edge_decide_membership(&new, Some(&old), &unknown),
            ServeDecision::Hit { .. }
        ));
    }
}
