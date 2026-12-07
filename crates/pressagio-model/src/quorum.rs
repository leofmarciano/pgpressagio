//! Model of a quorum of announcers, with announcer replacement by joint quorum.
//!
//! Lanes `0, 1, 2` form configuration 1; lane `3` is the spare that replaces a member that
//! died or was cut from the Gates (a *zombie*: it keeps streaming to the Edge, but no Gate
//! registers there any more). Every lane is a full [`Sequencer`] of `pressagio-core`; the Edge
//! keeps one [`Edge`] core per lane (two-tick touch table, marks, time bound) and an entry keeps
//! one `Entry` (its `c`) per lane. The quorum rules are `pressagio_core::quorum`.
//!
//! Time: every lane's clock is the real time `now` (one lane's ping-based time bound is
//! checked by the main model); the Edge's bound of a lane is exact while it hears that lane,
//! and ages (fences) when it does not. One key (token `x`), one Gate, one Edge.
//!
//! Actions model what may interleave: registration per lane (a Gate may skip or delay a lane),
//! the release decision and the `COMMIT` becoming visible are separate steps (a `COMMIT`
//! decided under the old configuration may become visible during the replacement), the
//! coordinator's steps (joint view, drain of pending omens, `CFG`, switch to the new view),
//! faults (kill, cut), the Edge's per-lane delivery, fills (ticket per lane, then the
//! snapshot) and serves.

use pressagio_core::clock::{ClockReading, FixedClock};
use pressagio_core::edge::{Edge, EdgeConfig, Entry, FillTicket, ServeDecision};
use pressagio_core::frame::Frame;
use pressagio_core::quorum::{
    GateView, LaneCheck, LaneConfig, LaneId, QuorumMutations, edge_quorum_ok,
};
use pressagio_core::sequencer::{Sequencer, SequencerConfig};
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::ExactTouch;
use pressagio_core::types::{BackendId, ClassId, ClassSet, Epoch, Owner, RegId, Tick};
use stateright::{Checker, HasDiscoveries, Model, Property};

#[cfg(feature = "mutations")]
use crate::config::Mutation;

/// Number of lanes, including the spare.
pub const LANES: usize = 4;
/// The spare lane.
pub const SPARE: usize = 3;
/// The member that may fail and be replaced (by symmetry, any one of them).
pub const VICTIM: usize = 2;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct QuorumCfg {
    pub name: &'static str,
    pub tau: u64,
    pub step: u64,
    pub lead: u64,
    pub t_start: u64,
    pub t_max: u64,
    pub txns: usize,
    pub reads: u8,
    /// Fills the Edge may start.
    pub fills: u8,
    pub kills: u8,
    pub cuts: u8,
    /// A killed lane may come back as a new incarnation of the same lane.
    pub restarts: u8,
    /// The coordinator may replace a dead or cut member.
    pub replace: bool,
    /// The victim may be replaced while it is alive and reachable (an operator moves a
    /// healthy announcer); it keeps streaming after the change.
    pub replace_live: bool,
    /// Lane 0 (a member of `V−1 ∩ V`) may crash and come back in its lane at any moment,
    /// during the change too; its new incarnation announces `V` with `k = 0` once the drain of
    /// pending omens is complete (the implementation's startup notice, read before the first
    /// heartbeat).
    pub member_restarts: u8,
    /// Scenario restriction (mutation hunting): the lanes the Gate may register at.
    pub reg_lanes: Option<Vec<usize>>,
    /// Bound of the model: the Edge lags at most this many heartbeats behind any lane (time
    /// does not advance otherwise).
    pub max_lag: usize,
    #[cfg(feature = "mutations")]
    pub mutation: Option<Mutation>,
}

impl QuorumCfg {
    pub fn base() -> QuorumCfg {
        QuorumCfg {
            name: "quorum",
            tau: 4,
            step: 4,
            lead: 2,
            t_start: 8,
            t_max: 8 + 4 * 6,
            txns: 1,
            reads: 1,
            fills: 1,
            kills: 1,
            cuts: 1,
            restarts: 0,
            replace: true,
            replace_live: false,
            member_restarts: 0,
            max_lag: 2,
            reg_lanes: None,
            #[cfg(feature = "mutations")]
            mutation: None,
        }
    }

    /// Replacement of a zombie (cut) lane with lead 1 and an Edge that applies every lane
    /// before time advances: shorter traces of the same rules.
    pub fn small() -> QuorumCfg {
        QuorumCfg {
            name: "quorum_small",
            lead: 1,
            max_lag: 1,
            kills: 0,
            cuts: 1,
            t_max: 8 + 4 * 5,
            ..QuorumCfg::base()
        }
    }

    /// A live, reachable member is replaced (no fault).
    pub fn replace_live() -> QuorumCfg {
        QuorumCfg {
            name: "quorum_replace_live",
            kills: 0,
            cuts: 0,
            replace_live: true,
            ..QuorumCfg::small()
        }
    }

    /// The victim is a zombie (cut) and is replaced while lane 0 may crash and come
    /// back in its lane (before, during or after the change).
    pub fn replace_restart() -> QuorumCfg {
        QuorumCfg {
            name: "quorum_replace_restart",
            kills: 0,
            cuts: 1,
            member_restarts: 1,
            ..QuorumCfg::small()
        }
    }

    /// One lane dies and comes back (no membership change).
    pub fn restart() -> QuorumCfg {
        QuorumCfg {
            name: "quorum_restart",
            fills: 2,
            cuts: 0,
            replace: false,
            restarts: 1,
            ..QuorumCfg::base()
        }
    }

    #[cfg(feature = "mutations")]
    pub fn with_mutation(mut self, m: Mutation) -> Self {
        self.mutation = Some(m);
        self
    }

    #[cfg(feature = "mutations")]
    pub fn mutated(&self, m: Mutation) -> bool {
        self.mutation == Some(m)
    }

    fn qm(&self) -> QuorumMutations {
        QuorumMutations {
            gate_release_on_one: mutated!(self, QuorumGateReleaseOnOne),
            edge_serve_on_one: mutated!(self, QuorumEdgeServeOnOne),
            replace_without_joint: mutated!(self, QuorumReplaceWithoutJoint),
            edge_no_cfg_due: mutated!(self, QuorumEdgeNoCfgDue),
        }
    }
}

/// A frame of a lane's stream.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum QFrame {
    Core(Frame),
    /// Follows the `CFG` omen in the same lane (`k` is that omen's tick).
    Config {
        cfg: LaneConfig,
        k: Tick,
    },
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Lane {
    pub started: bool,
    pub alive: bool,
    /// Gates (and the coordinator) reach it.
    pub gate_link: bool,
    pub core: Sequencer,
    pub log: Vec<QFrame>,
    /// Incarnation (a restart is an epoch change, with its fence, inside the lane).
    pub inc: u8,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Txn {
    /// `(lane, omen, incarnation of the lane)`.
    pub regs: Vec<(usize, RegId, u8)>,
    pub released: Vec<usize>,
    /// Released by a majority: the `COMMIT` was forwarded (visibility is the next step).
    pub decided: bool,
    pub visible: bool,
    /// Its backend was terminated by a lane's epoch fence before the `COMMIT` was forwarded.
    pub aborted: bool,
    pub resolved: Vec<usize>,
    /// The view of the session when it registered first (used only by the mutation
    /// `QuorumNoViewFence`: the session never moves to a newer view).
    pub view: Option<GateView>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct EdgeLane {
    pub core: Edge<ExactTouch>,
    /// Incarnation of the lane this core follows.
    pub inc: u8,
    pub pos: usize,
    /// `(version, k)` of every `Config` frame applied.
    pub cfg_k: Vec<(u64, Tick)>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CachedEntry {
    pub per_lane: Vec<Option<Entry>>,
    pub value: u64,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Coord {
    Idle,
    /// The Gate is in the joint view; the drain waits for these omens.
    Joint {
        drain: Vec<(usize, RegId)>,
    },
    /// `CFG` registered at these lanes, released at those.
    Cfg {
        regs: Vec<(usize, RegId)>,
        released: Vec<usize>,
    },
    Done,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct QState {
    pub now: u64,
    pub lanes: Vec<Lane>,
    pub gate: GateView,
    pub txns: Vec<Txn>,
    /// Visible version of the key (each write adds one).
    pub db: u64,
    pub edge: Vec<EdgeLane>,
    /// Configurations the Edge applied, by version.
    pub configs: Vec<LaneConfig>,
    pub entry: Option<CachedEntry>,
    /// A fill in flight: tickets per lane, taken before the snapshot.
    pub fill: Option<Vec<Option<FillTicket>>>,
    pub reads_left: u8,
    pub fills_left: u8,
    /// `(value served, visible version at the serve, lanes of the quorum)`.
    pub served: Option<(u64, u64, Vec<usize>)>,
    pub kills_left: u8,
    pub cuts_left: u8,
    pub restarts_left: u8,
    pub member_restarts_left: u8,
    pub coord: Coord,
    pub new_cfg: Option<LaneConfig>,
    /// Coverage: a write became visible while the Gate was in the joint view.
    pub joint_commit: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum QAction {
    Advance,
    Register(usize, usize),
    Release(usize, usize),
    Decide(usize),
    Visible(usize),
    Resolve(usize, usize),
    Kill(usize),
    Cut(usize),
    Restart(usize),
    Resubscribe(usize),
    /// Lane `j` of `V−1 ∩ V` crashes and comes back in its lane (one step).
    RestartMember(usize),
    StartReplacement(usize),
    RegisterCfg(usize),
    CfgRelease(usize),
    FinishReplacement,
    Deliver(usize),
    FillStart,
    FillDone,
    Serve,
}

pub struct QuorumModel {
    pub cfg: QuorumCfg,
}

fn x() -> Token {
    Token::table(1)
}

fn clock(t: u64) -> FixedClock {
    FixedClock(ClockReading::raw(t))
}

fn initial() -> LaneConfig {
    LaneConfig::new(1, vec![0, 1, 2])
}

impl QuorumModel {
    pub fn new(cfg: QuorumCfg) -> QuorumModel {
        QuorumModel { cfg }
    }

    fn seq_cfg(&self) -> SequencerConfig {
        SequencerConfig {
            tau: self.cfg.tau,
            class_lead: vec![self.cfg.lead],
            t_exc: None,
            block_ahead: 4,
        }
    }

    fn edge_core(&self) -> Edge<ExactTouch> {
        let mut e = Edge::new(
            EdgeConfig {
                tau: self.cfg.tau,
                time: TimeConfig {
                    rho_num: 0,
                    rho_den: 1,
                    p_max: 2 * self.cfg.step,
                    boot_jump_max: 1_000_000,
                },
            },
            ExactTouch::new(),
        );
        e.subscribe(0, Epoch(1));
        e
    }

    fn init(&self) -> QState {
        let lanes = (0..LANES)
            .map(|i| Lane {
                started: i < SPARE,
                alive: i < SPARE,
                gate_link: true,
                core: Sequencer::new(self.seq_cfg(), Epoch(1), 0),
                log: Vec::new(),
                inc: 0,
            })
            .collect();
        let mut s = QState {
            now: self.cfg.t_start,
            lanes,
            gate: GateView::Stable(initial()),
            txns: (0..self.cfg.txns)
                .map(|_| Txn {
                    regs: vec![],
                    released: vec![],
                    decided: false,
                    visible: false,
                    aborted: false,
                    resolved: vec![],
                    view: None,
                })
                .collect(),
            db: 0,
            edge: (0..LANES)
                .map(|_| EdgeLane {
                    core: self.edge_core(),
                    inc: 0,
                    pos: 0,
                    cfg_k: vec![],
                })
                .collect(),
            configs: vec![initial()],
            entry: None,
            fill: None,
            reads_left: self.cfg.reads,
            fills_left: self.cfg.fills,
            served: None,
            kills_left: self.cfg.kills,
            cuts_left: self.cfg.cuts,
            restarts_left: self.cfg.restarts,
            member_restarts_left: self.cfg.member_restarts,
            coord: Coord::Idle,
            new_cfg: None,
            joint_commit: false,
        };
        self.on_instant(&mut s);
        s
    }

    /// Heartbeats of the live lanes, and the Edge's exact bound of every lane it hears.
    fn on_instant(&self, s: &mut QState) {
        let now = s.now;
        for l in s.lanes.iter_mut().filter(|l| l.alive) {
            let _ = l.core.heartbeat(&clock(now));
            l.log
                .extend(l.core.drain_frames().into_iter().map(QFrame::Core));
        }
        for (i, e) in s.edge.iter_mut().enumerate() {
            if s.lanes[i].alive && e.inc == s.lanes[i].inc {
                let t = e.core.time_mut();
                let n = t.start_ping(ClockReading::raw(now));
                t.on_pong_at(n, now, ClockReading::raw(now));
            }
        }
    }

    fn drain(l: &mut Lane) {
        l.log
            .extend(l.core.drain_frames().into_iter().map(QFrame::Core));
    }

    fn owner() -> Owner {
        Owner {
            gate: 0,
            backend: BackendId {
                pid: 1,
                backend_start: 0,
            },
        }
    }

    fn newest(s: &QState) -> &LaneConfig {
        s.configs.last().expect("initial configuration")
    }

    fn previous(s: &QState) -> Option<&LaneConfig> {
        let v = Self::newest(s).version;
        s.configs.iter().find(|c| c.version + 1 == v)
    }

    /// `CFG` at every reachable lane of the new configuration not registered yet.
    fn cfg_registrations(&self, s: &QState, done: &[(usize, RegId)], out: &mut Vec<QAction>) {
        let Some(new) = &s.new_cfg else { return };
        for j in new.members.iter().map(|m| *m as usize) {
            let l = &s.lanes[j];
            if l.alive && l.gate_link && !done.iter().any(|(r, _)| *r == j) {
                out.push(QAction::RegisterCfg(j));
            }
        }
    }

    /// The view a transaction registers and releases under: the Gate's (every session moves
    /// to the joint view before the drain's snapshot), or, mutated, the one it began in.
    fn txn_view(&self, s: &QState, tx: &Txn) -> GateView {
        match &tx.view {
            Some(v) if mutated!(self.cfg, QuorumNoViewFence) => v.clone(),
            _ => s.gate.clone(),
        }
    }

    /// The quorum the Edge would serve from now, if any.
    fn quorum(&self, s: &QState, e: &CachedEntry) -> Option<Vec<usize>> {
        let newest = Self::newest(s);
        let t0 = ClockReading::raw(s.now);
        let checks: Vec<LaneCheck> = (0..LANES)
            .map(|j| {
                let el = &s.edge[j];
                let passes = e.per_lane[j].as_ref().is_some_and(|en| {
                    matches!(el.core.check_serve(en, t0), ServeDecision::Hit { .. })
                });
                LaneCheck {
                    lane: j as LaneId,
                    passes,
                    target: el.core.target(t0).ok(),
                    cfg_k: el
                        .cfg_k
                        .iter()
                        .find(|(v, _)| *v == newest.version)
                        .map(|(_, k)| *k),
                }
            })
            .collect();
        if edge_quorum_ok(newest, Self::previous(s), &checks, self.cfg.qm()) {
            Some(
                checks
                    .iter()
                    .filter(|c| c.passes && newest.contains(c.lane))
                    .map(|c| c.lane as usize)
                    .collect(),
            )
        } else {
            None
        }
    }

    pub fn enabled(&self, s: &QState, out: &mut Vec<QAction>) {
        let c = &self.cfg;
        // Every read was served: nothing after it can change the outcome.
        if s.reads_left == 0 {
            return;
        }
        let lag_ok = (0..LANES).all(|j| {
            s.lanes[j].log[s.edge[j].pos.min(s.lanes[j].log.len())..]
                .iter()
                .filter(|f| matches!(f, QFrame::Core(Frame::Heartbeat { .. })))
                .count()
                < c.max_lag
        });
        if s.now + c.step <= c.t_max && lag_ok {
            out.push(QAction::Advance);
        }
        for (t, tx) in s.txns.iter().enumerate() {
            let view = self.txn_view(s, tx);
            if !tx.decided && !tx.aborted {
                for &j in &view.lanes() {
                    let j = j as usize;
                    let l = &s.lanes[j];
                    if l.alive
                        && l.gate_link
                        && c.reg_lanes.as_ref().is_none_or(|r| r.contains(&j))
                        && !tx.regs.iter().any(|(r, _, _)| *r == j)
                    {
                        out.push(QAction::Register(t, j));
                    }
                }
                for &(j, id, inc) in &tx.regs {
                    let l = &s.lanes[j];
                    if l.alive
                        && l.gate_link
                        && l.inc == inc
                        && !tx.released.contains(&j)
                        && l.core.is_releasable(&clock(s.now), id)
                    {
                        out.push(QAction::Release(t, j));
                    }
                }
                let rel: Vec<LaneId> = tx.released.iter().map(|j| *j as LaneId).collect();
                if view.release_ok(&rel, c.qm()) {
                    out.push(QAction::Decide(t));
                }
            } else {
                // The Gate stops waiting for registrations once a quorum answered and collects
                // the rest in the background: one may land after the decision (or the abort),
                // and is then resolved like the others.
                for &j in &view.lanes() {
                    let j = j as usize;
                    let l = &s.lanes[j];
                    if l.alive
                        && l.gate_link
                        && c.reg_lanes.as_ref().is_none_or(|r| r.contains(&j))
                        && !tx.regs.iter().any(|(r, _, _)| *r == j)
                    {
                        out.push(QAction::Register(t, j));
                    }
                }
            }
            if tx.decided && !tx.visible {
                out.push(QAction::Visible(t));
            } else if tx.decided || tx.aborted {
                for &(j, _, inc) in &tx.regs {
                    let l = &s.lanes[j];
                    if l.alive && l.gate_link && l.inc == inc && !tx.resolved.contains(&j) {
                        out.push(QAction::Resolve(t, j));
                    }
                }
            }
        }
        // Lanes 0, 1, 2 are symmetric (the model treats them alike, so permuting them maps
        // traces to traces): faults and the replacement concern lane 2 only.
        {
            let j = VICTIM;
            let l = &s.lanes[j];
            if s.kills_left > 0 && l.alive {
                out.push(QAction::Kill(j));
            }
            if s.cuts_left > 0 && l.alive && l.gate_link {
                out.push(QAction::Cut(j));
            }
            // A dead announcer comes back in its lane (standby takeover: epoch fence plus
            // lease wait).
            if s.restarts_left > 0 && !l.alive && s.coord == Coord::Idle {
                out.push(QAction::Restart(j));
            }
            if c.replace
                && s.coord == Coord::Idle
                && (!l.alive || !l.gate_link || c.replace_live)
                && initial().contains(j as LaneId)
            {
                out.push(QAction::StartReplacement(j));
            }
        }
        if s.member_restarts_left > 0 && s.lanes[0].alive {
            out.push(QAction::RestartMember(0));
        }
        match &s.coord {
            Coord::Joint { drain } => {
                let done = drain
                    .iter()
                    .all(|(j, id)| !s.lanes[*j].core.pending().contains_key(id));
                if done || mutated!(c, QuorumNoDrain) {
                    self.cfg_registrations(s, &[], out);
                }
            }
            Coord::Cfg { regs, released } => {
                self.cfg_registrations(s, regs, out);
                for &(j, id) in regs {
                    let l = &s.lanes[j];
                    if l.alive
                        && l.gate_link
                        && !released.contains(&j)
                        && l.core.is_releasable(&clock(s.now), id)
                    {
                        out.push(QAction::CfgRelease(j));
                    }
                }
                let rel: Vec<LaneId> = released.iter().map(|j| *j as LaneId).collect();
                if initial().is_majority(&rel)
                    || (mutated!(c, QuorumEarlyStable) && !regs.is_empty())
                {
                    out.push(QAction::FinishReplacement);
                }
            }
            Coord::Idle | Coord::Done => {}
        }
        for (j, e) in s.edge.iter().enumerate() {
            if e.inc != s.lanes[j].inc {
                out.push(QAction::Resubscribe(j));
            } else if s.lanes[j].started && e.pos < s.lanes[j].log.len() {
                out.push(QAction::Deliver(j));
            }
        }
        if s.reads_left > 0 {
            match &s.fill {
                // A fill that no quorum could ever certify is pointless (it is a miss).
                None if s.fills_left > 0
                    && s.edge
                        .iter()
                        .filter(|e| e.core.begin_fill().is_some())
                        .count()
                        >= 2 =>
                {
                    out.push(QAction::FillStart)
                }
                None => {}
                Some(_) => out.push(QAction::FillDone),
            }
            if let Some(e) = &s.entry
                && self.quorum(s, e).is_some()
            {
                out.push(QAction::Serve);
            }
        }
    }

    pub fn apply(&self, last: &QState, a: QAction) -> Option<QState> {
        let mut s = last.clone();
        s.served = None;
        let now = s.now;
        match a {
            QAction::Advance => {
                s.now += self.cfg.step;
                self.on_instant(&mut s);
            }
            QAction::Register(t, j) => {
                let l = &mut s.lanes[j];
                let (id, _) = l
                    .core
                    .register(
                        &clock(now),
                        ClassSet::single(ClassId(0)),
                        vec![x()],
                        Self::owner(),
                    )
                    .ok()?;
                Self::drain(l);
                let inc = l.inc;
                s.txns[t].regs.push((j, id, inc));
                if s.txns[t].view.is_none() {
                    s.txns[t].view = Some(s.gate.clone());
                }
            }
            QAction::Release(t, j) => {
                let id = s.txns[t].regs.iter().find(|(r, _, _)| *r == j)?.1;
                s.lanes[j].core.release_one(&clock(now), id);
                s.txns[t].released.push(j);
                s.txns[t].released.sort_unstable();
            }
            QAction::Decide(t) => s.txns[t].decided = true,
            QAction::Visible(t) => {
                s.txns[t].visible = true;
                s.db += 1;
                if matches!(s.gate, GateView::Joint { .. }) {
                    s.joint_commit = true;
                }
            }
            QAction::Resolve(t, j) => {
                let id = s.txns[t].regs.iter().find(|(r, _, _)| *r == j)?.1;
                s.lanes[j].core.resolve(id);
                s.txns[t].resolved.push(j);
            }
            QAction::Kill(j) => {
                s.lanes[j].alive = false;
                s.kills_left -= 1;
            }
            QAction::Cut(j) => {
                s.lanes[j].gate_link = false;
                s.cuts_left -= 1;
            }
            QAction::Restart(j) => {
                s.restarts_left -= 1;
                // Epoch fence inside the lane: the new epoch fences every backend that
                // registered at the old incarnation and waits until it is gone: a `COMMIT`
                // already forwarded has completed (visible), any other is never forwarded.
                if !mutated!(self.cfg, QuorumRestartNoFence) {
                    let mut became_visible = 0;
                    for tx in s.txns.iter_mut() {
                        if !tx
                            .regs
                            .iter()
                            .any(|(r, _, inc)| *r == j && *inc == s.lanes[j].inc)
                        {
                            continue;
                        }
                        if tx.decided && !tx.visible {
                            tx.visible = true;
                            became_visible += 1;
                        } else if !tx.decided {
                            tx.aborted = true;
                        }
                    }
                    s.db += became_visible;
                }
                // The new incarnation starts after the old lease surely lapsed; its stream is
                // new (Edges resubscribe).
                let l = &mut s.lanes[j];
                l.inc += 1;
                l.alive = true;
                l.gate_link = true;
                l.core = Sequencer::new(self.seq_cfg(), Epoch(1 + l.inc as u64), 0);
                l.log.clear();
                let _ = l.core.heartbeat(&clock(now));
                Self::drain(l);
            }
            QAction::RestartMember(j) => {
                s.member_restarts_left -= 1;
                // What the new incarnation reads before its first heartbeat: phase `cfg` (or
                // `stable`) is committed only after the drain is complete.
                let drain_done = match &s.coord {
                    Coord::Joint { drain } => drain
                        .iter()
                        .all(|(l, id)| !s.lanes[*l].core.pending().contains_key(id)),
                    Coord::Cfg { .. } | Coord::Done => true,
                    Coord::Idle => false,
                };
                let announce = s
                    .new_cfg
                    .clone()
                    .filter(|_| drain_done || mutated!(self.cfg, QuorumRestartEarlyCfg));
                // Epoch fence inside the lane (as `Restart`).
                let mut became_visible = 0;
                for tx in s.txns.iter_mut() {
                    if !tx
                        .regs
                        .iter()
                        .any(|(r, _, inc)| *r == j && *inc == s.lanes[j].inc)
                    {
                        continue;
                    }
                    if tx.decided && !tx.visible {
                        tx.visible = true;
                        became_visible += 1;
                    } else if !tx.decided {
                        tx.aborted = true;
                    }
                }
                s.db += became_visible;
                // The coordinator's `CFG` of the old incarnation is gone (unless released):
                // it registers again in the new one.
                if let Coord::Cfg { regs, released } = &mut s.coord
                    && !released.contains(&j)
                {
                    regs.retain(|(r, _)| *r != j);
                }
                let l = &mut s.lanes[j];
                l.inc += 1;
                l.alive = true;
                l.gate_link = true;
                l.core = Sequencer::new(self.seq_cfg(), Epoch(1 + l.inc as u64), 0);
                l.log.clear();
                if let Some(cfg) = announce {
                    l.log.push(QFrame::Config { cfg, k: Tick(0) });
                }
                let _ = l.core.heartbeat(&clock(now));
                Self::drain(l);
            }
            QAction::Resubscribe(j) => {
                let inc = s.lanes[j].inc;
                let e = &mut s.edge[j];
                e.core.subscribe(0, Epoch(1 + inc as u64));
                e.inc = inc;
                e.pos = 0;
                e.cfg_k.clear();
                let t = e.core.time_mut();
                let n = t.start_ping(ClockReading::raw(now));
                t.on_pong_at(n, now, ClockReading::raw(now));
            }
            QAction::StartReplacement(dead) => {
                let mut members: Vec<LaneId> = initial()
                    .members
                    .iter()
                    .copied()
                    .filter(|m| *m != dead as LaneId)
                    .collect();
                members.push(SPARE as LaneId);
                let new = LaneConfig::new(2, members);
                let spare = &mut s.lanes[SPARE];
                spare.started = true;
                spare.alive = true;
                let _ = spare.core.heartbeat(&clock(now));
                Self::drain(spare);
                let t = s.edge[SPARE].core.time_mut();
                let n = t.start_ping(ClockReading::raw(now));
                t.on_pong_at(n, now, ClockReading::raw(now));
                // Joint view (one Gate: its acknowledgement is this step) and the drain's
                // snapshot of pending omens.
                s.gate = GateView::Joint {
                    old: initial(),
                    new: new.clone(),
                };
                let mut drain = Vec::new();
                for j in 0..SPARE {
                    if new.contains(j as LaneId) {
                        for id in s.lanes[j].core.pending().keys() {
                            drain.push((j, *id));
                        }
                    }
                }
                s.coord = Coord::Joint { drain };
                s.new_cfg = Some(new);
            }
            QAction::RegisterCfg(j) => {
                // One lane at a time (the coordinator reaches them separately).
                let new = s.new_cfg.clone()?;
                let fp = if mutated!(self.cfg, QuorumCfgNoAll) {
                    vec![Token::table(99)]
                } else {
                    vec![Token::all()]
                };
                let l = &mut s.lanes[j];
                let (id, k) = l
                    .core
                    .register(&clock(now), ClassSet::single(ClassId(0)), fp, Self::owner())
                    .ok()?;
                Self::drain(l);
                l.log.push(QFrame::Config { cfg: new, k });
                match &mut s.coord {
                    Coord::Cfg { regs, .. } => regs.push((j, id)),
                    _ => {
                        s.coord = Coord::Cfg {
                            regs: vec![(j, id)],
                            released: vec![],
                        }
                    }
                }
            }
            QAction::CfgRelease(j) => {
                let Coord::Cfg { regs, released } = &mut s.coord else {
                    return None;
                };
                let id = regs.iter().find(|(r, _)| *r == j)?.1;
                s.lanes[j].core.release_one(&clock(now), id);
                // Nothing to commit: resolved at once.
                s.lanes[j].core.resolve(id);
                released.push(j);
                released.sort_unstable();
            }
            QAction::FinishReplacement => {
                s.gate = GateView::Stable(s.new_cfg.clone()?);
                s.coord = Coord::Done;
            }
            QAction::Deliver(j) => {
                // Up to and including the next heartbeat: every prefix the Edge can serve from
                // ends at a heartbeat (an omen applied without the following heartbeat only
                // makes the serving check stricter).
                loop {
                    let f = s.lanes[j].log[s.edge[j].pos].clone();
                    let el = &mut s.edge[j];
                    el.pos += 1;
                    let hb = matches!(f, QFrame::Core(Frame::Heartbeat { .. }));
                    match f {
                        QFrame::Core(f) => {
                            // A resync cannot happen here (no gaps, exact clocks).
                            el.core.on_frame(&f, ClockReading::raw(now)).ok()?;
                        }
                        QFrame::Config { cfg, k } => {
                            el.cfg_k.push((cfg.version, k));
                            if cfg.version > Self::newest(&s).version {
                                s.configs.push(cfg);
                            }
                        }
                    }
                    if hb || s.edge[j].pos == s.lanes[j].log.len() {
                        break;
                    }
                }
            }
            QAction::FillStart => {
                s.fills_left -= 1;
                s.fill = Some(s.edge.iter().map(|e| e.core.begin_fill()).collect());
            }
            QAction::FillDone => {
                // The snapshot is taken now, after every ticket (the database takes a read's
                // snapshot after receiving the query).
                let tickets = s.fill.take()?;
                let per_lane: Vec<Option<Entry>> = tickets
                    .into_iter()
                    .zip(s.edge.iter())
                    .map(|(t, e)| {
                        t.and_then(|t| {
                            e.core
                                .complete_fill(t, vec![x()], ClassSet::single(ClassId(0)))
                        })
                    })
                    .collect();
                s.entry = Some(CachedEntry {
                    per_lane,
                    value: s.db,
                });
            }
            QAction::Serve => {
                let e = s.entry.clone()?;
                let q = self.quorum(&s, &e)?;
                s.reads_left -= 1;
                s.served = Some((e.value, s.db, q));
            }
        }
        Some(s)
    }
}

/// Every read is current under the quorum rules: a value served is the visible one at the
/// serve (the serve is one step).
pub fn reads_are_current(_: &QuorumModel, s: &QState) -> bool {
    s.served.as_ref().is_none_or(|(v, db, _)| v == db)
}

impl Model for QuorumModel {
    type State = QState;
    type Action = QAction;

    fn init_states(&self) -> Vec<QState> {
        vec![self.init()]
    }

    fn actions(&self, s: &QState, out: &mut Vec<QAction>) {
        self.enabled(s, out)
    }

    fn next_state(&self, s: &QState, a: QAction) -> Option<QState> {
        self.apply(s, a)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("no stale read", reads_are_current),
            Property::sometimes("cover: quorum hit", |_, s: &QState| s.served.is_some()),
            Property::sometimes("cover: hit of a written value", |_, s: &QState| {
                s.served.as_ref().is_some_and(|(v, _, _)| *v > 0)
            }),
            Property::sometimes(
                "cover: hit with the new lane",
                |m: &QuorumModel, s: &QState| {
                    !m.cfg.replace
                        || s.served
                            .as_ref()
                            .is_some_and(|(_, _, q)| q.contains(&SPARE))
                },
            ),
            Property::sometimes(
                "cover: write visible in the joint view",
                |m: &QuorumModel, s: &QState| !m.cfg.replace || s.joint_commit,
            ),
            Property::sometimes("cover: replacement done", |m: &QuorumModel, s: &QState| {
                !m.cfg.replace || s.coord == Coord::Done
            }),
            Property::sometimes(
                "cover: hit with a member restarted in the change",
                |m: &QuorumModel, s: &QState| {
                    m.cfg.member_restarts == 0
                        || s.served.as_ref().is_some_and(|(_, _, q)| {
                            q.contains(&0) && q.contains(&SPARE) && s.lanes[0].inc > 0
                        })
                },
            ),
            Property::sometimes(
                "cover: hit with a restarted lane",
                |m: &QuorumModel, s: &QState| {
                    m.cfg.restarts == 0
                        || s.served
                            .as_ref()
                            .is_some_and(|(_, _, q)| q.contains(&VICTIM) && s.lanes[VICTIM].inc > 0)
                },
            ),
        ]
    }

    fn within_boundary(&self, _: &QState) -> bool {
        true
    }
}

/// Outcome of [`check_quorum`].
#[derive(Debug)]
pub struct QuorumReport {
    pub name: &'static str,
    pub unique_states: usize,
    pub states: usize,
    pub max_depth: usize,
    pub complete: bool,
    pub violations: Vec<(&'static str, String)>,
    pub uncovered: Vec<&'static str>,
}

impl std::fmt::Display for QuorumReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "[{}] unique states: {}, states: {}, max depth: {}, complete: {}",
            self.name, self.unique_states, self.states, self.max_depth, self.complete
        )?;
        for (p, t) in &self.violations {
            writeln!(f, "  VIOLATED: {p}\n{t}")?;
        }
        for p in &self.uncovered {
            writeln!(f, "  not covered: {p}")?;
        }
        Ok(())
    }
}

/// Explore the quorum model: DFS (low memory) for a full check, BFS (shortest trace) when
/// looking for a violation of `stop_on`.
pub fn check_quorum(
    cfg: QuorumCfg,
    max_states: Option<usize>,
    stop_on: Option<&'static str>,
) -> QuorumReport {
    check_quorum_with(cfg, max_states, stop_on, false)
}

/// As [`check_quorum`]; `deep`: look for `stop_on` depth-first (low memory, longer traces).
pub fn check_quorum_with(
    cfg: QuorumCfg,
    max_states: Option<usize>,
    stop_on: Option<&'static str>,
    deep: bool,
) -> QuorumReport {
    let name = cfg.name;
    let model = QuorumModel::new(cfg);
    let props = model.properties();
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    let mut b = model.checker().threads(threads);
    if let Some(n) = max_states {
        b = b.target_state_count(n);
    }
    if let Some(p) = stop_on {
        b = b.finish_when(HasDiscoveries::AnyOf([p].into_iter().collect()));
    }
    let checker: Box<dyn Checker<QuorumModel>> = if stop_on.is_some() && !deep {
        Box::new(b.spawn_bfs().join())
    } else {
        Box::new(b.spawn_dfs().join())
    };
    let mut violations = Vec::new();
    let mut uncovered = Vec::new();
    for p in &props {
        let d = checker.discovery(p.name);
        if p.expectation.discovery_is_failure() {
            if let Some(path) = d {
                let mut t = String::new();
                for (st, act) in path.into_vec() {
                    match act {
                        Some(a) => t.push_str(&format!("  now={:>3}  {a:?}\n", st.now)),
                        None => t.push_str(&format!(
                            "  final now={} db={} gate={:?} coord={:?} configs={:?} served={:?}\n",
                            st.now, st.db, st.gate, st.coord, st.configs, st.served
                        )),
                    }
                }
                violations.push((p.name, t));
            }
        } else if d.is_none() {
            uncovered.push(p.name);
        }
    }
    QuorumReport {
        name,
        unique_states: checker.unique_state_count(),
        states: checker.state_count(),
        max_depth: checker.max_depth(),
        complete: max_states.is_none_or(|n| checker.state_count() < n) && stop_on.is_none(),
        violations,
        uncovered,
    }
}
