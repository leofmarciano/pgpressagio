//! The explicit-time model: one Sequencer (or two, for a Sequencer change), Gates, a database
//! with backends and session locks, Edges with caches. Every protocol decision is delegated to
//! `pressagio-core`; this file only schedules events and simulates the environment
//! (network delays and loss, PostgreSQL visibility and termination, clocks).

use pressagio_core::clock::{ClockReading, FixedClock};
use pressagio_core::edge::{Certify, DraftDecision, Edge, EdgeConfig, ServeDecision};
use pressagio_core::fence::{FENCE_PLAN, FenceStep};
use pressagio_core::frame::Frame;
use pressagio_core::sequencer::{Sequencer, SequencerConfig};
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::{ExactTouch, MaxSketch};
use pressagio_core::wall::{FixedWall, WallConfig, WallReading};
use pressagio_core::{BackendId, ClassId, ClassSet, Epoch, Owner, RegId, Tick};

use crate::config::{ClockMode, ModelCfg};
use crate::state::*;

/// Logical id of the single modelled table.
pub const ROOT: u32 = 1;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Action {
    /// Real time advances by `step`; Edge clocks advance by the given amounts.
    Advance(Vec<u64>),
    SeqRelease(usize),
    GateExec(usize, TxnKind),
    /// Classification error: a write of key 0 classified as a pure read, forwarded without
    /// seal, registration or arm.
    GateExecMisclassified(usize),
    GateRegister(usize),
    GateRegisterAppend(usize),
    /// First touch: register the footprint of the first write statement.
    /// Early omen of the Gate's transaction: the first statement's footprint (`0`), or, in a
    /// predicted announcement, the keys of the mask (bit `k` = key `k`).
    GateAnnounce(usize, u8),
    /// First touch: the rest of the transaction's statements run (then the seal).
    GateExecRest(usize),
    GateForward(usize),
    GateAck(usize),
    GateAbort(usize),
    GateBecomeZombie(usize),
    /// The Gate closes an idle backend (pool recycling); it will open a new one with the
    /// session-open sequence.
    GateRecycle(usize),
    GateOpenStepA(usize),
    GateOpenStepB(usize),
    GateAdoptEpoch(usize),
    DbRecvCommit(usize),
    DbVisible(usize),
    DbBackendExit(usize),
    SeqTerminateZombieBackend(usize),
    SeqResolveGoneBackend(usize),
    EpochBegin,
    FenceStep,
    FenceDone,
    FenceReleaseExclusive,
    LeadChange(u64),
    EdgeJoin(usize),
    EdgeDeliver(usize),
    EdgeLose(usize),
    EdgeDisconnect(usize),
    /// Atomic ping: sent at the current local instant and answered with `G = g(now)` (the
    /// tightest bound; a later answer only adds slack).
    EdgePing(usize),
    EdgeRequest(usize, u8),
    EdgeServe(usize),
    EdgeFillSend(usize),
    /// Refresh-ahead: start a refill of the cached entry of a query (no client waiting).
    EdgeRefresh(usize, u8),
    DbFillSnapshot(usize),
    EdgeFillRecv(usize),
    /// Draft: answer the pending request from the cache before `closed` reaches the target
    /// (serving conditions 1 and 3 hold).
    EdgeDraft(usize),
    /// Verify the Edge's drafts at the certifier (the last Edge), atomically at its clock.
    EdgeVerify(usize),
}

impl Action {
    /// Actions an Edge performs or that only serve an Edge (excluded when checking that the
    /// writer does not depend on Edges).
    pub fn is_edge_action(&self) -> bool {
        matches!(
            self,
            Action::EdgeJoin(_)
                | Action::EdgeDeliver(_)
                | Action::EdgeLose(_)
                | Action::EdgeDisconnect(_)
                | Action::EdgePing(_)
                | Action::EdgeRequest(..)
                | Action::EdgeServe(_)
                | Action::EdgeFillSend(_)
                | Action::EdgeRefresh(..)
                | Action::DbFillSnapshot(_)
                | Action::EdgeFillRecv(_)
                | Action::EdgeDraft(_)
                | Action::EdgeVerify(_)
        )
    }
}

#[derive(Clone, Debug)]
pub struct PressagioModel {
    pub cfg: ModelCfg,
}

fn clock_at(g: u64) -> FixedClock {
    FixedClock(ClockReading::raw(g))
}

impl PressagioModel {
    pub fn new(cfg: ModelCfg) -> Self {
        PressagioModel { cfg }
    }

    pub fn lead_bound(&self) -> u64 {
        self.cfg
            .lead_options
            .iter()
            .copied()
            .chain([self.cfg.lead])
            .chain(self.cfg.class_leads.iter().copied())
            .max()
            .unwrap_or(0)
    }

    fn class_leads(&self) -> Vec<u64> {
        if self.cfg.class_leads.is_empty() {
            vec![self.cfg.lead]
        } else {
            self.cfg.class_leads.clone()
        }
    }

    fn seq_cfg(&self) -> SequencerConfig {
        SequencerConfig {
            tau: self.cfg.tau,
            class_lead: self.class_leads(),
            t_exc: if mutated!(self.cfg, NoExceptions) {
                None
            } else {
                self.cfg.t_exc
            },
            block_ahead: self.cfg.block_ahead,
        }
    }

    /// Root table of key `k` (one table per class).
    pub fn root_of(&self, k: usize) -> u32 {
        ROOT + self.cfg.class_of_key(k) as u32
    }

    /// The true classes of a footprint: the class of each table it writes (the Gate's map).
    pub fn true_classes(&self, fp: &[Token]) -> ClassSet {
        if fp.contains(&Token::all()) {
            return ClassSet::first(self.class_leads().len());
        }
        let mut set = ClassSet::EMPTY;
        for k in 0..self.cfg.n_keys {
            if fp.contains(&Token::table(self.root_of(k))) {
                set.insert(ClassId(self.cfg.class_of_key(k)));
            }
        }
        if set.is_empty() {
            set.insert(ClassId(0));
        }
        set
    }

    /// The classes the Gate registers (mutation: only the smallest-lead one).
    fn registered_classes(&self, fp: &[Token], s: &State, si: usize) -> ClassSet {
        let set = self.true_classes(fp);
        if mutated!(self.cfg, FpClassMinLead) {
            let core = &s.seqs[si].core;
            let c = set
                .iter()
                .min_by_key(|c| core.class_lead(*c))
                .expect("non-empty");
            return ClassSet::single(c);
        }
        set
    }

    fn new_seq(&self, epoch: Epoch, now: u64) -> SeqInst {
        #[allow(unused_mut)]
        let mut core = Sequencer::new(self.seq_cfg(), epoch, 0);
        #[cfg(feature = "mutations")]
        {
            core.mutations.literal_horizon = mutated!(self.cfg, LiteralHorizon);
            core.mutations.horizon_ignores_blocks = mutated!(self.cfg, HorizonIgnoresBlocks);
            core.mutations.wall_ignore_error = mutated!(self.cfg, WallIgnoreErrorBound);
        }
        if let Some(l) = self.cfg.lease {
            core.set_lease(Some(now + l));
        }
        SeqInst {
            core,
            log: Vec::new(),
            seg_max_k: None,
            max_applied: None,
            #[cfg(feature = "mutations")]
            split: None,
        }
    }

    pub fn new_edge(&self, i: usize) -> EdgeM {
        let touch = match self.cfg.sketch_slots {
            Some(m) => TouchM::Sketch(MaxSketch::new(m, 2, Tick(0))),
            None => TouchM::Exact(ExactTouch::new()),
        };
        #[allow(unused_mut)]
        let mut core = Edge::new(
            EdgeConfig {
                tau: self.cfg.tau,
                time: TimeConfig {
                    rho_num: self.cfg.rho_num,
                    rho_den: self.cfg.rho_den,
                    p_max: self.cfg.p_max,
                    boot_jump_max: 0,
                },
            },
            touch,
        );
        #[cfg(feature = "mutations")]
        {
            core.mutations.skip_join_floor = mutated!(self.cfg, NoJoinFloor);
            core.mutations.literal_reset_fills = mutated!(self.cfg, LiteralResetFills);
            core.mutations.exc_no_block = mutated!(self.cfg, ExcNoBlock);
            core.mutations.two_tick_ignore_second = mutated!(self.cfg, TwoTickIgnoreSecond);
            core.mutations.max_class_closed = mutated!(self.cfg, EdgeMaxClassClosed);
            core.mutations.wall_ignore_error = mutated!(self.cfg, WallIgnoreErrorBound);
        }
        EdgeM {
            core,
            joined: None,
            pos: 0,
            skipped_epoch: false,
            pre_hb_max_k: None,
            clock: 1000 + 100 * i as u64,
            last_ping: None,
            reads_left: self.cfg.reads_per_edge,
            refreshes_left: self.cfg.refreshes_per_edge,
            last_t0: None,
            losses_left: self.cfg.losses_per_edge,
            joins_left: self.cfg.joins_per_edge,
            req: None,
            cache: vec![None; self.n_queries()],
            fill: None,
            last_served: None,
            hits: 0,
            resyncs: 0,
            drafts: Vec::new(),
            effect: None,
            verified: 0,
        }
    }

    pub fn n_queries(&self) -> usize {
        self.cfg.n_keys + usize::from(self.cfg.table_query)
    }

    /// Tokens `T(q)` of query `q`.
    pub fn query_tokens(&self, q: u8) -> Vec<Token> {
        if (q as usize) < self.cfg.n_keys {
            vec![Token::pk(self.root_of(q as usize), &q.to_string())]
        } else {
            vec![Token::table(ROOT)]
        }
    }

    /// Classes of the tables query `q` reads.
    pub fn query_classes(&self, q: u8) -> ClassSet {
        if (q as usize) < self.cfg.n_keys {
            ClassSet::single(ClassId(self.cfg.class_of_key(q as usize)))
        } else {
            ClassSet::single(ClassId(0))
        }
    }

    /// `q(state)`.
    pub fn query(&self, q: u8, versions: &[u8]) -> Vec<u8> {
        if (q as usize) < self.cfg.n_keys {
            vec![versions[q as usize]]
        } else {
            versions.to_vec()
        }
    }

    /// Footprint emitted by the triggers: `{TABLE(R), PK(R, key)}` per key written, or
    /// `{ALL}` for DDL.
    pub fn footprint(&self, kind: TxnKind) -> Vec<Token> {
        let key = |k: usize| {
            let r = self.root_of(k);
            [Token::table(r), Token::pk(r, &k.to_string())]
        };
        let mut fp = match kind {
            TxnKind::Key(k) => key(k as usize).to_vec(),
            TxnKind::Pair => [key(0), key(1)].concat(),
            TxnKind::Ddl => vec![Token::all()],
        };
        fp.sort_unstable();
        fp.dedup();
        fp
    }

    fn fence_plan(&self) -> Vec<FenceStep> {
        if mutated!(self.cfg, FenceNoWait) {
            vec![FenceStep::CommitEpoch, FenceStep::TerminateHolders]
        } else if mutated!(self.cfg, FenceEpochLast) {
            vec![
                FenceStep::TerminateHolders,
                FenceStep::AcquireExclusive,
                FenceStep::CommitEpoch,
            ]
        } else {
            FENCE_PLAN.to_vec()
        }
    }

    fn edge_rate_options(&self, e: usize) -> Vec<u64> {
        if e == 0 && mutated!(self.cfg, ClockRateViolation) {
            return vec![2];
        }
        match &self.cfg.clock {
            ClockMode::Fixed(r) => vec![r[e % r.len()]],
            ClockMode::Nondet(set) => set.clone(),
        }
    }

    /// Index of the newest Sequencer instance.
    fn newest(s: &State) -> usize {
        s.seqs.len() - 1
    }

    /// Sequencer an Edge talks to (pings, joins).
    fn edge_seq(s: &State, e: usize) -> usize {
        s.edges[e].joined.unwrap_or(Self::newest(s))
    }

    fn lease_ok(&self, s: &State, i: usize) -> bool {
        s.seqs[i].core.lease_until().is_none_or(|l| s.now <= l)
    }

    fn established(s: &State, g: usize) -> Option<usize> {
        let gm = &s.gates[g];
        let b = gm.backend?;
        let be = &s.db.backends[b];
        (gm.setup_locked && gm.setup_checked && be.alive && !be.dying).then_some(b)
    }

    /// Append the frames the Sequencer produced to its stream, and check the properties that
    /// are about the emitted frames themselves (the exception oracle and the applied-through lemma) at their emission: the stream keeps only
    /// what Edges can still read (`docs/PROOFS.md`, "Reductions").
    fn drain_with(s: &mut State, i: usize, t_exc: Option<u64>, tau: u64) {
        let frames = s.seqs[i].core.drain_frames();
        for f in frames {
            let seg_max_k = s.seqs[i].seg_max_k;
            match &f {
                Frame::NewEpoch { .. } => s.seqs[i].seg_max_k = None,
                Frame::Omen { k, .. } => {
                    s.seqs[i].seg_max_k = Some(seg_max_k.map_or(*k, |m| m.max(*k)));
                }
                Frame::Heartbeat {
                    closed,
                    applied_through: a,
                    ..
                } => {
                    let a = *a;
                    let epoch = s.seqs[i].core.epoch();
                    let pending = s.seqs[i].core.pending();
                    // Exception oracle, independent of the Sequencer's exception bookkeeping:
                    // `min(closed, k - 1)` over the omens pending and not yet stuck
                    // (`g < k·τ + t_exc`); `applied_through` must reach it.
                    if let Some(t_exc) = t_exc {
                        let floor = pending
                            .values()
                            .filter(|p| s.now < p.k.start(tau) + t_exc)
                            .map(|p| Tick(p.k.0 - 1))
                            .fold(*closed, Tick::min);
                        if a < floor {
                            s.violated.exception_oracle = true;
                        }
                    }
                    // Omens pending and stuck: `applied_through` does not cover them (their
                    // tokens are blocked instead).
                    let stuck: Vec<RegId> = match t_exc {
                        Some(t_exc) => pending
                            .iter()
                            .filter(|(_, p)| s.now >= p.k.start(tau) + t_exc)
                            .map(|(id, _)| *id)
                            .collect(),
                        None => Vec::new(),
                    };
                    // Applied-through lemma: this heartbeat covers every omen of this instance and epoch with
                    // `k <= applied_through` that is not stuck; such a transaction must already
                    // be visible.
                    for t in s.txns.iter_mut() {
                        if t.visible.is_none()
                            && t.epoch == epoch
                            && t.early
                                .into_iter()
                                .chain(t.reg)
                                .any(|(tsi, id, k)| tsi == i && k <= a && !stuck.contains(&id))
                        {
                            t.applied_covered = true;
                        }
                    }
                    // Coverage: `applied_through` passed a pending (excepted) omen.
                    if s.txns.iter().any(|t| {
                        t.reg.is_some_and(|(tsi, id, k)| {
                            tsi == i && k <= a && pending.contains_key(&id)
                        })
                    }) {
                        s.just_aw_passed_stuck = true;
                    }
                    let inst = &mut s.seqs[i];
                    inst.max_applied = match inst.max_applied {
                        Some((e, m)) if e == epoch => Some((e, m.max(a))),
                        _ => Some((epoch, a)),
                    };
                }
                _ => {}
            }
            s.seqs[i].log.push(LogEntry {
                frame: f,
                seg_max_k,
            });
        }
    }

    /// The applied-through lemma for a heartbeat emitted *before* an omen of transaction `t` (registered at instance
    /// `si` with tick `k`): it must not cover the omen either.
    fn applied_at_registration(s: &mut State, t: usize, si: usize, k: Tick) {
        let epoch = s.seqs[si].core.epoch();
        if s.seqs[si]
            .max_applied
            .is_some_and(|(e, a)| e == epoch && k <= a)
        {
            s.txns[t].applied_covered = true;
        }
    }

    fn drain(&self, s: &mut State, i: usize) {
        Self::drain_with(s, i, self.cfg.t_exc, self.cfg.tau);
    }

    /// Whether the stream prefix no Edge can read is dropped. Off only under the mutation whose
    /// Relay answers pings from the frames an Edge already passed (it reads that prefix).
    fn trims_logs(&self) -> bool {
        !mutated!(self.cfg, RelayPongForwardedG)
    }

    /// State reductions applied after every transition (`docs/PROOFS.md`, "Reductions"): drop
    /// the stream prefix no Edge can read any more, the transaction records and dead backends
    /// nothing refers to any more, and number the remaining ones canonically. None of them
    /// changes an enabled action or a property.
    pub(crate) fn canonicalize(&self, s: &mut State) {
        if self.trims_logs() {
            Self::trim_logs(s);
        }
        Self::gc_txns(s);
        Self::gc_backends(s);
        Self::renumber_streams(s);
    }

    /// Name the pending omens of each Sequencer instance `0, 1, …` (a registration whose omen
    /// is no longer pending keeps a name no omen will ever get) and shift the sequence numbers
    /// of each stream so that the oldest one still needed is 0. Neither ids nor sequence
    /// numbers carry anything but identity and gaplessness, and Edges ignore frame ids.
    fn renumber_streams(s: &mut State) {
        const GONE: RegId = RegId(u64::MAX);
        for i in 0..s.seqs.len() {
            #[cfg(feature = "mutations")]
            if s.seqs[i].split.is_some() {
                continue; // keep the numbering stable while a split registration is pending
            }
            let map = s.seqs[i].core.renumber_ids();
            let rename = |id: &mut RegId| {
                if let Some(map) = &map {
                    *id = map.get(id).copied().unwrap_or(GONE);
                }
            };
            for t in s.txns.iter_mut() {
                for (tsi, id, _) in t.early.iter_mut().chain(t.reg.iter_mut()) {
                    if *tsi == i {
                        rename(id);
                    }
                }
            }
            let shift = s
                .edges
                .iter()
                .filter(|e| e.joined == Some(i))
                .filter_map(|e| e.core.expected_seq())
                .chain([s.seqs[i]
                    .log
                    .first()
                    .map_or(s.seqs[i].core.next_seq(), |le| le.frame.seq())])
                .min()
                .unwrap_or(0);
            if map.is_none() && shift == 0 {
                continue;
            }
            for le in s.seqs[i].log.iter_mut() {
                match &mut le.frame {
                    Frame::Omen { seq, id, .. }
                    | Frame::Exception { seq, id, .. }
                    | Frame::Resolved { seq, id } => {
                        *seq -= shift;
                        rename(id);
                    }
                    Frame::Heartbeat { seq, .. }
                    | Frame::NewEpoch { seq, .. }
                    | Frame::Config { seq, .. } => *seq -= shift,
                }
            }
            if shift > 0 {
                s.seqs[i].core.shift_seq(shift);
                for e in s.edges.iter_mut().filter(|e| e.joined == Some(i)) {
                    e.core.shift_seq(shift);
                }
            }
        }
    }

    /// Symmetry reduction (`docs/PROOFS.md`, "Reductions"): Gates `1..n` are interchangeable
    /// (only Gate 0 is special: it stays with the deposed Sequencer), so a state and the same
    /// state with those Gates renamed have the same futures and the same properties. The
    /// representative sorts them by everything attached to each (its state, its transaction,
    /// its backend, its pending omens) and renames Gates, backends and transactions to match.
    pub fn gate_representative(s: &State) -> State {
        let mut r = s.clone();
        let n = r.gates.len();
        #[cfg(feature = "mutations")]
        if r.seqs.iter().any(|x| x.split.is_some()) {
            return r; // a split registration carries an owner that cannot be renamed
        }
        if n < 3 {
            return r;
        }
        let key = |g: usize| {
            let gm = &s.gates[g];
            let backend = |b: usize| {
                let be = &s.db.backends[b];
                (
                    be.epoch,
                    be.alive,
                    be.holds_shared,
                    be.dying,
                    be.commit.map(|c| c.1),
                )
            };
            let txn = gm.txn.as_ref().map(|t| {
                let rec = &s.txns[t.txn];
                (
                    t.phase,
                    t.early_released,
                    t.main_released,
                    rec.epoch,
                    rec.kind,
                    rec.reg,
                    rec.early,
                    rec.visible,
                    rec.applied_covered,
                    rec.armed,
                )
            });
            let mut omens: Vec<_> = s
                .seqs
                .iter()
                .enumerate()
                .flat_map(|(si, x)| {
                    x.core
                        .pending()
                        .iter()
                        .filter(|(_, p)| p.owner.gate == g as u32)
                        .map(move |(id, p)| {
                            (si, *id, p.k, p.released, p.block, p.owner.backend.pid)
                        })
                })
                .map(|(si, id, k, rel, block, b)| (si, id, k, rel, block, backend(b as usize)))
                .collect();
            omens.sort();
            (
                gm.epoch,
                gm.seq,
                gm.connected,
                gm.txns_left,
                gm.reopens_left,
                gm.setup_locked,
                gm.setup_checked,
                txn,
                gm.backend.map(backend),
                omens,
            )
        };
        let mut order: Vec<usize> = (1..n).collect();
        order.sort_by_cached_key(|g| key(*g));
        order.insert(0, 0);
        if order.iter().copied().eq(0..n) {
            return r;
        }
        let mut inv = vec![0; n];
        for (new, old) in order.iter().enumerate() {
            inv[*old] = new;
        }
        r.gates = order.iter().map(|g| s.gates[*g].clone()).collect();
        for t in r.txns.iter_mut() {
            t.gate = inv[t.gate];
        }
        for b in r.db.backends.iter_mut() {
            b.gate = inv[b.gate];
        }
        for inst in r.seqs.iter_mut() {
            inst.core.remap_owners(|o| Owner {
                gate: inv[o.gate as usize] as u32,
                ..o
            });
        }
        Self::gc_txns(&mut r);
        Self::gc_backends(&mut r);
        r
    }

    /// Drop, per Sequencer instance, the frames every Edge following it has passed (all of them
    /// when no Edge follows it: a joining Edge starts at the end of the stream), and rebase the
    /// Edges' positions. An Edge that follows nothing keeps no position.
    fn trim_logs(s: &mut State) {
        for i in 0..s.seqs.len() {
            let cut = s
                .edges
                .iter()
                .filter(|e| e.joined == Some(i))
                .map(|e| e.pos)
                .min()
                .unwrap_or(s.seqs[i].log.len());
            if cut > 0 {
                s.seqs[i].log.drain(..cut);
                for e in s.edges.iter_mut().filter(|e| e.joined == Some(i)) {
                    e.pos -= cut;
                }
            }
        }
        for e in s.edges.iter_mut().filter(|e| e.joined.is_none()) {
            e.pos = 0;
            e.skipped_epoch = false;
        }
    }

    /// Keep only the transaction records a Gate or a backend still refers to (a finished
    /// transaction can no longer become visible, and the properties about visible ones are
    /// checked when they become visible), ordered by Gate.
    fn gc_txns(s: &mut State) {
        let n = s.txns.len();
        let mut live = vec![false; n];
        for g in &s.gates {
            if let Some(t) = &g.txn {
                live[t.txn] = true;
            }
        }
        for b in &s.db.backends {
            if let Some((t, _)) = b.commit {
                live[t] = true;
            }
        }
        if let Some(t) = s.just_visible {
            live[t] = true;
        }
        let mut order: Vec<usize> = (0..n).filter(|t| live[*t]).collect();
        order.sort_by_key(|t| (s.txns[*t].gate, *t));
        if order.iter().copied().eq(0..n) {
            return;
        }
        let mut map = vec![usize::MAX; n];
        for (new, old) in order.iter().enumerate() {
            map[*old] = new;
        }
        let mut old: Vec<Option<TxnRec>> =
            std::mem::take(&mut s.txns).into_iter().map(Some).collect();
        s.txns = order
            .iter()
            .map(|t| old[*t].take().expect("live"))
            .collect();
        for g in s.gates.iter_mut() {
            if let Some(t) = &mut g.txn {
                t.txn = map[t.txn];
            }
        }
        for b in s.db.backends.iter_mut() {
            if let Some((t, _)) = &mut b.commit {
                *t = map[*t];
            }
        }
        if let Some(t) = &mut s.just_visible {
            *t = map[*t];
        }
    }

    /// Drop the backends that are gone, have no `COMMIT` in flight and that neither a Gate nor
    /// a pending omen refers to; number the others by Gate (backend ids are only compared).
    fn gc_backends(s: &mut State) {
        #[cfg(feature = "mutations")]
        if s.seqs.iter().any(|x| x.split.is_some()) {
            return; // a split registration carries an owner the Sequencer does not expose
        }
        let n = s.db.backends.len();
        let mut keep: Vec<bool> =
            s.db.backends
                .iter()
                .map(|b| b.alive || b.commit.is_some())
                .collect();
        for g in &s.gates {
            if let Some(b) = g.backend {
                keep[b] = true;
            }
        }
        for inst in &s.seqs {
            for p in inst.core.pending().values() {
                keep[p.owner.backend.pid as usize] = true;
            }
        }
        let mut order: Vec<usize> = (0..n).filter(|b| keep[*b]).collect();
        order.sort_by_key(|b| (s.db.backends[*b].gate, *b));
        if order.iter().copied().eq(0..n) {
            return;
        }
        let mut map = vec![usize::MAX; n];
        for (new, old) in order.iter().enumerate() {
            map[*old] = new;
        }
        s.db.backends = order.iter().map(|b| s.db.backends[*b].clone()).collect();
        for g in s.gates.iter_mut() {
            if let Some(b) = &mut g.backend {
                *b = map[*b];
            }
        }
        for inst in s.seqs.iter_mut() {
            inst.core
                .remap_owners(|o| Self::owner(o.gate as usize, map[o.backend.pid as usize]));
        }
    }

    /// Apply one frame at the Edge (a failure resets it), plus the model's bookkeeping of the
    /// Edge's view.
    fn deliver_one(em: &mut EdgeM, pos: usize, entry: &LogEntry, track_resync: bool) {
        match em.core.on_frame(&entry.frame, ClockReading::raw(em.clock)) {
            Ok(()) => {
                match &entry.frame {
                    Frame::Heartbeat { .. } if em.pre_hb_max_k.is_none() => {
                        em.pre_hb_max_k = Some(entry.seg_max_k);
                    }
                    Frame::NewEpoch { .. } => {
                        // A new view starts after this frame.
                        em.skipped_epoch = false;
                        em.pre_hb_max_k = None;
                        Self::clear_cache(em);
                    }
                    _ => {}
                }
                em.pos = pos + 1;
            }
            Err(_) => {
                em.joined = None;
                em.pre_hb_max_k = None;
                // Only the "hit after resync" coverage (configurations with losses) needs it.
                if track_resync {
                    em.resyncs = 1;
                }
                Self::clear_cache(em);
            }
        }
    }

    fn clear_cache(e: &mut EdgeM) {
        e.cache.iter_mut().for_each(|c| *c = None);
    }

    fn owner(g: usize, b: usize) -> Owner {
        Owner {
            gate: g as u32,
            backend: BackendId {
                pid: b as u32,
                backend_start: b as u64,
            },
        }
    }

    /// Registrations of a transaction (first-touch omen, commit-time omen) with whether the
    /// Gate received their `RELEASE`.
    fn regs(s: &State, g: usize) -> Vec<((usize, pressagio_core::RegId, Tick), bool)> {
        let Some(gt) = &s.gates[g].txn else {
            return Vec::new();
        };
        let t = &s.txns[gt.txn];
        t.early
            .map(|r| (r, gt.early_released))
            .into_iter()
            .chain(t.reg.map(|r| (r, gt.main_released)))
            .collect()
    }

    /// The footprint of the first write statement (first touch).
    fn first_fp(&self, kind: TxnKind) -> Vec<Token> {
        match kind {
            TxnKind::Pair => self.footprint(TxnKind::Key(0)),
            k => self.footprint(k),
        }
    }

    /// Every initial state (one per pair of wall-clock offsets with bounded wall clocks, else
    /// one).
    pub(crate) fn init_states_all(&self) -> Vec<State> {
        match &self.cfg.wall {
            None => vec![self.init_state_with((0, 0))],
            Some(w) => {
                let mut v = Vec::new();
                for a in &w.seq_offsets {
                    for b in &w.edge_offsets {
                        v.push(self.init_state_with((*a, *b)));
                    }
                }
                v
            }
        }
    }

    pub(crate) fn init_state(&self) -> State {
        self.init_states_all().swap_remove(0)
    }

    fn wall_cfg(&self) -> WallConfig {
        let w = self.cfg.wall.as_ref().expect("wall model");
        WallConfig {
            max_error: w.seq_err.max(w.edge_err),
            max_stamp_age: w.max_stamp_age,
        }
    }

    /// The wall clock of the Sequencer (`side = 0`) or of the Edges (`side = 1`) now: the true
    /// time `now` plus the run's offset, with the declared error.
    fn wall_at(&self, s: &State, side: u8) -> FixedWall {
        let w = self.cfg.wall.as_ref().expect("wall model");
        let (off, err) = if side == 0 {
            (s.wall_off.0, w.seq_err)
        } else {
            (s.wall_off.1, w.edge_err)
        };
        FixedWall(Ok(WallReading::around(
            (s.now as i64 + off).max(0) as u64,
            err,
        )))
    }

    /// Install the wall-clock anchor at every Edge: local clock first, then the wall clock.
    fn refresh_walls(&self, s: &mut State) {
        if self.cfg.wall.is_none() {
            return;
        }
        let cfg = self.wall_cfg();
        let wall = self.wall_at(s, 1);
        for em in s.edges.iter_mut() {
            let _ = em.core.refresh_wall(&clock_at(em.clock), &wall, &cfg);
        }
    }

    fn init_state_with(&self, wall_off: (i64, i64)) -> State {
        let c = &self.cfg;
        let mut db = Db {
            epoch_record: Epoch(1),
            history: vec![vec![0; c.n_keys]],
            backends: Vec::new(),
            exclusive: None,
        };
        let mut gates = Vec::new();
        for g in 0..c.n_gates {
            db.backends.push(Backend {
                gate: g,
                epoch: Epoch(1),
                alive: true,
                holds_shared: true,
                dying: false,
                commit: None,
            });
            gates.push(GateM {
                epoch: Epoch(1),
                seq: 0,
                connected: true,
                backend: Some(g),
                txn: None,
                txns_left: c.txns_per_gate,
                reopens_left: c.reopens_per_gate,
                setup_locked: true,
                setup_checked: true,
            });
        }
        let now = c.tau; // g >= tau: tick 1 at start
        let seqs = vec![self.new_seq(Epoch(1), now)];
        let mut edges: Vec<EdgeM> = (0..c.n_edges).map(|i| self.new_edge(i)).collect();
        for e in edges.iter_mut().take(c.edges_joined_at_start) {
            e.core.subscribe(0, Epoch(1));
            e.joined = Some(0);
            e.joins_left = e.joins_left.saturating_sub(1);
        }
        let mut st = State {
            now,
            seqs,
            gates,
            db,
            edges,
            txns: Vec::new(),
            fence: None,
            epoch_changes_left: c.epoch_changes,
            zombies_left: c.zombies,
            misclassified_done: false,
            lead_changes_left: c.lead_changes,
            first_hb_new_epoch: None,
            just_visible: None,
            just_aw_passed_stuck: false,
            fenced_resolutions: 0,
            violated: Violated::default(),
            wall_off,
        };
        self.on_instant(&mut st);
        self.canonicalize(&mut st);
        st
    }

    /// Deterministic events at the start of every instant: each live Sequencer emits its
    /// heartbeat (period h = one instant), and Edges with automatic pings ping.
    fn on_instant(&self, s: &mut State) {
        let clk = clock_at(s.now);
        // Lease renewal: only the current Sequencer renews, and not once a
        // successor started taking over (EpochBegin moves the lease to the successor).
        if let Some(l) = self.cfg.lease
            && s.fence.is_none()
        {
            let n = Self::newest(s);
            if self.lease_ok(s, n) {
                s.seqs[n].core.set_lease(Some(s.now + l));
            }
        }
        for i in 0..s.seqs.len() {
            let alive = i == Self::newest(s) || self.cfg.zombie_sequencer;
            let beat = alive
                && self.lease_ok(s, i)
                && if self.cfg.wall.is_some() {
                    // The heartbeat is stamped with the wall clock, read before `g`.
                    let (wall, cfg) = (self.wall_at(s, 0), self.wall_cfg());
                    s.seqs[i].core.heartbeat_stamped(&clk, &wall, &cfg).is_ok()
                } else {
                    s.seqs[i].core.heartbeat(&clk).is_ok()
                };
            if beat {
                self.drain(s, i);
                let ep = s.seqs[i].core.epoch();
                if i == Self::newest(s)
                    && ep > Epoch(1)
                    && s.first_hb_new_epoch.is_none_or(|e| e < ep)
                {
                    s.first_hb_new_epoch = Some(ep);
                }
            }
        }
        self.refresh_walls(s);
        if let Some(iv) = self.cfg.ping_interval
            && self.cfg.wall.is_none()
        {
            for e in 0..s.edges.len() {
                let due = s.edges[e]
                    .last_ping
                    .is_none_or(|p| s.edges[e].clock >= p + iv);
                if due {
                    self.ping(s, e);
                }
            }
        }
    }

    fn ping(&self, s: &mut State, e: usize) -> bool {
        let si = Self::edge_seq(s, e);
        if !self.lease_ok(s, si) {
            return false; // a Sequencer past its lease does not answer
        }
        // The pong carries an upper bound of the Sequencer's clock at the ping's reception:
        // the Sequencer's own `g`, or a Relay's own upper bound, which is at least `g`; the
        // model uses the tightest, `g` itself.
        let now = if mutated!(self.cfg, RelayPongForwardedG) {
            // The newest heartbeat the Edge received (a Relay is never behind its Edges).
            let em = &s.edges[e];
            let Some(g) = s.seqs[si].log[..em.pos.min(s.seqs[si].log.len())]
                .iter()
                .rev()
                .find_map(|l| match &l.frame {
                    Frame::Heartbeat { g, .. } => Some(*g),
                    _ => None,
                })
            else {
                return false;
            };
            g
        } else {
            s.now
        };
        let em = &mut s.edges[e];
        let n = em.core.time_mut().start_ping(ClockReading::raw(em.clock));
        em.core.time_mut().on_pong(n, now);
        em.last_ping = Some(em.clock);
        true
    }

    pub(crate) fn enabled(&self, s: &State, out: &mut Vec<Action>) {
        let c = &self.cfg;
        // Time. (Case split: time does not pass the instant the first epoch change must begin
        // at before it began.)
        let first_change_pending = s.epoch_changes_left == c.epoch_changes && c.epoch_changes > 0;
        let held = c
            .epoch_begin_at
            .is_some_and(|t| first_change_pending && s.now >= t);
        if s.now + c.step <= c.t_max && !held {
            let mut combos: Vec<Vec<u64>> = vec![vec![]];
            for e in 0..s.edges.len() {
                let opts = self.edge_rate_options(e);
                combos = combos
                    .into_iter()
                    .flat_map(|p| {
                        opts.iter().map(move |r| {
                            let mut p = p.clone();
                            p.push(*r);
                            p
                        })
                    })
                    .collect();
            }
            out.extend(combos.into_iter().map(Action::Advance));
        }
        // Gates.
        for g in 0..s.gates.len() {
            let gm = &s.gates[g];
            let seq = &s.seqs[gm.seq];
            let same_epoch = seq.core.epoch() == gm.epoch;
            match &gm.txn {
                None => {
                    if gm.connected
                        && gm.txns_left > 0
                        && same_epoch
                        && Self::established(s, g).is_some()
                    {
                        for k in 0..c.n_keys {
                            out.push(Action::GateExec(g, TxnKind::Key(k as u8)));
                        }
                        if c.ddl {
                            out.push(Action::GateExec(g, TxnKind::Ddl));
                        }
                        if c.pair {
                            out.push(Action::GateExec(g, TxnKind::Pair));
                        }
                        if c.misclassified && !s.misclassified_done {
                            out.push(Action::GateExecMisclassified(g));
                        }
                    }
                }
                Some(t) => match t.phase {
                    GatePhase::FirstWritten | GatePhase::Sealed | GatePhase::Registered => {
                        let regs = Self::regs(s, g);
                        // A due omen of the transaction is released to the Gate.
                        if gm.connected
                            && regs.iter().any(|((si, id, _), rel)| {
                                !rel && s.seqs[*si].core.is_releasable(&clock_at(s.now), *id)
                            })
                        {
                            out.push(Action::SeqRelease(g));
                        }
                        // A registration whose epoch is gone can never be released.
                        if regs.iter().any(|((si, id, _), rel)| {
                            !rel && !s.seqs[*si].core.pending().contains_key(id)
                        }) {
                            out.push(Action::GateAbort(g));
                        }
                        let tx = &s.txns[t.txn];
                        match t.phase {
                            GatePhase::FirstWritten => {
                                if tx.early.is_none()
                                    && gm.connected
                                    && same_epoch
                                    && self.lease_ok(s, gm.seq)
                                {
                                    if c.predicted {
                                        for mask in 1..(1u8 << c.n_keys.min(2)) {
                                            out.push(Action::GateAnnounce(g, mask));
                                        }
                                    } else {
                                        out.push(Action::GateAnnounce(g, 0));
                                    }
                                }
                                if tx.early.is_some() {
                                    // The client rolls back.
                                    out.push(Action::GateAbort(g));
                                }
                                out.push(Action::GateExecRest(g));
                            }
                            GatePhase::Sealed => {
                                let split_free = {
                                    #[cfg(feature = "mutations")]
                                    {
                                        seq.split.is_none()
                                    }
                                    #[cfg(not(feature = "mutations"))]
                                    {
                                        true
                                    }
                                };
                                if gm.connected
                                    && same_epoch
                                    && self.lease_ok(s, gm.seq)
                                    && split_free
                                {
                                    out.push(Action::GateRegister(g));
                                }
                            }
                            _ => {}
                        }
                    }
                    GatePhase::Registering => out.push(Action::GateRegisterAppend(g)),
                    GatePhase::Released => {
                        out.push(Action::GateForward(g));
                        out.push(Action::GateAbort(g));
                    }
                    GatePhase::AwaitingAck => {
                        let b = gm.backend.expect("backend");
                        if matches!(
                            s.db.backends[b].commit,
                            Some((_, DbCommit::Visible)) | Some((_, DbCommit::Lost))
                        ) {
                            out.push(Action::GateAck(g));
                        }
                    }
                },
            }
            if gm.connected && s.zombies_left > 0 {
                out.push(Action::GateBecomeZombie(g));
            }
            if gm.txn.is_none() && gm.reopens_left > 0 && Self::established(s, g).is_some() {
                out.push(Action::GateRecycle(g));
            }
            // Session open on a new backend.
            let backend_gone = gm.backend.is_none_or(|b| !s.db.backends[b].alive);
            if gm.txn.is_none() && backend_gone && gm.reopens_left > 0 {
                out.push(Action::GateOpenStepA(g));
            } else if let Some(b) = gm.backend
                && s.db.backends[b].alive
                && !(gm.setup_locked && gm.setup_checked)
            {
                // Step B: the second half of the session open.
                let check_first = mutated!(c, SessionCheckBeforeLock);
                let b_is_lock = check_first;
                let blocked = b_is_lock && s.db.exclusive == Some(gm.epoch);
                if !blocked {
                    out.push(Action::GateOpenStepB(g));
                }
            }
            // Adopt a newer epoch (connected Gates only; Gate 0 stays embedded in the old
            // Sequencer in the zombie-Sequencer variant).
            let target = self.adopt_target(s, g);
            if gm.connected
                && target.is_some()
                && gm
                    .txn
                    .as_ref()
                    .is_none_or(|t| t.phase != GatePhase::AwaitingAck)
                && gm
                    .txn
                    .as_ref()
                    .is_none_or(|t| t.phase != GatePhase::Registering)
            {
                out.push(Action::GateAdoptEpoch(g));
            }
        }
        // Database.
        for (b, be) in s.db.backends.iter().enumerate() {
            match be.commit {
                Some((_, DbCommit::Sent)) if be.alive && !be.dying => {
                    out.push(Action::DbRecvCommit(b))
                }
                Some((_, DbCommit::Executing)) => out.push(Action::DbVisible(b)),
                _ => {}
            }
            if be.alive && be.dying && !matches!(be.commit, Some((_, DbCommit::Executing))) {
                out.push(Action::DbBackendExit(b));
            }
        }
        // Fencing a zombie Gate's omens.
        for g in 0..s.gates.len() {
            if s.gates[g].connected {
                continue;
            }
            let si = s.gates[g].seq;
            let pend = s.seqs[si].core.pending_of_gate(g as u32);
            if pend.is_empty() {
                continue;
            }
            let any_alive = pend.iter().any(|(_, o)| {
                let be = &s.db.backends[o.backend.pid as usize];
                be.alive && !be.dying
            });
            if any_alive {
                out.push(Action::SeqTerminateZombieBackend(g));
            }
            let any_gone = pend.iter().any(|(_, o)| {
                let be = &s.db.backends[o.backend.pid as usize];
                !be.alive || (be.dying && mutated!(c, ResolveBeforeBackendGone))
            });
            if any_gone {
                out.push(Action::SeqResolveGoneBackend(g));
            }
        }
        // Epoch change.
        match &s.fence {
            None => {
                if s.epoch_changes_left > 0
                    && (!first_change_pending || c.epoch_begin_at.is_none_or(|t| s.now == t))
                {
                    out.push(Action::EpochBegin);
                }
            }
            Some(f) => {
                let plan = self.fence_plan();
                if f.next < plan.len() {
                    let ok = match plan[f.next] {
                        FenceStep::AcquireExclusive => !s
                            .db
                            .backends
                            .iter()
                            .any(|b| b.alive && b.holds_shared && b.epoch == f.old),
                        _ => true,
                    };
                    if ok {
                        out.push(Action::FenceStep);
                    }
                } else {
                    let lease_wait_ok = match s.seqs[Self::newest(s)].core.lease_until() {
                        _ if mutated!(c, HandoverNoLeaseWait) => true,
                        Some(l) if c.zombie_sequencer => {
                            s.now >= (Tick::of(l, c.tau).0 + self.lead_bound()) * c.tau
                        }
                        _ => true,
                    };
                    if lease_wait_ok {
                        out.push(Action::FenceDone);
                    }
                }
            }
        }
        if s.db.exclusive.is_some() {
            out.push(Action::FenceReleaseExclusive);
        }
        if s.lead_changes_left > 0 {
            for l in &c.lead_options {
                out.push(Action::LeadChange(*l));
            }
        }
        // Edges.
        for e in 0..s.edges.len() {
            let em = &s.edges[e];
            match em.joined {
                None => {
                    if em.joins_left > 0 {
                        out.push(Action::EdgeJoin(e));
                    }
                }
                Some(si) => {
                    let len = s.seqs[si].log.len();
                    if em.pos < len {
                        out.push(Action::EdgeDeliver(e));
                        if em.losses_left > 0 {
                            out.push(Action::EdgeLose(e));
                        }
                    }
                    if len - em.pos > c.window {
                        out.push(Action::EdgeDisconnect(e));
                    }
                }
            }
            if self.cfg.ping_interval.is_none()
                && self.cfg.wall.is_none()
                && em.last_ping != Some(em.clock)
                && self.lease_ok(s, Self::edge_seq(s, e))
            {
                out.push(Action::EdgePing(e));
            }
            if em.req.is_none() && em.fill.is_none() && em.reads_left > 0 {
                for q in 0..self.n_queries() {
                    out.push(Action::EdgeRequest(e, q as u8));
                }
            }
            if em.req.is_none() && em.fill.is_none() && em.refreshes_left > 0 {
                for q in 0..self.n_queries() {
                    if em.cache[q].is_some() {
                        out.push(Action::EdgeRefresh(e, q as u8));
                    }
                }
            }
            if let Some(r) = &em.req {
                let hit = em.cache[r.q as usize].as_ref().is_some_and(|(_, entry)| {
                    matches!(
                        em.core.check_serve(entry, ClockReading::raw(r.t0)),
                        ServeDecision::Hit { .. }
                    )
                });
                if hit {
                    out.push(Action::EdgeServe(e));
                } else if em.fill.is_none() {
                    out.push(Action::EdgeFillSend(e));
                }
                let draft = c.draft
                    && e == 0
                    && em.cache[r.q as usize].as_ref().is_some_and(|(_, entry)| {
                        em.core.check_draft(entry, ClockReading::raw(r.t0)) == DraftDecision::Draft
                    });
                if draft {
                    out.push(Action::EdgeDraft(e));
                }
            }
            if c.draft && !em.drafts.is_empty() && em.req.is_none() {
                let cert = &s.edges[s.edges.len() - 1];
                let entries: Vec<_> = em.drafts.iter().map(|d| d.2.clone()).collect();
                if mutated!(c, DraftEffectBeforeVerify)
                    || cert.core.certify(&entries, ClockReading::raw(cert.clock)) != Certify::Wait
                {
                    out.push(Action::EdgeVerify(e));
                }
            }
            if let Some(f) = &em.fill {
                if f.snapshot.is_none() {
                    out.push(Action::DbFillSnapshot(e));
                } else {
                    out.push(Action::EdgeFillRecv(e));
                }
            }
        }
    }

    fn adopt_target(&self, s: &State, g: usize) -> Option<usize> {
        let gm = &s.gates[g];
        if self.cfg.zombie_sequencer {
            // Gate 0 stays embedded in the old Sequencer when there is another Gate to take
            // over; with a single Gate, it moves to the new Sequencer.
            let n = Self::newest(s);
            let stays = g == 0 && s.gates.len() > 1;
            (!stays && gm.seq != n).then_some(n)
        } else {
            (s.seqs[0].core.epoch() > gm.epoch).then_some(0)
        }
    }

    pub(crate) fn apply(&self, s: &State, a: Action) -> Option<State> {
        let mut s = self.apply_raw(s, a)?;
        self.canonicalize(&mut s);
        Some(s)
    }

    fn apply_raw(&self, s: &State, a: Action) -> Option<State> {
        let c = &self.cfg;
        let mut s = s.clone();
        // `last_served` only lives in the state right after a read was answered: currency is
        // checked there, and the state space does not remember old answers.
        for e in s.edges.iter_mut() {
            e.last_served = None;
            e.effect = None;
        }
        s.just_visible = None;
        s.just_aw_passed_stuck = false;
        let now = s.now;
        let clk = clock_at(now);
        match a {
            Action::Advance(rates) => {
                s.now += c.step;
                for (e, r) in rates.iter().enumerate() {
                    s.edges[e].clock += r;
                }
                self.on_instant(&mut s);
            }
            Action::GateExec(g, kind) => {
                let gm = &mut s.gates[g];
                gm.txns_left -= 1;
                s.txns.push(TxnRec {
                    gate: g,
                    epoch: gm.epoch,
                    kind,
                    footprint: self.footprint(kind),
                    reg: None,
                    early: None,
                    early_fp: Vec::new(),
                    visible: None,
                    applied_covered: false,
                    armed: true,
                });
                let first = c.first_touch && kind != TxnKind::Ddl;
                gm.txn = Some(GateTxn {
                    txn: s.txns.len() - 1,
                    phase: if first {
                        GatePhase::FirstWritten
                    } else {
                        GatePhase::Sealed
                    },
                    early_released: false,
                    main_released: false,
                });
            }
            Action::GateExecMisclassified(g) => {
                s.misclassified_done = true;
                let gm = &mut s.gates[g];
                gm.txns_left -= 1;
                let kind = TxnKind::Key(0);
                s.txns.push(TxnRec {
                    gate: g,
                    epoch: gm.epoch,
                    kind,
                    footprint: self.footprint(kind),
                    reg: None,
                    early: None,
                    early_fp: Vec::new(),
                    visible: None,
                    applied_covered: false,
                    armed: false,
                });
                // Forwarded as a read: straight to the commit.
                gm.txn = Some(GateTxn {
                    txn: s.txns.len() - 1,
                    phase: GatePhase::Released,
                    early_released: false,
                    main_released: false,
                });
            }
            Action::GateRegister(g) => {
                let gm = &s.gates[g];
                let si = gm.seq;
                let t = gm.txn.as_ref()?.txn;
                let b = gm.backend?;
                let mut fp = s.txns[t].footprint.clone();
                if s.txns[t].early.is_some() {
                    // First touch: the commit registers what the first-touch omen does not
                    // cover (the mutation: nothing).
                    if mutated!(c, FirstTouchNoRemainder) {
                        fp.clear();
                    } else {
                        let early = s.txns[t].early_fp.clone();
                        fp.retain(|x| !early.contains(x));
                    }
                }
                if fp.is_empty() {
                    let gt = s.gates[g].txn.as_mut()?;
                    gt.phase = if gt.early_released {
                        GatePhase::Released
                    } else {
                        GatePhase::Registered
                    };
                    return Some(s);
                }
                let classes = self.registered_classes(&fp, &s, si);
                if mutated!(c, SplitClockAndAppend) {
                    #[cfg(feature = "mutations")]
                    {
                        let split = s.seqs[si]
                            .core
                            .register_split_read(&clk, classes, fp, Self::owner(g, b))
                            .ok()?;
                        s.seqs[si].split = Some((g, split));
                        s.gates[g].txn.as_mut()?.phase = GatePhase::Registering;
                    }
                } else {
                    let (id, k) = s.seqs[si]
                        .core
                        .register(&clk, classes, fp, Self::owner(g, b))
                        .ok()?;
                    self.drain(&mut s, si);
                    s.txns[t].reg = Some((si, id, k));
                    s.txns[t].epoch = s.seqs[si].core.epoch();
                    Self::applied_at_registration(&mut s, t, si, k);
                    s.gates[g].txn.as_mut()?.phase = GatePhase::Registered;
                }
            }
            Action::GateAnnounce(g, mask) => {
                let gm = &s.gates[g];
                let si = gm.seq;
                let t = gm.txn.as_ref()?.txn;
                let b = gm.backend?;
                let fp = if mask == 0 {
                    self.first_fp(s.txns[t].kind)
                } else {
                    let mut fp: Vec<Token> = (0..8u8)
                        .filter(|k| mask & (1 << k) != 0)
                        .flat_map(|k| self.footprint(TxnKind::Key(k as _)))
                        .collect();
                    fp.sort_unstable();
                    fp.dedup();
                    fp
                };
                let classes = self.registered_classes(&fp, &s, si);
                let (id, k) = s.seqs[si]
                    .core
                    .register(&clk, classes, fp.clone(), Self::owner(g, b))
                    .ok()?;
                self.drain(&mut s, si);
                s.txns[t].early = Some((si, id, k));
                s.txns[t].early_fp = fp;
                s.txns[t].epoch = s.seqs[si].core.epoch();
                Self::applied_at_registration(&mut s, t, si, k);
            }
            Action::GateExecRest(g) => {
                s.gates[g].txn.as_mut()?.phase = GatePhase::Sealed;
            }
            Action::GateRegisterAppend(_g) => {
                #[cfg(feature = "mutations")]
                {
                    let si = s.gates[_g].seq;
                    let (g, split) = s.seqs[si].split.take()?;
                    let (id, k) = s.seqs[si].core.register_split_append(split);
                    self.drain(&mut s, si);
                    let t = s.gates[g].txn.as_ref()?.txn;
                    s.txns[t].reg = Some((si, id, k));
                    s.txns[t].epoch = s.seqs[si].core.epoch();
                    Self::applied_at_registration(&mut s, t, si, k);
                    s.gates[g].txn.as_mut()?.phase = GatePhase::Registered;
                }
                #[cfg(not(feature = "mutations"))]
                return None;
            }
            Action::SeqRelease(g) => {
                let t = s.gates[g].txn.as_ref()?.txn;
                let gt = s.gates[g].txn.clone()?;
                let early = s.txns[t].early.filter(|(si, id, _)| {
                    !gt.early_released && s.seqs[*si].core.is_releasable(&clk, *id)
                });
                if let Some((si, id, _)) = early {
                    s.seqs[si].core.release_one(&clk, id);
                    s.gates[g].txn.as_mut()?.early_released = true;
                    if mutated!(c, FirstTouchResolveAtRelease) {
                        s.seqs[si].core.resolve(id);
                    }
                } else {
                    let (si, id, _) = s.txns[t].reg?;
                    if gt.main_released || !s.seqs[si].core.release_one(&clk, id) {
                        return None;
                    }
                    s.gates[g].txn.as_mut()?.main_released = true;
                }
                let gt = s.gates[g].txn.as_mut()?;
                if gt.phase == GatePhase::Registered
                    && (s.txns[t].early.is_none() || gt.early_released)
                    && (s.txns[t].reg.is_none() || gt.main_released)
                {
                    gt.phase = GatePhase::Released;
                }
            }
            Action::GateForward(g) => {
                let t = s.gates[g].txn.as_ref()?.txn;
                let b = s.gates[g].backend?;
                let be = &mut s.db.backends[b];
                be.commit = Some((
                    t,
                    if be.alive {
                        DbCommit::Sent
                    } else {
                        DbCommit::Lost
                    },
                ));
                s.gates[g].txn.as_mut()?.phase = GatePhase::AwaitingAck;
            }
            Action::DbRecvCommit(b) => {
                let (t, _) = s.db.backends[b].commit?;
                // The footprint trigger refuses a write the Gate did not arm; the transaction
                // fails and nothing becomes visible.
                let refused = !s.txns[t].armed && !mutated!(c, NoArmCheck);
                s.db.backends[b].commit = Some((
                    t,
                    if refused {
                        DbCommit::Lost
                    } else {
                        DbCommit::Executing
                    },
                ));
            }
            Action::DbVisible(b) => {
                let (t, _) = s.db.backends[b].commit?;
                s.db.backends[b].commit = Some((t, DbCommit::Visible));
                let mut v = s.db.current().clone();
                match s.txns[t].kind {
                    TxnKind::Key(k) => v[k as usize] += 1,
                    TxnKind::Pair => {
                        v[0] += 1;
                        v[1] += 1;
                    }
                    TxnKind::Ddl => v.iter_mut().for_each(|x| *x += 1),
                }
                s.db.history.push(v);
                s.txns[t].visible = Some(s.db.commits());
                s.just_visible = Some(t);
                // Applied-through lemma: no heartbeat covered one of its omens before now.
                if s.txns[t].applied_covered {
                    s.violated.applied_through = true;
                }
                // Epoch fence: a transaction of an older epoch becomes visible after the newest epoch
                // emitted its first heartbeat.
                if s.first_hb_new_epoch.is_some_and(|ep| s.txns[t].epoch < ep) {
                    s.violated.fence_late_commit = true;
                }
            }
            Action::DbBackendExit(b) => {
                let be = &mut s.db.backends[b];
                be.alive = false;
                be.holds_shared = false;
                if let Some((t, DbCommit::Sent)) = be.commit {
                    be.commit = Some((t, DbCommit::Lost));
                }
            }
            Action::GateAck(g) => {
                let t = s.gates[g].txn.as_ref()?.txn;
                let b = s.gates[g].backend?;
                let (_, phase) = s.db.backends[b].commit?;
                s.db.backends[b].commit = None;
                if s.gates[g].connected {
                    if let Some((si, id, _)) = s.txns[t].early {
                        s.seqs[si].core.resolve(id);
                    }
                    if let Some((si, id, _)) = s.txns[t].reg {
                        // End reported (visible), or the backend is gone (lost).
                        s.seqs[si].core.resolve(id);
                        if phase == DbCommit::Visible && s.txns[t].kind == TxnKind::Ddl {
                            s.seqs[si].core.bump_catalog();
                        }
                    }
                }
                s.gates[g].txn = None;
            }
            Action::GateAbort(g) => {
                let t = s.gates[g].txn.as_ref()?.txn;
                if s.gates[g].connected {
                    for (si, id, _) in s.txns[t].early.into_iter().chain(s.txns[t].reg) {
                        s.seqs[si].core.resolve(id);
                    }
                }
                s.gates[g].txn = None;
            }
            Action::GateBecomeZombie(g) => {
                s.gates[g].connected = false;
                s.zombies_left -= 1;
            }
            Action::GateRecycle(g) => {
                let b = s.gates[g].backend?;
                let be = &mut s.db.backends[b];
                be.alive = false;
                be.holds_shared = false;
            }
            Action::GateOpenStepA(g) => {
                let ep = s.gates[g].epoch;
                let check_first = mutated!(c, SessionCheckBeforeLock);
                let gm = &mut s.gates[g];
                gm.reopens_left -= 1;
                gm.setup_locked = false;
                gm.setup_checked = false;
                if check_first {
                    // Mutated session open: check the epoch first, take the lock afterwards.
                    s.db.backends.push(Backend {
                        gate: g,
                        epoch: ep,
                        alive: s.db.epoch_record == ep,
                        holds_shared: false,
                        dying: false,
                        commit: None,
                    });
                    s.gates[g].setup_checked = s.db.epoch_record == ep;
                } else {
                    if s.db.exclusive == Some(ep) {
                        return None; // blocked behind the exclusive lock
                    }
                    s.db.backends.push(Backend {
                        gate: g,
                        epoch: ep,
                        alive: true,
                        holds_shared: true,
                        dying: false,
                        commit: None,
                    });
                    s.gates[g].setup_locked = true;
                }
                s.gates[g].backend = Some(s.db.backends.len() - 1);
            }
            Action::GateOpenStepB(g) => {
                let b = s.gates[g].backend?;
                let ep = s.gates[g].epoch;
                if mutated!(c, SessionCheckBeforeLock) {
                    if s.db.exclusive == Some(ep) {
                        return None;
                    }
                    s.db.backends[b].holds_shared = true;
                    s.gates[g].setup_locked = true;
                } else if s.db.epoch_record == ep {
                    s.gates[g].setup_checked = true;
                } else {
                    // Wrong epoch -> close the connection.
                    s.db.backends[b].alive = false;
                    s.db.backends[b].holds_shared = false;
                }
            }
            Action::GateAdoptEpoch(g) => {
                let target = self.adopt_target(&s, g)?;
                let ep = s.seqs[target].core.epoch();
                if let Some(b) = s.gates[g].backend {
                    let be = &mut s.db.backends[b];
                    be.alive = false;
                    be.holds_shared = false;
                    if let Some((t, DbCommit::Sent)) = be.commit {
                        be.commit = Some((t, DbCommit::Lost));
                    }
                }
                let gm = &mut s.gates[g];
                gm.txn = None;
                gm.epoch = ep;
                gm.seq = target;
                gm.backend = None;
                gm.setup_locked = false;
                gm.setup_checked = false;
            }
            Action::SeqTerminateZombieBackend(g) => {
                let si = s.gates[g].seq;
                for (_, o) in s.seqs[si].core.pending_of_gate(g as u32) {
                    let be = &mut s.db.backends[o.backend.pid as usize];
                    if be.alive {
                        be.dying = true;
                    }
                }
            }
            Action::SeqResolveGoneBackend(g) => {
                let si = s.gates[g].seq;
                let mut any = false;
                for (id, o) in s.seqs[si].core.pending_of_gate(g as u32) {
                    let be = &s.db.backends[o.backend.pid as usize];
                    if !be.alive || (be.dying && mutated!(c, ResolveBeforeBackendGone)) {
                        s.seqs[si].core.resolve(id);
                        any = true;
                    }
                }
                if !any {
                    return None;
                }
                s.fenced_resolutions = 1;
            }
            Action::EpochBegin => {
                let old = s.seqs[Self::newest(&s)].core.epoch();
                s.fence = Some(FenceM {
                    old,
                    new: Epoch(old.0 + 1),
                    next: 0,
                });
                s.epoch_changes_left -= 1;
            }
            Action::FenceStep => {
                let plan = self.fence_plan();
                let f = s.fence.as_mut()?;
                let step = plan[f.next];
                f.next += 1;
                let (old, new) = (f.old, f.new);
                match step {
                    FenceStep::CommitEpoch => s.db.epoch_record = new,
                    FenceStep::TerminateHolders => {
                        for be in s.db.backends.iter_mut() {
                            if be.alive && be.holds_shared && be.epoch == old {
                                be.dying = true;
                            }
                        }
                    }
                    FenceStep::AcquireExclusive => s.db.exclusive = Some(old),
                }
            }
            Action::FenceDone => {
                let f = s.fence.take()?;
                if c.zombie_sequencer {
                    let inst = self.new_seq(f.new, now);
                    s.seqs.push(inst);
                } else {
                    s.seqs[0].core.begin_epoch(f.new);
                    self.drain(&mut s, 0);
                }
            }
            Action::FenceReleaseExclusive => s.db.exclusive = None,
            Action::LeadChange(l) => {
                let n = Self::newest(&s);
                s.seqs[n]
                    .core
                    .set_class_lead(ClassId(c.lead_change_class), l);
                s.lead_changes_left -= 1;
            }
            Action::EdgeJoin(e) => {
                let si = Self::newest(&s);
                let next_seq = s.seqs[si].core.next_seq();
                let epoch = s.seqs[si].core.epoch();
                let len = s.seqs[si].log.len();
                let em = &mut s.edges[e];
                em.core.subscribe(next_seq, epoch);
                em.joined = Some(si);
                em.pos = len;
                em.skipped_epoch = false;
                em.pre_hb_max_k = None;
                em.joins_left -= 1;
                Self::clear_cache(em);
            }
            Action::EdgeDeliver(e) => {
                let si = s.edges[e].joined?;
                let end = if self.cfg.catch_up_delivery {
                    s.seqs[si].log.len()
                } else {
                    s.edges[e].pos + 1
                };
                while s.edges[e].joined.is_some() && s.edges[e].pos < end {
                    let pos = s.edges[e].pos;
                    let entry = s.seqs[si].log[pos].clone();
                    Self::deliver_one(&mut s.edges[e], pos, &entry, c.losses_per_edge > 0);
                }
                self.refresh_walls(&mut s);
            }
            Action::EdgeLose(e) => {
                let si = s.edges[e].joined?;
                let lost_epoch =
                    matches!(s.seqs[si].log[s.edges[e].pos].frame, Frame::NewEpoch { .. });
                let em = &mut s.edges[e];
                em.skipped_epoch |= lost_epoch;
                em.pos += 1;
                em.losses_left -= 1;
            }
            Action::EdgeDisconnect(e) => {
                let em = &mut s.edges[e];
                em.core.reset();
                em.joined = None;
                em.pre_hb_max_k = None;
                Self::clear_cache(em);
            }
            Action::EdgePing(e) => {
                if !self.ping(&mut s, e) {
                    return None;
                }
            }
            Action::EdgeRequest(e, q) => {
                let j0 = s.db.commits();
                let em = &mut s.edges[e];
                em.reads_left -= 1;
                // One clock reading per read, taken after the request arrived. (`last_t0` is
                // only recorded under the mutation: it would split states otherwise.)
                let t0 = if mutated!(c, StaleWaitTarget) {
                    let t0 = em.last_t0.unwrap_or(em.clock);
                    em.last_t0 = Some(t0);
                    t0
                } else {
                    em.clock
                };
                em.req = Some(Req { q, t0, j0 });
            }
            Action::EdgeServe(e) => {
                let j1 = s.db.commits();
                let em = &mut s.edges[e];
                let r = em.req.take()?;
                let (v, entry) = em.cache[r.q as usize].as_mut()?;
                match em.core.check_serve(entry, ClockReading::raw(r.t0)) {
                    ServeDecision::Hit { recertify_to } => {
                        entry.c = recertify_to;
                        em.last_served = Some(Served {
                            q: r.q,
                            value: v.clone(),
                            j0: r.j0,
                            j1,
                            local: true,
                        });
                        if c.reads_per_edge > 2 || c.losses_per_edge > 0 {
                            // Only the "two hits" / "hit after resync" coverage needs it.
                            em.hits = em.hits.saturating_add(1).min(2);
                        }
                    }
                    _ => return None,
                }
            }
            Action::EdgeDraft(e) => {
                let em = &mut s.edges[e];
                let r = em.req.take()?;
                let (v, entry) = em.cache[r.q as usize].as_ref()?;
                if em.core.check_draft(entry, ClockReading::raw(r.t0)) != DraftDecision::Draft {
                    return None;
                }
                let d = (r.q, v.clone(), entry.clone());
                em.drafts.push(d);
            }
            Action::EdgeVerify(e) => {
                let n = s.edges.len() - 1;
                let entries: Vec<_> = s.edges[e].drafts.iter().map(|d| d.2.clone()).collect();
                let cert = &s.edges[n];
                let verdict = if mutated!(c, DraftEffectBeforeVerify) {
                    Certify::Ok
                } else {
                    cert.core.certify(&entries, ClockReading::raw(cert.clock))
                };
                let em = &mut s.edges[e];
                let drafts = std::mem::take(&mut em.drafts);
                match verdict {
                    Certify::Ok => {
                        em.effect = Some(drafts.into_iter().map(|(q, v, _)| (q, v)).collect());
                        em.verified = 1;
                    }
                    Certify::Fail => {}
                    Certify::Wait => return None,
                }
            }
            Action::EdgeFillSend(e) => {
                let em = &mut s.edges[e];
                let req = em.req.take()?;
                // applied_through is read BEFORE the query is sent.
                let ticket = if mutated!(c, FillTicketAfterSend) {
                    None
                } else {
                    em.core.begin_fill()
                };
                em.fill = Some(FillM {
                    req,
                    refresh: false,
                    ticket,
                    snapshot: None,
                });
            }
            Action::EdgeRefresh(e, q) => {
                let j0 = s.db.commits();
                let toks = self.query_tokens(q);
                let em = &mut s.edges[e];
                em.cache[q as usize].as_ref()?;
                em.refreshes_left -= 1;
                // An ordinary fill (fill rule): the ticket is read before the query is sent.
                let mut ticket = em.core.begin_fill();
                if mutated!(c, RefreshCertifiedAtOmen)
                    && let Some(t) = &mut ticket
                {
                    let k = toks
                        .iter()
                        .map(|x| pressagio_core::touch::TouchTable::get(em.core.touch(), *x))
                        .max();
                    t.c = t.c.max(k.unwrap_or(t.c));
                }
                em.fill = Some(FillM {
                    req: Req {
                        q,
                        t0: em.clock,
                        j0,
                    },
                    refresh: true,
                    ticket,
                    snapshot: None,
                });
            }
            Action::DbFillSnapshot(e) => {
                // The primary takes the snapshot after receiving the query.
                let v = s.db.current().clone();
                let f = s.edges[e].fill.as_mut()?;
                f.snapshot = Some(self.query(f.req.q, &v));
            }
            Action::EdgeFillRecv(e) => {
                let j1 = s.db.commits();
                let (toks, classes);
                {
                    let f = s.edges[e].fill.as_ref()?;
                    toks = self.query_tokens(f.req.q);
                    classes = self.query_classes(f.req.q);
                }
                let em = &mut s.edges[e];
                let f = em.fill.take()?;
                let v = f.snapshot?;
                let ticket = if mutated!(c, FillTicketAfterSend) {
                    em.core.begin_fill()
                } else {
                    f.ticket
                };
                if let Some(t) = ticket
                    && let Some(entry) = em.core.complete_fill(t, toks, classes)
                {
                    em.cache[f.req.q as usize] = Some((v.clone(), entry));
                }
                if f.refresh {
                    return Some(s);
                }
                em.last_served = Some(Served {
                    q: f.req.q,
                    value: v,
                    j0: f.req.j0,
                    j1,
                    local: false,
                });
            }
        }
        Some(s)
    }
}
