//! The Sequencer: registers footprints, emits heartbeats and releases omens.
//!
//! **Clock read and append are atomic by construction.** Every method that reads the clock
//! takes `&mut self` and appends its frame to the outbox *inside the same call*: whoever holds
//! `&mut Sequencer` (the critical section) reads the clock and appends atomically, so a
//! heartbeat can never overtake a registration whose `k` was computed from an older clock
//! reading. The clock is read *inside* the method; callers cannot pass a stale reading.
//!
//! **Edges never influence the writer.** Nothing here reads Edge state or waits for an Edge.

use std::collections::BTreeMap;

use crate::clock::Clock;
use crate::frame::Frame;
use crate::token::Token;
use crate::types::{ClassId, ClassSet, Epoch, MAX_CLASSES, Nanos, Owner, RegId, Tick};
use crate::wall::{WallClock, WallConfig};

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SequencerConfig {
    /// Tick length `tau` (250 µs in production).
    pub tau: Nanos,
    /// Lead `L` (in ticks) of each class, indexed by [`ClassId`].
    pub class_lead: Vec<u64>,
    /// An omen still unresolved `t_exc` after its release instant `k·τ` is excepted. `None`
    /// disables exceptions.
    pub t_exc: Option<Nanos>,
    /// How far (ticks) above `closed` an exception's block is placed; it is renewed when
    /// `closed` comes within half of it.
    pub block_ahead: u64,
}

impl SequencerConfig {
    /// Configuration without exceptions.
    pub fn new(tau: Nanos, class_lead: Vec<u64>) -> Self {
        SequencerConfig {
            tau,
            class_lead,
            t_exc: None,
            block_ahead: 0,
        }
    }
}

/// Deliberately broken behaviors, compiled only for the mutation tests.
#[cfg(feature = "mutations")]
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct SeqMutations {
    /// Use `horizon = tick(g) + L_max` instead of `max(tick(g) + L_max, highest k ever
    /// registered)` (unsound once a lead decreases).
    pub literal_horizon: bool,
    /// A single promise: `k` only exceeds the promise of the first class of the footprint, not
    /// of every class it touches.
    pub single_class_promise: bool,
    /// The horizon ignores exception blocks (a joining Edge misses an earlier `EXC`).
    pub horizon_ignores_blocks: bool,
    /// Stamp the heartbeat with the wall reading's midpoint instead of `earliest`.
    pub wall_ignore_error: bool,
}

/// Exception statistics (observability only; never read by a rule).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct SeqStats {
    /// Omens excepted (first `EXC` of each).
    pub exceptions: u64,
    /// `EXC` frames that renewed a block.
    pub exception_renewals: u64,
    /// Excepted omens later resolved (`RES`).
    pub exceptions_resolved: u64,
    /// Excepted omens still pending now.
    pub excepted_pending: u64,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Pending {
    pub k: Tick,
    pub classes: ClassSet,
    pub owner: Owner,
    pub released: bool,
    /// The current block of an excepted omen.
    pub block: Option<Tick>,
    /// The footprint (re-sent in `EXC`; only kept when exceptions are enabled).
    pub footprint: Vec<Token>,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SeqError {
    EmptyFootprint,
    UnknownClass,
    /// `tick(g) + L_c` is still 0 for some class: nothing can be promised yet (precondition
    /// `g >= tau`).
    ClockTooEarly,
    /// The Sequencer lease expired: it must not emit nor release anything.
    LeaseExpired,
}

/// A registration whose clock was read but which was not yet appended.
/// Exists only to build the mutation that splits the clock read from the append.
#[cfg(feature = "mutations")]
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SplitRegistration {
    pub k: Tick,
    classes: ClassSet,
    footprint: Vec<Token>,
    owner: Owner,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Sequencer {
    cfg: SequencerConfig,
    epoch: Epoch,
    catalog: u64,
    next_seq: u64,
    next_id: u64,
    /// Largest `closed_c` ever emitted, per class (it never regresses; registrations land
    /// after it).
    promised: Vec<Option<Tick>>,
    /// Largest `k` ever registered in this epoch (used by the strengthened horizon).
    highest_k: Option<Tick>,
    /// Largest exception block of this epoch (part of the horizon).
    highest_block: Option<Tick>,
    /// Tick of the first clock reading of the epoch (see [`Self::must_change_epoch`]).
    epoch_start: Option<Tick>,
    pending: BTreeMap<RegId, Pending>,
    /// Optional lease (in the Sequencer's own clock). `None` = unlimited.
    lease_until: Option<Nanos>,
    outbox: Vec<Frame>,
    stats: SeqStats,
    #[cfg(feature = "mutations")]
    pub mutations: SeqMutations,
}

impl Sequencer {
    /// A Sequencer starting at `epoch`, `next_seq` being the sequence number of its first frame.
    pub fn new(cfg: SequencerConfig, epoch: Epoch, next_seq: u64) -> Self {
        assert!(cfg.tau > 0 && !cfg.class_lead.is_empty() && cfg.class_lead.len() <= MAX_CLASSES);
        let n = cfg.class_lead.len();
        Sequencer {
            cfg,
            epoch,
            catalog: 0,
            next_seq,
            next_id: 0,
            promised: vec![None; n],
            highest_k: None,
            highest_block: None,
            epoch_start: None,
            pending: BTreeMap::new(),
            lease_until: None,
            outbox: Vec::new(),
            stats: SeqStats::default(),
            #[cfg(feature = "mutations")]
            mutations: SeqMutations::default(),
        }
    }

    pub fn config(&self) -> &SequencerConfig {
        &self.cfg
    }
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }
    pub fn catalog(&self) -> u64 {
        self.catalog
    }
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }
    pub fn pending(&self) -> &BTreeMap<RegId, Pending> {
        &self.pending
    }
    pub fn lease_until(&self) -> Option<Nanos> {
        self.lease_until
    }
    pub fn n_classes(&self) -> usize {
        self.cfg.class_lead.len()
    }
    /// Every class of this Sequencer (the classes of an `ALL` footprint).
    pub fn all_classes(&self) -> ClassSet {
        ClassSet::first(self.n_classes())
    }

    /// Exception statistics.
    pub fn stats(&self) -> SeqStats {
        SeqStats {
            excepted_pending: self.pending.values().filter(|p| p.block.is_some()).count() as u64,
            ..self.stats
        }
    }

    /// Rename the owners of the pending omens. Owners are only compared for equality, so a
    /// consistent renaming changes nothing; the model checker uses it to number Gates and
    /// backends canonically.
    pub fn remap_owners(&mut self, mut f: impl FnMut(Owner) -> Owner) {
        for p in self.pending.values_mut() {
            p.owner = f(p.owner);
        }
    }

    /// Renumber the pending omens `0, 1, …` keeping their order, and continue numbering after
    /// them; returns the renaming, or `None` when the numbering already is that one. Ids are
    /// names: they are only compared, and their order only orders iteration, so the renaming
    /// changes no behaviour. The model checker uses it to forget how many omens a run
    /// registered before.
    pub fn renumber_ids(&mut self) -> Option<BTreeMap<RegId, RegId>> {
        if self.next_id == self.pending.len() as u64 {
            return None; // the ids in use are exactly 0..next_id
        }
        let old = std::mem::take(&mut self.pending);
        let mut map = BTreeMap::new();
        for (i, (id, p)) in old.into_iter().enumerate() {
            map.insert(id, RegId(i as u64));
            self.pending.insert(RegId(i as u64), p);
        }
        self.next_id = map.len() as u64;
        Some(map)
    }

    /// Lower every sequence number to come by `delta` (the stream's frames must be shifted
    /// alike). Only gaplessness is ever checked, so a common shift changes no behaviour; the
    /// model checker uses it to forget how many frames a run emitted before.
    pub fn shift_seq(&mut self, delta: u64) {
        self.next_seq -= delta;
    }

    /// Take the frames appended since the last drain, in stream order.
    pub fn drain_frames(&mut self) -> Vec<Frame> {
        std::mem::take(&mut self.outbox)
    }

    /// Frames appended and not yet drained.
    pub fn outbox(&self) -> &[Frame] {
        &self.outbox
    }

    fn l_max(&self) -> u64 {
        *self.cfg.class_lead.iter().max().expect("non-empty")
    }

    fn check_lease(&self, g: Nanos) -> Result<(), SeqError> {
        match self.lease_until {
            Some(l) if g > l => Err(SeqError::LeaseExpired),
            _ => Ok(()),
        }
    }

    /// Set (or extend) the lease.
    pub fn set_lease(&mut self, until: Option<Nanos>) {
        self.lease_until = until;
    }

    pub fn class_lead(&self, class: ClassId) -> u64 {
        self.cfg.class_lead[class.0 as usize]
    }

    /// Change the lead of a class (auto-tuning). Safe at any time because the horizon also
    /// covers every `k` already registered.
    pub fn set_class_lead(&mut self, class: ClassId, lead: u64) {
        self.cfg.class_lead[class.0 as usize] = lead;
    }

    /// `k = max(tick(g) + max_{c in C} L_c, max_{c in C} promised_c + 1)` over the classes `C`
    /// of the footprint: it pays the largest lead and lands after every class's promise.
    fn compute_k(&self, g: Nanos, classes: ClassSet) -> Result<Tick, SeqError> {
        if classes.is_empty() {
            return Err(SeqError::UnknownClass);
        }
        let mut lead = 0;
        let mut by_promise = 0;
        #[cfg(feature = "mutations")]
        let first_only = self.mutations.single_class_promise;
        #[cfg(not(feature = "mutations"))]
        let first_only = false;
        for (i, c) in classes.iter().enumerate() {
            let l = *self
                .cfg
                .class_lead
                .get(c.0 as usize)
                .ok_or(SeqError::UnknownClass)?;
            lead = lead.max(l);
            if !(first_only && i > 0)
                && let Some(p) = self.promised[c.0 as usize]
            {
                by_promise = by_promise.max(p.0 + 1);
            }
        }
        let by_clock = Tick::of(g, self.cfg.tau).0.saturating_add(lead);
        let k = Tick(by_clock.max(by_promise));
        if k.0 == 0 {
            return Err(SeqError::ClockTooEarly);
        }
        Ok(k)
    }

    fn append_omen(
        &mut self,
        k: Tick,
        classes: ClassSet,
        mut footprint: Vec<Token>,
        owner: Owner,
    ) -> RegId {
        footprint.sort_unstable();
        footprint.dedup();
        let id = RegId(self.next_id);
        self.next_id += 1;
        self.highest_k = Some(self.highest_k.map_or(k, |h| h.max(k)));
        self.pending.insert(
            id,
            Pending {
                k,
                classes,
                owner,
                released: false,
                block: None,
                footprint: if self.cfg.t_exc.is_some() {
                    footprint.clone()
                } else {
                    Vec::new()
                },
            },
        );
        let seq = self.bump_seq();
        self.outbox.push(Frame::Omen {
            seq,
            id,
            k,
            classes,
            footprint,
        });
        id
    }

    fn bump_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }

    /// Read the clock, compute `k`, append `FP(id, k, classes, F)` — atomically.
    /// `classes` are the lead classes of the tables the footprint writes (every class for
    /// `ALL`); the Gate computes them from one class map per catalog.
    pub fn register<C: Clock>(
        &mut self,
        clock: &C,
        classes: ClassSet,
        footprint: Vec<Token>,
        owner: Owner,
    ) -> Result<(RegId, Tick), SeqError> {
        if footprint.is_empty() {
            return Err(SeqError::EmptyFootprint);
        }
        let g = clock.read().raw;
        self.check_lease(g)?;
        self.note_epoch_start(g);
        let classes = if footprint.contains(&Token::all()) {
            self.all_classes()
        } else {
            classes
        };
        let k = self.compute_k(g, classes)?;
        Ok((self.append_omen(k, classes, footprint, owner), k))
    }

    /// Membership change of a quorum of announcers: register the configuration omen `CFG(V)`
    /// (footprint `{ALL}`, every class) and append `Config(V, members, k)` right after it, in one
    /// step (no heartbeat in between). `notice.k` is overwritten with the omen's tick. Returns the
    /// omen and the notice as appended.
    pub fn register_config<C: Clock>(
        &mut self,
        clock: &C,
        owner: Owner,
        mut notice: crate::quorum::ConfigNotice,
    ) -> Result<(RegId, crate::quorum::ConfigNotice), SeqError> {
        let classes = self.all_classes();
        let (id, k) = self.register(clock, classes, vec![Token::all()], owner)?;
        notice.k = k;
        let seq = self.bump_seq();
        self.outbox.push(Frame::Config {
            seq,
            notice: notice.clone(),
        });
        Ok((id, notice))
    }

    /// Mutation splitting the clock read from the append, first half: read the clock and compute
    /// `k` now, append later (a heartbeat may be appended in between).
    #[cfg(feature = "mutations")]
    pub fn register_split_read<C: Clock>(
        &self,
        clock: &C,
        classes: ClassSet,
        footprint: Vec<Token>,
        owner: Owner,
    ) -> Result<SplitRegistration, SeqError> {
        let g = clock.read().raw;
        self.check_lease(g)?;
        Ok(SplitRegistration {
            k: self.compute_k(g, classes)?,
            classes,
            footprint,
            owner,
        })
    }

    /// Mutation splitting the clock read from the append, second half.
    #[cfg(feature = "mutations")]
    pub fn register_split_append(&mut self, r: SplitRegistration) -> (RegId, Tick) {
        let k = r.k;
        (self.append_omen(r.k, r.classes, r.footprint, r.owner), k)
    }

    /// `applied_through` for a given `closed`: the largest tick `<= closed` such that every
    /// omen with tick `<=` it is resolved **or excepted** (an excepted omen's tokens are
    /// blocked above `closed`).
    fn applied_through(&self, closed: Tick) -> Tick {
        match self
            .pending
            .values()
            .filter(|p| p.block.is_none())
            .map(|p| p.k)
            .min()
        {
            Some(kmin) => Tick(closed.0.min(kmin.0 - 1)),
            None => closed,
        }
    }

    /// Read the clock and append `HB(g, closed, applied_through, horizon, catalog)`, preceded
    /// by the `EXC` frames that this heartbeat's `applied_through` relies on.
    pub fn heartbeat<C: Clock>(&mut self, clock: &C) -> Result<(), SeqError> {
        let g = clock.read().raw;
        self.heartbeat_at(g, None)
    }

    /// A heartbeat with a wall-clock stamp ([`crate::wall`]): read the wall clock **first**, then
    /// the Sequencer clock, and append the heartbeat stamped with the wall reading's `earliest` (no
    /// stamp when the wall clock fails or exceeds `cfg`'s limit).
    pub fn heartbeat_stamped<C: Clock, W: WallClock + ?Sized>(
        &mut self,
        clock: &C,
        wall: &W,
        cfg: &WallConfig,
    ) -> Result<(), SeqError> {
        let stamp = cfg.read(wall).ok().map(|r| {
            #[cfg(feature = "mutations")]
            if self.mutations.wall_ignore_error {
                return r.midpoint();
            }
            r.earliest
        });
        let g = clock.read().raw;
        self.heartbeat_at(g, stamp)
    }

    fn heartbeat_at(&mut self, g: Nanos, wall: Option<Nanos>) -> Result<(), SeqError> {
        self.check_lease(g)?;
        self.note_epoch_start(g);
        let t = Tick::of(g, self.cfg.tau).0;
        // Per class: closed_c = max(tick(g) + L_c - 1, promised_c), never regresses.
        let mut class_closed = Vec::with_capacity(self.cfg.class_lead.len());
        for (c, l) in self.cfg.class_lead.iter().enumerate() {
            let cand = (t + l).checked_sub(1);
            let cc = match (cand, self.promised[c]) {
                (Some(x), Some(p)) => Tick(x.max(p.0)),
                (Some(x), None) => Tick(x),
                (None, Some(p)) => p,
                (None, None) => return Err(SeqError::ClockTooEarly),
            };
            class_closed.push(cc);
        }
        for (c, cc) in class_closed.iter().enumerate() {
            self.promised[c] = Some(*cc);
        }
        let closed = *class_closed.iter().min().expect("non-empty");
        self.except_stuck(g, closed);
        let applied_through = self.applied_through(closed);
        let mut horizon = Tick(t + self.l_max());
        #[cfg(feature = "mutations")]
        let (strengthen, blocks) = (
            !self.mutations.literal_horizon,
            !self.mutations.horizon_ignores_blocks,
        );
        #[cfg(not(feature = "mutations"))]
        let (strengthen, blocks) = (true, true);
        if strengthen && let Some(h) = self.highest_k {
            horizon = horizon.max(h);
        }
        if blocks && let Some(b) = self.highest_block {
            horizon = horizon.max(b);
        }
        let seq = self.bump_seq();
        self.outbox.push(Frame::Heartbeat {
            seq,
            g,
            closed,
            class_closed,
            applied_through,
            horizon,
            catalog: self.catalog,
            wall,
        });
        Ok(())
    }

    /// Except every omen still unresolved `t_exc` after `k·τ`, and renew the block of
    /// every excepted omen that `closed` came close to. Afterwards every block is `> closed`.
    fn except_stuck(&mut self, g: Nanos, closed: Tick) {
        let Some(t_exc) = self.cfg.t_exc else {
            return;
        };
        let tau = self.cfg.tau;
        let ahead = self.cfg.block_ahead;
        let mut out = Vec::new();
        for (id, p) in self.pending.iter_mut() {
            let stuck = p.block.is_some() || g >= p.k.start(tau).saturating_add(t_exc);
            if !stuck || p.block.is_some_and(|b| b.0 > closed.0 + ahead / 2) {
                continue;
            }
            let b = Tick(closed.0 + 1 + ahead);
            if p.block.is_some() {
                self.stats.exception_renewals += 1;
            } else {
                self.stats.exceptions += 1;
            }
            p.block = Some(b);
            out.push((*id, b, p.footprint.clone()));
        }
        for (id, b, footprint) in out {
            self.highest_block = Some(self.highest_block.map_or(b, |h| h.max(b)));
            let seq = self.bump_seq();
            // The footprint is re-sent: subscribers keep no per-omen state.
            self.outbox.push(Frame::Exception {
                seq,
                id,
                block: b,
                footprint,
            });
        }
    }
    /// Every registered omen with `g >= k * tau` that was not released yet. The caller
    /// sends `RELEASE(id)` to the owning Gate.
    pub fn releases<C: Clock>(&mut self, clock: &C) -> Vec<(RegId, Owner)> {
        let g = clock.read().raw;
        if self.check_lease(g).is_err() {
            return Vec::new();
        }
        let tau = self.cfg.tau;
        let mut out = Vec::new();
        for (id, p) in self.pending.iter_mut() {
            if !p.released && p.k.start(tau) <= g {
                p.released = true;
                out.push((*id, p.owner));
            }
        }
        out
    }

    /// Whether omen `id` may be released now, without marking it.
    pub fn is_releasable<C: Clock>(&self, clock: &C, id: RegId) -> bool {
        let g = clock.read().raw;
        self.check_lease(g).is_ok()
            && self
                .pending
                .get(&id)
                .is_some_and(|p| p.k.start(self.cfg.tau) <= g)
    }

    /// Release a single omen if allowed. Returns whether it was released.
    pub fn release_one<C: Clock>(&mut self, clock: &C, id: RegId) -> bool {
        if !self.is_releasable(clock, id) {
            return false;
        }
        let p = self.pending.get_mut(&id).expect("checked");
        let first = !p.released;
        p.released = true;
        first
    }

    /// Resolve an omen. The caller guarantees that either the Gate reported the end of the
    /// `COMMIT` (or that it never forwarded one), or that the backend that could forward it no
    /// longer exists.
    pub fn resolve(&mut self, id: RegId) -> bool {
        match self.pending.remove(&id) {
            Some(p) => {
                if p.block.is_some() {
                    self.stats.exceptions_resolved += 1;
                    let seq = self.bump_seq();
                    self.outbox.push(Frame::Resolved { seq, id });
                }
                true
            }
            None => false,
        }
    }

    /// Pending omens of a Gate (to resolve them when the Gate is unreachable).
    pub fn pending_of_gate(&self, gate: u32) -> Vec<(RegId, Owner)> {
        self.pending
            .iter()
            .filter(|(_, p)| p.owner.gate == gate)
            .map(|(id, p)| (*id, p.owner))
            .collect()
    }

    fn note_epoch_start(&mut self, g: Nanos) {
        if self.epoch_start.is_none() {
            self.epoch_start = Some(Tick::of(g, self.cfg.tau));
        }
    }

    /// Ticks are stored relative to the epoch start in 4-byte slots; the Sequencer must open a
    /// new epoch before `limit` ticks have passed in this one. Returns true when that time has
    /// come (the caller runs the epoch fence and [`Self::begin_epoch`]).
    pub fn must_change_epoch<C: Clock>(&self, clock: &C, limit: u64) -> bool {
        let t = Tick::of(clock.read().raw, self.cfg.tau);
        self.epoch_start
            .is_some_and(|s| t.0.saturating_sub(s.0) >= limit)
    }

    /// The catalog counter rises after a DDL.
    pub fn bump_catalog(&mut self) {
        self.catalog += 1;
    }

    /// Start epoch `e`. The caller must have completed the epoch fence (see [`crate::fence`])
    /// *before* calling this. All pending omens of the old epoch are dropped: after the fence
    /// their transactions are already visible or aborted.
    pub fn begin_epoch(&mut self, e: Epoch) {
        assert!(e > self.epoch, "epochs only grow");
        self.epoch = e;
        self.pending.clear();
        self.highest_k = None;
        self.highest_block = None;
        self.epoch_start = None;
        let seq = self.bump_seq();
        self.outbox.push(Frame::NewEpoch { seq, epoch: e });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{ClockReading, FixedClock};

    fn at(g: Nanos) -> FixedClock {
        FixedClock(ClockReading::raw(g))
    }

    fn seq(leads: Vec<u64>) -> Sequencer {
        Sequencer::new(SequencerConfig::new(10, leads), Epoch(1), 0)
    }

    #[test]
    fn registration_and_heartbeat_basic() {
        let mut s = seq(vec![2]);
        let fp = vec![Token::table(1)];
        let (id, k) = s
            .register(
                &at(50),
                ClassSet::single(ClassId(0)),
                fp.clone(),
                Owner::default(),
            )
            .unwrap();
        assert_eq!(k, Tick(7)); // tick 5 + L 2
        s.heartbeat(&at(55)).unwrap();
        let f = s.drain_frames();
        match &f[1] {
            Frame::Heartbeat {
                closed,
                applied_through,
                horizon,
                ..
            } => {
                assert_eq!(*closed, Tick(6)); // 5 + 2 - 1
                assert_eq!(*applied_through, Tick(6));
                assert_eq!(*horizon, Tick(7));
            }
            _ => panic!(),
        }
        // A later registration lands after the promise even if the clock says otherwise.
        let (_, k2) = s
            .register(&at(40), ClassSet::single(ClassId(0)), fp, Owner::default())
            .unwrap();
        assert_eq!(k2, Tick(7)); // max(4+2, 6+1)
        assert!(s.releases(&at(69)).is_empty());
        assert_eq!(s.releases(&at(70)).len(), 2);
        // applied_through is held by the lowest unresolved omen.
        s.heartbeat(&at(80)).unwrap();
        match s.drain_frames().last().unwrap() {
            Frame::Heartbeat {
                closed,
                applied_through,
                ..
            } => {
                assert_eq!(*closed, Tick(9));
                assert_eq!(*applied_through, Tick(6));
            }
            _ => panic!(),
        }
        assert!(s.resolve(id));
    }

    #[test]
    fn closed_never_regresses_when_lead_drops() {
        let mut s = seq(vec![5]);
        s.heartbeat(&at(100)).unwrap(); // closed = 10 + 5 - 1 = 14
        s.set_class_lead(ClassId(0), 0);
        s.heartbeat(&at(110)).unwrap(); // candidate 10, promise 14
        let f = s.drain_frames();
        match &f[1] {
            Frame::Heartbeat { closed, .. } => assert_eq!(*closed, Tick(14)),
            _ => panic!(),
        }
    }

    #[test]
    fn horizon_covers_registered_omens_after_lead_drop() {
        let mut s = seq(vec![3]);
        let (_, k) = s
            .register(
                &at(100),
                ClassSet::single(ClassId(0)),
                vec![Token::all()],
                Owner::default(),
            )
            .unwrap();
        assert_eq!(k, Tick(13));
        s.set_class_lead(ClassId(0), 1);
        s.heartbeat(&at(100)).unwrap();
        match s.drain_frames().last().unwrap() {
            Frame::Heartbeat { horizon, .. } => assert!(*horizon >= k),
            _ => panic!(),
        }
    }

    #[test]
    fn epoch_change_forced_before_tick_overflow() {
        let mut s = seq(vec![3]);
        let c = |g| FixedClock(ClockReading::raw(g));
        s.heartbeat(&c(80)).unwrap();
        assert!(!s.must_change_epoch(&c(80 + 10 * 99), 100));
        assert!(s.must_change_epoch(&c(80 + 10 * 100), 100));
        s.begin_epoch(Epoch(2));
        assert!(!s.must_change_epoch(&c(80 + 10 * 100), 100));
        s.heartbeat(&c(80 + 10 * 100)).unwrap();
        assert!(!s.must_change_epoch(&c(80 + 10 * 150), 100));
        assert!(s.must_change_epoch(&c(80 + 10 * 200), 100));
    }

    #[test]
    fn lease_stops_everything() {
        let mut s = seq(vec![1]);
        s.set_lease(Some(100));
        assert!(s.heartbeat(&at(100)).is_ok());
        assert_eq!(s.heartbeat(&at(101)), Err(SeqError::LeaseExpired));
        assert!(
            s.register(
                &at(101),
                ClassSet::single(ClassId(0)),
                vec![Token::all()],
                Owner::default()
            )
            .is_err()
        );
    }

    fn hb_of(f: &Frame) -> (Tick, Vec<Tick>, Tick, Tick) {
        match f {
            Frame::Heartbeat {
                closed,
                class_closed,
                applied_through,
                horizon,
                ..
            } => (*closed, class_closed.clone(), *applied_through, *horizon),
            _ => panic!("not a heartbeat: {f:?}"),
        }
    }

    /// Each class gets its own `closed_c`; a footprint touching both classes
    /// pays the larger lead and lands after both promises.
    #[test]
    fn per_class_closed_and_largest_lead() {
        let mut s = seq(vec![0, 4]);
        let (c0, c1) = (ClassId(0), ClassId(1));
        s.heartbeat(&at(100)).unwrap(); // tick 10
        let (closed, cc, _, _) = hb_of(s.drain_frames().last().unwrap());
        assert_eq!(cc, vec![Tick(9), Tick(13)]);
        assert_eq!(closed, Tick(9));
        // Class 0 alone: k = max(10 + 0, 9 + 1) = 10.
        let (_, k0) = s
            .register(
                &at(100),
                ClassSet::single(c0),
                vec![Token::table(1)],
                Owner::default(),
            )
            .unwrap();
        assert_eq!(k0, Tick(10));
        // Both classes: k = max(10 + 4, 13 + 1) = 14 > closed_1.
        let mut both = ClassSet::single(c0);
        both.insert(c1);
        let (_, k) = s
            .register(&at(100), both, vec![Token::table(2)], Owner::default())
            .unwrap();
        assert_eq!(k, Tick(14));
        // ALL: every class.
        let (_, ka) = s
            .register(
                &at(100),
                ClassSet::single(c0),
                vec![Token::all()],
                Owner::default(),
            )
            .unwrap();
        assert_eq!(ka, Tick(14));
        assert_eq!(
            s.pending().values().last().unwrap().classes,
            s.all_classes()
        );
    }

    /// A stuck omen is excepted, `applied_through` passes it, and every block stays above
    /// `closed`.
    #[test]
    fn exception_lets_applied_through_pass() {
        let mut s = Sequencer::new(
            SequencerConfig {
                t_exc: Some(20),
                block_ahead: 4,
                ..SequencerConfig::new(10, vec![1])
            },
            Epoch(1),
            0,
        );
        let fp = vec![Token::table(1)];
        let (id, k) = s
            .register(
                &at(100),
                ClassSet::single(ClassId(0)),
                fp.clone(),
                Owner::default(),
            )
            .unwrap();
        assert_eq!(k, Tick(11));
        s.heartbeat(&at(115)).unwrap(); // closed 11, held: aw = 10
        assert_eq!(hb_of(s.drain_frames().last().unwrap()).2, Tick(10));
        s.heartbeat(&at(130)).unwrap(); // 130 >= 110 + 20: excepted
        let f = s.drain_frames();
        match &f[0] {
            Frame::Exception {
                id: i,
                block,
                footprint,
                ..
            } => {
                assert_eq!(*i, id);
                assert_eq!(*footprint, fp);
                assert_eq!(*block, Tick(13 + 1 + 4));
            }
            other => panic!("{other:?}"),
        }
        let (closed, _, aw, horizon) = hb_of(&f[1]);
        assert_eq!((closed, aw), (Tick(13), Tick(13)));
        assert!(horizon >= Tick(18));
        // Renewed before closed reaches it.
        for g in (140..400).step_by(10) {
            s.heartbeat(&at(g)).unwrap();
            for fr in s.drain_frames() {
                if let Frame::Heartbeat { closed, .. } = fr {
                    let b = s.pending()[&id].block.unwrap();
                    assert!(b > closed);
                }
            }
        }
        assert!(s.resolve(id));
        assert!(matches!(s.drain_frames()[..], [Frame::Resolved { .. }]));
    }

    #[test]
    fn sequence_numbers_are_gap_free() {
        let mut s = seq(vec![1]);
        s.heartbeat(&at(10)).unwrap();
        s.register(
            &at(10),
            ClassSet::single(ClassId(0)),
            vec![Token::all()],
            Owner::default(),
        )
        .unwrap();
        s.begin_epoch(Epoch(2));
        s.heartbeat(&at(20)).unwrap();
        let seqs: Vec<u64> = s.drain_frames().iter().map(|f| f.seq()).collect();
        assert_eq!(seqs, vec![0, 1, 2, 3]);
    }

    #[test]
    fn config_frame_follows_its_omen() {
        let mut s = seq(vec![2]);
        s.heartbeat(&at(10)).unwrap();
        s.drain_frames();
        let notice = crate::quorum::ConfigNotice {
            version: 2,
            members: vec![],
            previous: vec![0, 1, 2],
            k: Tick(0),
        };
        let (id, n) = s
            .register_config(&at(10), Owner::default(), notice)
            .unwrap();
        let f = s.drain_frames();
        match &f[..] {
            [
                Frame::Omen {
                    id: oid,
                    k,
                    footprint,
                    ..
                },
                Frame::Config { notice, .. },
            ] => {
                assert_eq!(*oid, id);
                assert_eq!(footprint, &vec![Token::all()]);
                assert_eq!(notice.k, *k);
                assert_eq!(n.k, *k);
            }
            other => panic!("{other:?}"),
        }
    }
}
