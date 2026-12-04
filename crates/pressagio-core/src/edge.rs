//! Edge protocol state: applying the stream, serving and filling (the session layer lives in
//! `pressagio-edge`).
//!
//! The Edge keeps no values here: the cache maps keys to `(V, Entry)`; this module only
//! decides, from `Entry`, whether `V` may be served and how an entry is born.
//!
//! Concurrency obligation for implementations that serve from several threads: `check_serve`
//! must observe `closed` *before* reading the touch table, and frames must be applied in
//! order (omens before the `closed` of the following heartbeat is published). This
//! struct is single-threaded, so the obligation holds trivially here.

use crate::clock::{Clock, ClockReading};
use crate::frame::Frame;
use crate::time_bound::{Fenced, TimeBound, TimeConfig};
use crate::token::Token;
use crate::touch::TouchTable;
use crate::types::{ClassSet, Epoch, MAX_CLASSES, Nanos, Tick};
use crate::wall::{WallClock, WallConfig, WallError, wall_upper};

/// Deliberately broken behaviors, compiled only for the mutation tests.
#[cfg(feature = "mutations")]
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct EdgeMutations {
    /// Ignore the join floor: fill with any `applied_through`, serve entries with `c < floor`.
    pub skip_join_floor: bool,
    /// A reset does not invalidate fills in flight: a fill started before a reset is still
    /// stored, and serving does not check `c >= floor`.
    pub literal_reset_fills: bool,
    /// Ignore the second largest tick: serve whenever the largest tick is still in the future.
    pub two_tick_ignore_second: bool,
    /// `EXC` frames are ignored (tokens not blocked).
    pub exc_no_block: bool,
    /// Condition 2 and recertification use the largest `closed_c` of the stream instead of
    /// those of the entry's classes.
    pub max_class_closed: bool,
    /// The wall anchor uses the reading's midpoint instead of `latest` (the declared error
    /// bound is ignored).
    pub wall_ignore_error: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct EdgeConfig {
    pub tau: Nanos,
    pub time: TimeConfig,
}

/// Why the Edge had to drop its state and resubscribe.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Resync {
    /// Sequence number gap (lost frame) or frame before subscription.
    Gap { expected: Option<u64>, got: u64 },
    /// `HB.g > U_E(now)`: the bound on clock rates was violated.
    ClockViolation,
}

/// A cache entry's certificate `(T, c)` plus the context it is valid in.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Entry {
    /// Tokens `T(q)` of the command.
    pub tokens: Vec<Token>,
    /// Lead classes of every relation the command reads; empty = use the global `closed`.
    pub classes: ClassSet,
    /// Certified up to tick `c`.
    pub c: Tick,
    pub epoch: Epoch,
    pub catalog: u64,
    /// Generation of the Edge state the entry was born in; `None` for imported entries
    /// (backpacks), which rely on `c >= floor` alone.
    pub generation: Option<u64>,
    /// With a quorum of announcers, the entry of every lane (its own `c`, epoch, catalog and
    /// generation), `None` where the lane gave no ticket. The fields above are then unused by
    /// the serve check: the Edge decides by [`crate::quorum::edge_quorum_ok`].
    pub lanes: Option<std::sync::Arc<[Option<Entry>]>>,
}

/// Ticket of a fill in flight: `applied_through` read *before* the query is sent.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FillTicket {
    pub c: Tick,
    pub epoch: Epoch,
    pub catalog: u64,
    pub generation: u64,
    /// With a quorum of announcers: the ticket of every lane, all read before the query is sent.
    pub lanes: Option<std::sync::Arc<[Option<FillTicket>]>>,
}

/// Why a read could not be served locally (metrics: misses by serve condition).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum MissReason {
    /// Condition 1: fenced.
    Fenced(Fenced),
    /// Condition 1: not subscribed / no heartbeat yet / epoch, catalog or generation differ /
    /// `c < floor`.
    Context,
    /// Condition 3: a token was touched after `c`.
    Touched,
}

/// Decision of the serve check.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ServeDecision {
    /// Serve `V`; the entry may be recertified to `c <- recertify_to`.
    Hit {
        recertify_to: Tick,
    },
    /// Condition 2 fails: `closed < target`. Waiting (up to `w_max`) is allowed.
    Wait {
        closed: Option<Tick>,
        target: Tick,
    },
    Miss(MissReason),
}

/// Edge protocol state.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Edge<T: TouchTable> {
    cfg: EdgeConfig,
    epoch: Option<Epoch>,
    catalog: Option<u64>,
    generation: u64,
    expected_seq: Option<u64>,
    floor: Option<Tick>,
    closed: Option<Tick>,
    /// `closed_c` per class, from the last heartbeat.
    class_closed: Vec<Tick>,
    applied_through: Option<Tick>,
    /// `(g, earliest)` of the newest applied heartbeat that carried a wall stamp.
    wall_stamp: Option<(Nanos, Nanos)>,
    touch: T,
    time: TimeBound,
    #[cfg(feature = "mutations")]
    pub mutations: EdgeMutations,
}

impl<T: TouchTable> Edge<T> {
    pub fn new(cfg: EdgeConfig, touch: T) -> Self {
        let time = TimeBound::new(cfg.time);
        Edge {
            cfg,
            epoch: None,
            catalog: None,
            generation: 0,
            expected_seq: None,
            floor: None,
            closed: None,
            class_closed: Vec::new(),
            applied_through: None,
            wall_stamp: None,
            touch,
            time,
            #[cfg(feature = "mutations")]
            mutations: EdgeMutations::default(),
        }
    }

    pub fn epoch(&self) -> Option<Epoch> {
        self.epoch
    }
    pub fn floor(&self) -> Option<Tick> {
        self.floor
    }
    pub fn closed(&self) -> Option<Tick> {
        self.closed
    }
    /// `closed_c` per class from the last heartbeat (empty before the first one).
    pub fn class_closed(&self) -> &[Tick] {
        &self.class_closed
    }
    pub fn applied_through(&self) -> Option<Tick> {
        self.applied_through
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn catalog(&self) -> Option<u64> {
        self.catalog
    }
    /// τ announced by the Sequencer at subscription (before [`Self::subscribe`]).
    pub fn set_tau(&mut self, tau: Nanos) {
        self.cfg.tau = tau;
    }
    pub fn tau(&self) -> Nanos {
        self.cfg.tau
    }
    pub fn subscribed(&self) -> bool {
        self.expected_seq.is_some()
    }
    pub fn touch(&self) -> &T {
        &self.touch
    }
    pub fn time(&self) -> &TimeBound {
        &self.time
    }
    pub fn time_mut(&mut self) -> &mut TimeBound {
        &mut self.time
    }

    /// `(g, earliest)` of the newest applied wall-stamped heartbeat.
    pub fn wall_stamp(&self) -> Option<(Nanos, Nanos)> {
        self.wall_stamp
    }

    /// Wall-clock anchor ([`crate::wall`]): read the local clock `s` **first**, then the wall
    /// clock, and install the anchor `(g_a + ⌈max(0, latest − earliest_a)(1 + ρ)⌉, s)` from the
    /// newest stamp. On any failure (no stamp, unsynchronized clock, declared error or stamp age
    /// above the limits) the wall anchor is dropped: an Edge without another valid bound is
    /// fenced.
    pub fn refresh_wall<C: Clock, W: WallClock + ?Sized>(
        &mut self,
        clock: &C,
        wall: &W,
        cfg: &WallConfig,
    ) -> Result<(), WallError> {
        let s = clock.read();
        let r = (|| {
            let (g_a, earliest_a) = self.wall_stamp.ok_or(WallError::NoStamp)?;
            let w = cfg.read(wall)?;
            #[cfg(feature = "mutations")]
            let latest = if self.mutations.wall_ignore_error {
                w.midpoint()
            } else {
                w.latest
            };
            #[cfg(not(feature = "mutations"))]
            let latest = w.latest;
            if latest.saturating_sub(earliest_a) > cfg.max_stamp_age {
                return Err(WallError::StampTooOld);
            }
            let tc = self.time.config();
            Ok(wall_upper(g_a, earliest_a, latest, tc.rho_num, tc.rho_den))
        })();
        match r {
            Ok(g) => {
                self.time.install_wall(g, s);
                Ok(())
            }
            Err(e) => {
                self.time.fail_wall();
                Err(e)
            }
        }
    }

    fn skip_join_floor(&self) -> bool {
        #[cfg(feature = "mutations")]
        {
            self.mutations.skip_join_floor
        }
        #[cfg(not(feature = "mutations"))]
        {
            false
        }
    }

    fn literal_reset(&self) -> bool {
        #[cfg(feature = "mutations")]
        {
            self.mutations.literal_reset_fills
        }
        #[cfg(not(feature = "mutations"))]
        {
            false
        }
    }

    /// Zero everything (touches, marks, floor) and become unsubscribed. Every entry and
    /// every fill in flight born before this call is invalidated (generation bump).
    pub fn reset(&mut self) {
        self.touch.clear();
        self.epoch = None;
        self.catalog = None;
        self.expected_seq = None;
        self.floor = None;
        self.closed = None;
        self.class_closed.clear();
        self.applied_through = None;
        // A stamp relates the wall clock to *this* stream's `g`; a new subscription may follow
        // another Sequencer (another clock).
        self.wall_stamp = None;
        self.time.fail_wall_if_derived();
        self.generation += 1;
    }

    /// Sequence number of the next frame expected, when subscribed.
    pub fn expected_seq(&self) -> Option<u64> {
        self.expected_seq
    }

    /// Lower the expected sequence number by `delta` (with the stream's frames shifted alike;
    /// see [`crate::sequencer::Sequencer::shift_seq`]).
    pub fn shift_seq(&mut self, delta: u64) {
        if let Some(e) = &mut self.expected_seq {
            *e -= delta;
        }
    }

    /// (Re)subscribe: the first frame we will receive has sequence number `next_seq`, and the
    /// stream is currently in `epoch` (from the subscription handshake). Resets first.
    pub fn subscribe(&mut self, next_seq: u64, epoch: Epoch) {
        self.reset();
        self.expected_seq = Some(next_seq);
        self.epoch = Some(epoch);
    }

    /// Apply one frame; `now` is the local clock read *at reception*. On `Err`, the Edge has
    /// already reset itself and must resubscribe.
    pub fn on_frame(&mut self, f: &Frame, now: ClockReading) -> Result<(), Resync> {
        let got = f.seq();
        if self.expected_seq != Some(got) {
            let expected = self.expected_seq;
            self.reset();
            return Err(Resync::Gap { expected, got });
        }
        match f {
            Frame::Omen { k, footprint, .. } => {
                for x in footprint {
                    self.touch.bump(*x, *k);
                }
            }
            Frame::Exception {
                block, footprint, ..
            } => {
                // Block every token of the stuck omen above any `applied_through` that may
                // pass it.
                #[cfg(feature = "mutations")]
                let ignore = self.mutations.exc_no_block;
                #[cfg(not(feature = "mutations"))]
                let ignore = false;
                if !ignore {
                    for x in footprint {
                        self.touch.block(*x, *block);
                    }
                }
            }
            // Membership changes: the Edge's configuration bookkeeping is outside the lane core
            // (the `CFG(V)` omen before it already touched `ALL`).
            Frame::Resolved { .. } | Frame::Config { .. } => {}
            Frame::Heartbeat {
                g,
                closed,
                class_closed,
                applied_through,
                horizon,
                catalog,
                wall,
                ..
            } => {
                // A heartbeat from the future means the clock bound (rates or wall clock) was
                // violated.
                if let Ok(u) = self.time.upper(now)
                    && *g > u
                {
                    self.reset();
                    self.time.clear();
                    return Err(Resync::ClockViolation);
                }
                // The floor is the horizon of the first heartbeat after subscribing.
                if self.floor.is_none() {
                    self.floor = Some(*horizon);
                }
                // Publish only after every preceding omen was applied (they were, in order).
                self.closed = Some(self.closed.map_or(*closed, |c| c.max(*closed)));
                if self.class_closed.len() == class_closed.len() {
                    for (a, b) in self.class_closed.iter_mut().zip(class_closed) {
                        *a = (*a).max(*b);
                    }
                } else {
                    self.class_closed = class_closed.clone();
                }
                self.applied_through = Some(
                    self.applied_through
                        .map_or(*applied_through, |a| a.max(*applied_through)),
                );
                self.catalog = Some(*catalog);
                if let Some(w) = wall {
                    self.wall_stamp = Some((*g, *w));
                }
            }
            Frame::NewEpoch { epoch, .. } => {
                // New epoch: zero everything; keep the subscription (the stream continues).
                let next = got + 1;
                self.reset();
                self.expected_seq = Some(next);
                self.epoch = Some(*epoch);
                return Ok(());
            }
        }
        self.expected_seq = Some(got + 1);
        Ok(())
    }

    /// Start a fill. Must be called **before** the `Query`/`Bind` is sent. Returns
    /// `None` when the result may not be cached (no heartbeat yet, or `applied_through < floor`).
    pub fn begin_fill(&self) -> Option<FillTicket> {
        let epoch = self.epoch?;
        let catalog = self.catalog?;
        let floor = self.floor?;
        let aw = self.applied_through?;
        if aw < floor && !self.skip_join_floor() {
            return None;
        }
        Some(FillTicket {
            c: aw,
            epoch,
            catalog,
            generation: self.generation,
            lanes: None,
        })
    }

    /// The complete result arrived; build the entry `(T, c = applied_through read before)`.
    /// Returns `None` if the Edge was reset or changed epoch meanwhile (a reset invalidates
    /// fills in flight too).
    pub fn complete_fill(
        &self,
        t: FillTicket,
        tokens: Vec<Token>,
        classes: ClassSet,
    ) -> Option<Entry> {
        if (t.generation != self.generation || Some(t.epoch) != self.epoch) && !self.literal_reset()
        {
            return None;
        }
        let mut tokens = tokens;
        tokens.sort_unstable();
        tokens.dedup();
        Some(Entry {
            tokens,
            classes,
            c: t.c,
            epoch: t.epoch,
            catalog: t.catalog,
            generation: Some(t.generation),
            lanes: None,
        })
    }

    /// `target = tick(U_E(t0))`, or why the Edge is fenced.
    pub fn target(&self, t0: ClockReading) -> Result<Tick, Fenced> {
        Ok(Tick::of(self.time.upper(t0)?, self.cfg.tau))
    }

    /// The marks the serve check reads, at local reading `t0`.
    pub fn marks(&self, t0: ClockReading) -> Marks {
        let mut class_closed = [None; MAX_CLASSES];
        for (i, c) in self.class_closed.iter().enumerate() {
            class_closed[i] = Some(*c);
        }
        Marks {
            target: self.target(t0),
            epoch: self.epoch,
            catalog: self.catalog,
            floor: self.floor,
            closed: self.closed,
            class_closed,
            generation: self.generation,
        }
    }

    fn mutation_flags(&self) -> Flags {
        #[cfg(feature = "mutations")]
        {
            Flags {
                literal_reset: self.mutations.literal_reset_fills,
                skip_join_floor: self.mutations.skip_join_floor,
                two_tick_ignore_second: self.mutations.two_tick_ignore_second,
                max_class_closed: self.mutations.max_class_closed,
            }
        }
        #[cfg(not(feature = "mutations"))]
        {
            Flags::default()
        }
    }

    /// Serve check. `t0` is the local clock read **after** the request arrived.
    pub fn check_serve(&self, e: &Entry, t0: ClockReading) -> ServeDecision {
        serve_decision(
            &self.marks(t0),
            e,
            |x| self.touch.top2(x),
            self.mutation_flags(),
        )
    }

    /// Draft: may `e` be answered speculatively? Only when condition 2 is
    /// what fails: conditions 1 and 3 must hold with the Edge's current table. The answer is
    /// not certified; the request must be verified by a certifier ([`Self::certify`]) before
    /// any external effect.
    pub fn check_draft(&self, e: &Entry, t0: ClockReading) -> DraftDecision {
        draft(
            &self.marks(t0),
            e,
            |x| self.touch.get(x),
            self.mutation_flags(),
        )
    }

    /// "Validate since `c`" on a certifier: the serve check at the certifier's own reading
    /// `t0` (read after the request arrived) for every item, which must carry
    /// `generation: None` (they were filled elsewhere). `Ok` means every item is current at
    /// `t0`, hence the drafts are consistent with a read of the primary at `t0`.
    pub fn certify(&self, items: &[Entry], t0: ClockReading) -> Certify {
        certify(
            &self.marks(t0),
            items,
            |x| self.touch.top2(x),
            self.mutation_flags(),
        )
    }
}

/// Mutation switches of the serve check (always false outside the model's mutation tests).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Flags {
    pub literal_reset: bool,
    pub skip_join_floor: bool,
    pub two_tick_ignore_second: bool,
    pub max_class_closed: bool,
}

/// Decision of [`Edge::check_draft`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum DraftDecision {
    /// Conditions 1 and 3 hold: answer as a draft (to be verified).
    Draft,
    /// Condition 2 holds too: an ordinary hit (no draft needed).
    Hit,
    Miss(MissReason),
}

/// Decision of [`Edge::certify`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Certify {
    Ok,
    /// Some item's classes are not closed up to the target yet: wait (up to `w_max`).
    Wait,
    /// Some item is stale (or out of context): the drafts must be thrown away.
    Fail,
}

/// [`Edge::check_draft`] over `marks`.
pub fn draft(m: &Marks, e: &Entry, touch: impl Fn(Token) -> Tick, f: Flags) -> DraftDecision {
    match serve_decision(m, e, |x| (touch(x), touch(x)), f) {
        ServeDecision::Hit { .. } => DraftDecision::Hit,
        ServeDecision::Miss(r) => DraftDecision::Miss(r),
        ServeDecision::Wait { .. } => {
            let all = Token::all();
            if touch(all) > e.c || e.tokens.iter().any(|x| touch(*x) > e.c) {
                DraftDecision::Miss(MissReason::Touched)
            } else {
                DraftDecision::Draft
            }
        }
    }
}

/// [`Edge::certify`] over `marks`.
pub fn certify(
    m: &Marks,
    items: &[Entry],
    touch: impl Fn(Token) -> (Tick, Tick),
    f: Flags,
) -> Certify {
    let mut wait = false;
    for e in items {
        // Items come from another Edge: only `c >= floor` ties them to this view.
        let mut e = e.clone();
        e.generation = None;
        match serve_decision(m, &e, &touch, f) {
            ServeDecision::Hit { .. } => {}
            ServeDecision::Wait { .. } => wait = true,
            ServeDecision::Miss(_) => return Certify::Fail,
        }
    }
    if wait { Certify::Wait } else { Certify::Ok }
}

/// The state the serve check reads, taken at one instant: by [`Edge::check_serve`] under its
/// lock, or by a pod from its node agent's shared memory (`pressagio-shm`, which reads `closed`
/// before the touch table and validates the rest with a sequence lock).
#[derive(Clone, Copy, Debug)]
pub struct Marks {
    /// `tick(U_E(t0))`, or why the Edge is fenced.
    pub target: Result<Tick, Fenced>,
    pub epoch: Option<Epoch>,
    pub catalog: Option<u64>,
    pub floor: Option<Tick>,
    pub closed: Option<Tick>,
    /// `closed_c` per class; `None` beyond the stream's classes.
    pub class_closed: [Option<Tick>; MAX_CLASSES],
    pub generation: u64,
}

/// An entry depends on a lead class the stream does not carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownClass;

impl Marks {
    /// `min_{c in classes} closed_c` (serve condition 2, per class); the global `closed` for an
    /// entry without classes.
    pub fn closed_for(
        &self,
        classes: ClassSet,
        max_mutation: bool,
    ) -> Result<Option<Tick>, UnknownClass> {
        if classes.is_empty() || self.class_closed[0].is_none() {
            return Ok(self.closed);
        }
        let mut out: Option<Tick> = None;
        for c in classes.iter() {
            let v = self.class_closed[c.0 as usize].ok_or(UnknownClass)?;
            out = Some(match out {
                None => v,
                Some(o) if max_mutation => o.max(v),
                Some(o) => o.min(v),
            });
        }
        if max_mutation {
            out = self.class_closed.iter().flatten().copied().max();
        }
        Ok(out)
    }
}

/// The serve check over `marks` and a touch table giving the two largest ticks per token. `f` holds
/// mutation switches (always false outside the model's mutation tests).
pub fn serve_decision(
    m: &Marks,
    e: &Entry,
    touch: impl Fn(Token) -> (Tick, Tick),
    f: Flags,
) -> ServeDecision {
    let (literal_reset, skip_join_floor) = (f.literal_reset, f.skip_join_floor);
    // Condition 1.
    let target = match m.target {
        Ok(t) => t,
        Err(f) => return ServeDecision::Miss(MissReason::Fenced(f)),
    };
    let (Some(epoch), Some(catalog), Some(floor)) = (m.epoch, m.catalog, m.floor) else {
        return ServeDecision::Miss(MissReason::Context);
    };
    if e.epoch != epoch || e.catalog != catalog {
        return ServeDecision::Miss(MissReason::Context);
    }
    if !literal_reset {
        if let Some(g) = e.generation
            && g != m.generation
        {
            return ServeDecision::Miss(MissReason::Context);
        }
        // Stricter than the literal serve rule: the safety proof needs `c >= floor`.
        if e.c < floor && !skip_join_floor {
            return ServeDecision::Miss(MissReason::Context);
        }
    }
    // Condition 2, per class.
    let Ok(closed) = m.closed_for(e.classes, f.max_class_closed) else {
        return ServeDecision::Miss(MissReason::Context);
    };
    let closed = match closed {
        Some(c) if c >= target => c,
        other => {
            // Wait-or-go (docs/DESIGN-DECISIONS.md, "Wait-or-go"): waiting only helps if condition 3 can still hold
            // once `closed` reaches the target. Touches never go down, so a token whose newest
            // omen is above `c` and already due (`t1 <= target`), or whose second newest is
            // above `c`, fails condition 3 whatever arrives next: go to the database now
            // instead of waiting to find that out.
            if certainly_touched(e, target, &touch, f) {
                return ServeDecision::Miss(MissReason::Touched);
            }
            return ServeDecision::Wait {
                closed: other,
                target,
            };
        }
    };
    // Condition 3, with two ticks per token: a token whose largest tick is still in the future
    // (`> target`, so its omen cannot be visible yet) is current if its second largest tick is
    // `<= c`; recertification then stops below that future tick.
    let mut recert = closed.max(e.c);
    let all = Token::all();
    for x in std::iter::once(all).chain(e.tokens.iter().copied()) {
        let (t1, t2) = touch(x);
        if t1 <= e.c {
            continue;
        }
        if t1 > target && (t2 <= e.c || f.two_tick_ignore_second) {
            recert = recert.min(Tick(t1.0 - 1));
            continue;
        }
        return ServeDecision::Miss(MissReason::Touched);
    }
    ServeDecision::Hit {
        recertify_to: recert.max(e.c),
    }
}

/// Condition 3 fails for `e` at `target` whatever frames are applied next. Every tick of the
/// table only grows (frame application, `EXC` blocks included), so a largest tick above `c` stays above `c`,
/// and so does a second largest; a largest tick `<= target` either stays or is replaced by a
/// larger one, which makes it the second largest.
pub fn certainly_touched(
    e: &Entry,
    target: Tick,
    touch: impl Fn(Token) -> (Tick, Tick),
    f: Flags,
) -> bool {
    std::iter::once(Token::all())
        .chain(e.tokens.iter().copied())
        .any(|x| {
            let (t1, t2) = touch(x);
            t1 > e.c && (t1 <= target || (t2 > e.c && !f.two_tick_ignore_second))
        })
}

/// One lane's certificate of an entry: `(lane, epoch, c, catalog)`.
pub type LaneCertificate = (u64, Epoch, Tick, u64);

/// The per-lane entries of imported certificates (no generation); `None` without any (one
/// Sequencer). A lane named twice, or out of range, makes the whole set unusable: no lane
/// counts (fail closed).
pub fn lane_entries(
    tokens: &[Token],
    classes: ClassSet,
    certs: impl Iterator<Item = LaneCertificate>,
) -> Option<std::sync::Arc<[Option<Entry>]>> {
    let mut v: Vec<Option<Entry>> = vec![None; crate::quorum::MAX_LANES];
    let mut any = false;
    for (lane, epoch, c, catalog) in certs {
        any = true;
        let i = lane as usize;
        if i >= v.len() || v[i].is_some() {
            return Some(vec![None; crate::quorum::MAX_LANES].into());
        }
        v[i] = Some(Entry {
            tokens: tokens.to_vec(),
            classes,
            c,
            epoch,
            catalog,
            generation: None,
            lanes: None,
        });
    }
    any.then(|| v.into())
}

/// The certificates of an entry's lanes.
pub fn lane_certs(e: &Entry) -> Vec<LaneCertificate> {
    e.lanes
        .iter()
        .flat_map(|l| l.iter().enumerate())
        .filter_map(|(i, l)| l.as_ref().map(|l| (i as u64, l.epoch, l.c, l.catalog)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::touch::ExactTouch;

    fn edge() -> Edge<ExactTouch> {
        Edge::new(
            EdgeConfig {
                tau: 10,
                time: TimeConfig {
                    rho_num: 0,
                    rho_den: 1,
                    p_max: 1000,
                    boot_jump_max: 0,
                },
            },
            ExactTouch::new(),
        )
    }

    fn hb(seq: u64, g: u64, closed: u64, aw: u64, horizon: u64) -> Frame {
        Frame::Heartbeat {
            seq,
            g,
            closed: Tick(closed),
            class_closed: vec![Tick(closed)],
            applied_through: Tick(aw),
            horizon: Tick(horizon),
            catalog: 0,
            wall: None,
        }
    }

    #[test]
    fn fill_requires_floor_and_serve_checks_touch() {
        let mut e = edge();
        let n = e.time_mut().start_ping(ClockReading::raw(0));
        e.time_mut().on_pong(n, 100);
        e.subscribe(0, Epoch(1));
        e.on_frame(&hb(0, 100, 10, 9, 12), ClockReading::raw(0))
            .unwrap();
        assert_eq!(e.floor(), Some(Tick(12)));
        assert!(e.begin_fill().is_none(), "aw 9 < floor 12");
        e.on_frame(&hb(1, 100, 13, 12, 14), ClockReading::raw(0))
            .unwrap();
        let t = e.begin_fill().unwrap();
        let x = Token::pk(1, "1");
        let entry = e.complete_fill(t, vec![x], ClassSet::EMPTY).unwrap();
        assert_eq!(entry.c, Tick(12));
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(0)),
            ServeDecision::Hit {
                recertify_to: Tick(13)
            }
        );
        // target = tick(100 + 40) = 14 > closed 13 -> wait.
        assert!(matches!(
            e.check_serve(&entry, ClockReading::raw(40)),
            ServeDecision::Wait { .. }
        ));
        e.on_frame(
            &Frame::Omen {
                seq: 2,
                id: crate::RegId(0),
                k: Tick(13),
                classes: ClassSet::single(crate::ClassId(0)),
                footprint: vec![x],
            },
            ClockReading::raw(0),
        )
        .unwrap();
        // The omen's tick 13 is still after the target 10.
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(0)),
            ServeDecision::Hit {
                recertify_to: Tick(12)
            }
        );
        e.on_frame(&hb(3, 130, 13, 12, 14), ClockReading::raw(30))
            .unwrap();
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(30)),
            ServeDecision::Miss(MissReason::Touched)
        );
    }

    fn hb2(seq: u64, cc: [u64; 2], aw: u64, horizon: u64) -> Frame {
        Frame::Heartbeat {
            seq,
            g: 100,
            closed: Tick(cc[0].min(cc[1])),
            class_closed: vec![Tick(cc[0]), Tick(cc[1])],
            applied_through: Tick(aw),
            horizon: Tick(horizon),
            catalog: 0,
            wall: None,
        }
    }

    fn pinged() -> Edge<ExactTouch> {
        let mut e = edge();
        let n = e.time_mut().start_ping(ClockReading::raw(0));
        e.time_mut().on_pong(n, 100);
        e
    }

    /// An entry of the long-lead class is served without waiting for the `L = 0` class.
    #[test]
    fn per_class_condition_two() {
        let mut e = pinged();
        e.subscribe(0, Epoch(1));
        // target = tick(100) = 10; closed_0 = 9 (L = 0), closed_1 = 13.
        e.on_frame(&hb2(0, [9, 13], 9, 9), ClockReading::raw(0))
            .unwrap();
        let x = Token::pk(2, "1");
        let cold = e
            .complete_fill(
                e.begin_fill().unwrap(),
                vec![x],
                ClassSet::single(crate::ClassId(1)),
            )
            .unwrap();
        assert_eq!(
            e.check_serve(&cold, ClockReading::raw(0)),
            ServeDecision::Hit {
                recertify_to: Tick(13)
            }
        );
        let hot = Entry {
            classes: ClassSet::single(crate::ClassId(0)),
            ..cold.clone()
        };
        assert!(matches!(
            e.check_serve(&hot, ClockReading::raw(0)),
            ServeDecision::Wait { .. }
        ));
        // Both classes: the smaller closed.
        let both = Entry {
            classes: ClassSet(0b11),
            ..cold.clone()
        };
        assert!(matches!(
            e.check_serve(&both, ClockReading::raw(0)),
            ServeDecision::Wait { .. }
        ));
        // A class the stream does not have: out of context.
        let unknown = Entry {
            classes: ClassSet(0b100),
            ..cold
        };
        assert_eq!(
            e.check_serve(&unknown, ClockReading::raw(0)),
            ServeDecision::Miss(MissReason::Context)
        );
    }

    fn omen(seq: u64, k: u64, x: Token) -> Frame {
        Frame::Omen {
            seq,
            id: crate::RegId(seq),
            k: Tick(k),
            classes: ClassSet::single(crate::ClassId(0)),
            footprint: vec![x],
        }
    }

    /// One omen whose tick is still in the future does not invalidate; two do.
    #[test]
    fn two_ticks_serve_through_one_future_omen() {
        let mut e = pinged();
        e.subscribe(0, Epoch(1));
        e.on_frame(&hb(0, 100, 30, 12, 12), ClockReading::raw(0))
            .unwrap();
        let x = Token::pk(1, "1");
        let entry = e
            .complete_fill(e.begin_fill().unwrap(), vec![x], ClassSet::EMPTY)
            .unwrap();
        // target = 10; an omen at 25 (future).
        e.on_frame(&omen(1, 25, x), ClockReading::raw(0)).unwrap();
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(0)),
            ServeDecision::Hit {
                recertify_to: Tick(24)
            }
        );
        // Not once the target passes it.
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(160)),
            ServeDecision::Miss(MissReason::Touched)
        );
        // A second omen above c (even in the future): refuse.
        e.on_frame(&omen(2, 20, x), ClockReading::raw(0)).unwrap();
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(0)),
            ServeDecision::Miss(MissReason::Touched)
        );
    }

    /// An exception block is never served through, even with a second tick at or below `c`.
    #[test]
    fn exception_blocks_tokens() {
        let mut e = pinged();
        e.subscribe(0, Epoch(1));
        e.on_frame(&hb(0, 100, 30, 12, 12), ClockReading::raw(0))
            .unwrap();
        let x = Token::pk(1, "1");
        let entry = e
            .complete_fill(e.begin_fill().unwrap(), vec![x], ClassSet::EMPTY)
            .unwrap();
        e.on_frame(
            &Frame::Exception {
                seq: 1,
                id: crate::RegId(7),
                block: Tick(40),
                footprint: vec![x],
            },
            ClockReading::raw(0),
        )
        .unwrap();
        assert_eq!(
            e.check_serve(&entry, ClockReading::raw(0)),
            ServeDecision::Miss(MissReason::Touched)
        );
    }

    #[test]
    fn draft_then_certify() {
        let mut e = pinged();
        e.subscribe(0, Epoch(1));
        e.on_frame(&hb(0, 100, 10, 10, 10), ClockReading::raw(0))
            .unwrap();
        let x = Token::pk(1, "1");
        let entry = e
            .complete_fill(e.begin_fill().unwrap(), vec![x], ClassSet::EMPTY)
            .unwrap();
        // target 14 > closed 10: a draft, not a hit.
        assert_eq!(
            e.check_draft(&entry, ClockReading::raw(40)),
            DraftDecision::Draft
        );
        assert_eq!(
            e.certify(std::slice::from_ref(&entry), ClockReading::raw(40)),
            Certify::Wait
        );
        let n = e.time_mut().start_ping(ClockReading::raw(40));
        e.time_mut().on_pong(n, 140);
        e.on_frame(&hb(1, 140, 14, 14, 10), ClockReading::raw(40))
            .unwrap();
        assert_eq!(
            e.certify(std::slice::from_ref(&entry), ClockReading::raw(40)),
            Certify::Ok
        );
        e.on_frame(&omen(2, 13, x), ClockReading::raw(0)).unwrap();
        assert_eq!(
            e.certify(std::slice::from_ref(&entry), ClockReading::raw(40)),
            Certify::Fail
        );
        assert_eq!(
            e.check_draft(&entry, ClockReading::raw(40)),
            DraftDecision::Miss(MissReason::Touched)
        );
    }

    #[test]
    fn gap_resets_and_invalidates_fills() {
        let mut e = edge();
        e.subscribe(5, Epoch(1));
        e.on_frame(&hb(5, 100, 13, 13, 13), ClockReading::raw(0))
            .unwrap();
        let t = e.begin_fill().unwrap();
        let r = e.on_frame(&hb(7, 100, 13, 13, 13), ClockReading::raw(0));
        assert!(matches!(r, Err(Resync::Gap { .. })));
        assert!(!e.subscribed());
        e.subscribe(8, Epoch(1));
        assert!(e.complete_fill(t, vec![], ClassSet::EMPTY).is_none());
    }

    #[test]
    fn heartbeat_from_future_is_clock_violation() {
        let mut e = edge();
        let n = e.time_mut().start_ping(ClockReading::raw(0));
        e.time_mut().on_pong(n, 100);
        e.subscribe(0, Epoch(1));
        let r = e.on_frame(&hb(0, 200, 13, 13, 13), ClockReading::raw(50));
        assert_eq!(r, Err(Resync::ClockViolation));
        assert!(e.time().upper(ClockReading::raw(50)).is_err());
    }

    /// A far Edge without pings bounds `g` from wall clocks; a long-lead class is
    /// served without waiting; a declared error above the limit, an unsynchronized clock or
    /// an old stamp fences it (fail closed).
    #[test]
    fn far_edge_wall_bound() {
        use crate::clock::FixedClock;
        use crate::wall::{FixedWall, WallConfig, WallError, WallReading};
        let mut e = edge();
        e.subscribe(0, Epoch(1));
        let cfg = WallConfig {
            max_error: 5,
            max_stamp_age: 500,
        };
        let local = |t| FixedClock(ClockReading::raw(t));
        // No stamp yet: fenced.
        let w = FixedWall(Ok(WallReading::around(1_000_100, 3)));
        assert_eq!(e.refresh_wall(&local(0), &w, &cfg), Err(WallError::NoStamp));
        assert_eq!(e.target(ClockReading::raw(0)), Err(Fenced::WallClock));
        // HB with g = 100 stamped earliest = 1_000_000 - 3 (wall read just before g); class 1
        // has closed 40 (long lead), class 0 closed 9.
        let mut f = hb2(0, [9, 40], 9, 9);
        if let Frame::Heartbeat { wall, .. } = &mut f {
            *wall = Some(1_000_000 - 3);
        }
        e.on_frame(&f, ClockReading::raw(0)).unwrap();
        // 80 ns of true time later (the frame took that long to arrive), wall reads
        // 1_000_080 ± 3: G = 100 + (1_000_083 - 999_997) = 186 (rho 0).
        let w = FixedWall(Ok(WallReading::around(1_000_080, 3)));
        e.refresh_wall(&local(0), &w, &cfg).unwrap();
        assert_eq!(e.time().upper(ClockReading::raw(0)), Ok(186));
        let x = Token::pk(2, "1");
        let long = e
            .complete_fill(
                e.begin_fill().unwrap(),
                vec![x],
                ClassSet::single(crate::ClassId(1)),
            )
            .unwrap();
        // target = tick(186) = 18 <= closed_1 = 40: served at once.
        assert!(matches!(
            e.check_serve(&long, ClockReading::raw(0)),
            ServeDecision::Hit { .. }
        ));
        // Declared error above the limit: the wall anchor is dropped, the Edge is fenced.
        let wide = FixedWall(Ok(WallReading::around(1_000_090, 6)));
        assert_eq!(
            e.refresh_wall(&local(10), &wide, &cfg),
            Err(WallError::BoundTooLarge)
        );
        assert_eq!(
            e.check_serve(&long, ClockReading::raw(10)),
            ServeDecision::Miss(MissReason::Fenced(Fenced::WallClock))
        );
        // Recovers with a good reading; then an unsynchronized clock fences it again.
        e.refresh_wall(&local(10), &w, &cfg).unwrap();
        assert!(e.target(ClockReading::raw(10)).is_ok());
        let unsync = FixedWall(Err(WallError::Unsynchronized));
        assert!(e.refresh_wall(&local(11), &unsync, &cfg).is_err());
        assert_eq!(e.target(ClockReading::raw(11)), Err(Fenced::WallClock));
        // A stamp older than the limit is not used.
        let late = FixedWall(Ok(WallReading::around(1_000_600, 3)));
        assert_eq!(
            e.refresh_wall(&local(12), &late, &cfg),
            Err(WallError::StampTooOld)
        );
        // A resubscription forgets the stamp (another stream may have another clock).
        e.subscribe(5, Epoch(1));
        assert_eq!(e.wall_stamp(), None);
    }
}
