//! Shared memory of a node agent: the agent subscribes to the stream once per node, applies
//! frames into a lossy touch table that lives in a mapped file ([`ShmTouch`], the max-sketch of
//! `pressagio_core::touch` with atomic slots), and publishes its marks (`epoch`, `catalog`,
//! `generation`, `floor`, `closed`, `applied_through`) and its time anchor in the same file.
//! Pods only read ([`Reader`]): their cost follows their own reads, not the system's write
//! rate.
//!
//! Ordering, the part the safety of local reads depends on:
//! * Frames applied in order, across processes: the agent bumps the slots of an omen (relaxed
//!   `fetch_max`) before it stores the `closed` of a later heartbeat with `Release`; a pod
//!   loads `closed` with `Acquire` before it reads any slot, so every omen with
//!   `k <= closed` is visible to it.
//! * Resets across processes: any reset (gap, epoch change, clock violation) zeroes the slots;
//!   [`ShmTouch::clear`] first makes the reset sequence odd and the agent's next
//!   [`Writer::publish`] (with the bumped generation, no `closed`) makes it even again. A pod
//!   reads the sequence before and after its check and discards the check if it changed or
//!   was odd ([`Reader::validate`]): it never combines cleared slots with old marks.
//! * Time bound: the anchor `(G, s)` is published under its own sequence lock; pods compute
//!   `U_E(t) = G + (t - s)(1 + rho)` with their own reading of the same machine clock
//!   (`CLOCK_MONOTONIC_RAW` is system-wide).

mod map;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};

use pressagio_core::clock::ClockReading;
use pressagio_core::edge::{Entry, FillTicket, Flags, Marks};
use pressagio_core::time_bound::{TimeConfig, upper_at};
use pressagio_core::token::Token;
use pressagio_core::touch::{TouchTable, sketch_decode, sketch_encode, sketch_index};
use pressagio_core::types::{ClassSet, Epoch, MAX_CLASSES, Tick};

pub use map::Mapping;

const MAGIC: u64 = 0x5052_4553_5341_4731; // "PRESSAG1"
/// 2: per-class `closed` words.
const VERSION: u64 = 2;
const NONE: u64 = u64::MAX;
/// Slots start at this byte offset (one page after the header).
const SLOTS_AT: usize = 4096;

// Header words.
const H_MAGIC: usize = 0;
const H_VERSION: usize = 1;
const H_RESET_SEQ: usize = 2;
const H_EPOCH: usize = 3;
const H_CATALOG: usize = 4;
const H_GENERATION: usize = 5;
const H_FLOOR: usize = 6;
const H_CLOSED: usize = 7;
const H_AW: usize = 8;
const H_TIME_SEQ: usize = 9;
const H_ANCHOR_G: usize = 10;
const H_ANCHOR_RAW: usize = 11;
const H_ANCHOR_BOOT: usize = 12;
const H_RHO_NUM: usize = 13;
const H_RHO_DEN: usize = 14;
const H_P_MAX: usize = 15;
const H_BOOT_JUMP: usize = 16;
const H_TAU: usize = 17;
const H_SLOTS: usize = 18;
const H_J: usize = 19;
const H_HEARTBEATS: usize = 20;
/// Base of the slot encoding (ticks are absolute; slots hold 32-bit offsets from the base).
const H_BASE: usize = 21;
/// The base is set this far below the first tick bumped after a reset: omens of the same
/// epoch may arrive slightly out of tick order across classes; an older one still encodes as
/// the base itself, an overestimate (safe: the table must never underestimate).
const BASE_MARGIN: u64 = 1 << 24;
/// `g` of the last heartbeat applied (observability only: the delivery benchmark uses it).
const H_LAST_G: usize = 22;
/// `closed_c` of class `c` at `H_CLASS_CLOSED + c`. Each is stored with
/// `Release` after the slots of every omen it covers were bumped, and loaded with `Acquire`
/// before any slot is read, exactly like `H_CLOSED`.
const H_CLASS_CLOSED: usize = 24;
const H_WORDS: usize = H_CLASS_CLOSED + MAX_CLASSES;

struct Segment {
    map: Mapping,
    m: usize,
    j: u32,
}

impl Segment {
    fn h(&self, i: usize) -> &AtomicU64 {
        &self.map.u64s(0, H_WORDS)[i]
    }
    fn slots(&self) -> &[AtomicU32] {
        self.map.u32s(SLOTS_AT, self.m)
    }
}

fn opt(v: u64) -> Option<u64> {
    (v != NONE).then_some(v)
}

/// The agent's lossy touch table in shared memory: the same sketch as `MaxSketch`, with
/// `fetch_max`, never underestimating. Slots hold ticks relative to a base fixed at the
/// first bump after a reset; the Sequencer changes epoch before a tick can outgrow 32 bits
/// from there, and a saturated slot reads as infinity anyway.
#[derive(Clone)]
pub struct ShmTouch {
    seg: Arc<Segment>,
}

impl TouchTable for ShmTouch {
    fn bump(&mut self, x: Token, k: Tick) {
        let b = self.seg.h(H_BASE);
        let mut base = b.load(Ordering::Relaxed);
        if base == NONE {
            base = k.0.saturating_sub(BASE_MARGIN);
            b.store(base, Ordering::Release);
        }
        let v = sketch_encode(base, k);
        let slots = self.seg.slots();
        for i in 0..self.seg.j {
            slots[sketch_index(x, i, self.seg.m)].fetch_max(v, Ordering::Relaxed);
        }
    }
    fn get(&self, x: Token) -> Tick {
        touch_get(&self.seg, x)
    }
    fn clear(&mut self) {
        // Reset across processes: readers see an odd sequence until the agent publishes the
        // state that goes with the cleared table (`Writer::publish`).
        let seq = self.seg.h(H_RESET_SEQ);
        if seq.load(Ordering::Relaxed).is_multiple_of(2) {
            seq.fetch_add(1, Ordering::AcqRel);
        }
        fence(Ordering::Release);
        for s in self.seg.slots() {
            s.store(0, Ordering::Relaxed);
        }
        self.seg.h(H_BASE).store(NONE, Ordering::Release);
    }
}

fn touch_get(seg: &Segment, x: Token) -> Tick {
    let base = seg.h(H_BASE).load(Ordering::Acquire);
    if base == NONE {
        return Tick(0);
    }
    let slots = seg.slots();
    let mut m = u32::MAX;
    for i in 0..seg.j {
        m = m.min(slots[sketch_index(x, i, seg.m)].load(Ordering::Relaxed));
    }
    sketch_decode(base, m)
}

/// The agent's side.
pub struct Writer {
    seg: Arc<Segment>,
}

/// What the agent publishes after each frame (from its `Edge` core).
#[derive(Clone, Copy, Debug, Default)]
pub struct Published {
    pub epoch: Option<Epoch>,
    pub catalog: Option<u64>,
    pub generation: u64,
    pub floor: Option<Tick>,
    pub closed: Option<Tick>,
    /// `closed_c` per class (`None` past the stream's classes).
    pub class_closed: [Option<Tick>; MAX_CLASSES],
    pub applied_through: Option<Tick>,
}

impl Writer {
    /// Create the segment: `m` slots (a power of two), `j` hash functions.
    pub fn create(
        path: &Path,
        m: usize,
        j: u32,
        tau: u64,
        time: TimeConfig,
    ) -> std::io::Result<Writer> {
        assert!(m.is_power_of_two() && (1..=4).contains(&j));
        let map = Mapping::create(path, SLOTS_AT + 4 * m)?;
        let seg = Arc::new(Segment { map, m, j });
        let h = |i: usize, v: u64| seg.h(i).store(v, Ordering::Relaxed);
        h(H_VERSION, VERSION);
        h(H_RESET_SEQ, 1); // odd: nothing valid yet
        for i in [
            H_EPOCH, H_CATALOG, H_FLOOR, H_CLOSED, H_AW, H_ANCHOR_G, H_BASE,
        ] {
            h(i, NONE);
        }
        for c in 0..MAX_CLASSES {
            h(H_CLASS_CLOSED + c, NONE);
        }
        h(H_RHO_NUM, time.rho_num);
        h(H_RHO_DEN, time.rho_den);
        h(H_P_MAX, time.p_max);
        h(H_BOOT_JUMP, time.boot_jump_max);
        h(H_TAU, tau);
        h(H_SLOTS, m as u64);
        h(H_J, j as u64);
        seg.h(H_MAGIC).store(MAGIC, Ordering::Release);
        Ok(Writer { seg })
    }

    pub fn touch(&self) -> ShmTouch {
        ShmTouch {
            seg: self.seg.clone(),
        }
    }

    /// Publish the marks; `closed` last (Release: a pod that sees it also sees every slot bump it
    /// covers). Ends a reset.
    pub fn publish(&self, p: &Published) {
        let s = &self.seg;
        let st = |i: usize, v: Option<u64>| s.h(i).store(v.unwrap_or(NONE), Ordering::Release);
        st(H_EPOCH, p.epoch.map(|e| e.0));
        st(H_CATALOG, p.catalog);
        st(H_GENERATION, Some(p.generation));
        st(H_FLOOR, p.floor.map(|t| t.0));
        st(H_AW, p.applied_through.map(|t| t.0));
        for (c, v) in p.class_closed.iter().enumerate() {
            st(H_CLASS_CLOSED + c, v.map(|t| t.0));
        }
        st(H_CLOSED, p.closed.map(|t| t.0));
        s.h(H_HEARTBEATS).fetch_add(1, Ordering::Release);
        let seq = s.h(H_RESET_SEQ);
        if !seq.load(Ordering::Relaxed).is_multiple_of(2) {
            seq.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// `g` of the last heartbeat applied (observability only; no rule reads it).
    pub fn set_last_g(&self, g: u64) {
        self.seg.h(H_LAST_G).store(g, Ordering::Release);
    }

    /// `τ` of the stream (from the Gate's `Welcome`), before the first publication.
    pub fn set_tau(&self, tau: u64) {
        self.seg.h(H_TAU).store(tau, Ordering::Release);
    }

    /// Publish the time anchor `(G, s)` of the last valid ping, or none.
    pub fn set_anchor(&self, a: Option<(u64, ClockReading)>) {
        let s = &self.seg;
        let seq = s.h(H_TIME_SEQ);
        seq.fetch_add(1, Ordering::AcqRel);
        fence(Ordering::Release);
        match a {
            Some((g, r)) => {
                s.h(H_ANCHOR_RAW).store(r.raw, Ordering::Relaxed);
                s.h(H_ANCHOR_BOOT)
                    .store(r.boot.unwrap_or(NONE), Ordering::Relaxed);
                s.h(H_ANCHOR_G).store(g, Ordering::Relaxed);
            }
            None => s.h(H_ANCHOR_G).store(NONE, Ordering::Relaxed),
        }
        seq.fetch_add(1, Ordering::Release);
    }
}

/// A pod's side: read-only use of the agent's segment.
#[derive(Clone)]
pub struct Reader {
    seg: Arc<Segment>,
    time: TimeConfig,
}

impl Reader {
    pub fn open(path: &Path) -> std::io::Result<Reader> {
        let map = Mapping::open(path)?;
        if map.len() < SLOTS_AT {
            return Err(std::io::Error::other("segment too small"));
        }
        let w = map.u64s(0, H_WORDS);
        if w[H_MAGIC].load(Ordering::Acquire) != MAGIC
            || w[H_VERSION].load(Ordering::Relaxed) != VERSION
        {
            return Err(std::io::Error::other("not a pressagio agent segment"));
        }
        let m = w[H_SLOTS].load(Ordering::Relaxed) as usize;
        let j = w[H_J].load(Ordering::Relaxed) as u32;
        if !m.is_power_of_two() || !(1..=4).contains(&j) || map.len() < SLOTS_AT + 4 * m {
            return Err(std::io::Error::other("bad segment geometry"));
        }
        let time = TimeConfig {
            rho_num: w[H_RHO_NUM].load(Ordering::Relaxed),
            rho_den: w[H_RHO_DEN].load(Ordering::Relaxed),
            p_max: w[H_P_MAX].load(Ordering::Relaxed),
            boot_jump_max: w[H_BOOT_JUMP].load(Ordering::Relaxed),
        };
        Ok(Reader {
            seg: Arc::new(Segment { map, m, j }),
            time,
        })
    }

    /// The anchor `(G, s)`, consistent (sequence lock), or `None`.
    fn anchor(&self) -> Option<(u64, ClockReading)> {
        let s = &self.seg;
        for _ in 0..4 {
            let a = s.h(H_TIME_SEQ).load(Ordering::Acquire);
            if !a.is_multiple_of(2) {
                std::hint::spin_loop();
                continue;
            }
            let g = s.h(H_ANCHOR_G).load(Ordering::Relaxed);
            let raw = s.h(H_ANCHOR_RAW).load(Ordering::Relaxed);
            let boot = s.h(H_ANCHOR_BOOT).load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if s.h(H_TIME_SEQ).load(Ordering::Relaxed) == a {
                return opt(g).map(|g| {
                    (
                        g,
                        ClockReading {
                            raw,
                            boot: opt(boot),
                        },
                    )
                });
            }
        }
        None
    }

    /// The marks the serve check uses at local reading `t0`, and the reset sequence to validate them with.
    /// `closed` is loaded first (Acquire): every slot read afterwards reflects every omen with
    /// `k <= closed`. `None` while a reset is in progress.
    pub fn marks(&self, t0: ClockReading) -> Option<(Marks, u64)> {
        let s = &self.seg;
        let seq = s.h(H_RESET_SEQ).load(Ordering::Acquire);
        if !seq.is_multiple_of(2) {
            return None;
        }
        let closed = opt(s.h(H_CLOSED).load(Ordering::Acquire)).map(Tick);
        let mut class_closed = [None; MAX_CLASSES];
        for (c, v) in class_closed.iter_mut().enumerate() {
            *v = opt(s.h(H_CLASS_CLOSED + c).load(Ordering::Acquire)).map(Tick);
        }
        if closed.is_none() {
            class_closed = [None; MAX_CLASSES];
        }
        let tau = s.h(H_TAU).load(Ordering::Acquire).max(1);
        let m = Marks {
            target: upper_at(&self.time, self.anchor(), t0).map(|u| Tick::of(u, tau)),
            epoch: opt(s.h(H_EPOCH).load(Ordering::Acquire)).map(Epoch),
            catalog: opt(s.h(H_CATALOG).load(Ordering::Acquire)),
            floor: opt(s.h(H_FLOOR).load(Ordering::Acquire)).map(Tick),
            closed,
            class_closed,
            generation: s.h(H_GENERATION).load(Ordering::Acquire),
        };
        Some((m, seq))
    }

    /// `τ` of the stream (ns) as published by the agent.
    pub fn tau(&self) -> u64 {
        self.seg.h(H_TAU).load(Ordering::Acquire).max(1)
    }

    /// Whether no reset happened since [`Self::marks`] returned `seq` (call after the slots
    /// were read).
    pub fn validate(&self, seq: u64) -> bool {
        fence(Ordering::Acquire);
        self.seg.h(H_RESET_SEQ).load(Ordering::Relaxed) == seq
    }

    /// `touch(x)` (an upper bound).
    pub fn touch(&self, x: Token) -> Tick {
        touch_get(&self.seg, x)
    }

    /// Serve check for `e` at local reading `t0`.
    pub fn check(&self, e: &Entry, t0: ClockReading) -> pressagio_core::edge::ServeDecision {
        use pressagio_core::edge::{MissReason, ServeDecision, serve_decision};
        let Some((m, seq)) = self.marks(t0) else {
            return ServeDecision::Miss(MissReason::Context);
        };
        let d = serve_decision(
            &m,
            e,
            |x| {
                let t = self.touch(x);
                (t, t)
            },
            Flags::default(),
        );
        if !self.validate(seq) {
            return ServeDecision::Miss(MissReason::Context);
        }
        d
    }

    /// Draft check for `e` at local reading `t0`.
    pub fn check_draft(&self, e: &Entry, t0: ClockReading) -> pressagio_core::edge::DraftDecision {
        use pressagio_core::edge::{DraftDecision, MissReason, draft};
        let Some((m, seq)) = self.marks(t0) else {
            return DraftDecision::Miss(MissReason::Context);
        };
        let d = draft(&m, e, |x| self.touch(x), Flags::default());
        if !self.validate(seq) {
            return DraftDecision::Miss(MissReason::Context);
        }
        d
    }

    /// "Validate since `c`" for `items` at local reading `t0`.
    pub fn certify(&self, items: &[Entry], t0: ClockReading) -> pressagio_core::edge::Certify {
        use pressagio_core::edge::{Certify, certify};
        let Some((m, seq)) = self.marks(t0) else {
            return Certify::Fail;
        };
        let d = certify(
            &m,
            items,
            |x| {
                let t = self.touch(x);
                (t, t)
            },
            Flags::default(),
        );
        if !self.validate(seq) {
            return Certify::Fail;
        }
        d
    }

    /// The ticket of a fill, read before the query is sent. `None` while `applied_through` is
    /// below `floor`.
    pub fn begin_fill(&self) -> Option<FillTicket> {
        let s = &self.seg;
        let seq = s.h(H_RESET_SEQ).load(Ordering::Acquire);
        if !seq.is_multiple_of(2) {
            return None;
        }
        let aw = opt(s.h(H_AW).load(Ordering::Acquire))?;
        let t = FillTicket {
            c: Tick(aw),
            epoch: Epoch(opt(s.h(H_EPOCH).load(Ordering::Acquire))?),
            catalog: opt(s.h(H_CATALOG).load(Ordering::Acquire))?,
            generation: s.h(H_GENERATION).load(Ordering::Acquire),
            lanes: None,
        };
        let floor = opt(s.h(H_FLOOR).load(Ordering::Acquire))?;
        if aw < floor || !self.validate(seq) {
            return None;
        }
        Some(t)
    }

    /// The entry of a completed fill, unless the agent reset or changed epoch meanwhile.
    pub fn complete_fill(
        &self,
        t: FillTicket,
        mut tokens: Vec<Token>,
        classes: ClassSet,
    ) -> Option<Entry> {
        let s = &self.seg;
        let seq = s.h(H_RESET_SEQ).load(Ordering::Acquire);
        if !seq.is_multiple_of(2)
            || s.h(H_GENERATION).load(Ordering::Acquire) != t.generation
            || opt(s.h(H_EPOCH).load(Ordering::Acquire)) != Some(t.epoch.0)
        {
            return None;
        }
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

    /// `(epoch, catalog)` when valid.
    pub fn epoch_catalog(&self) -> Option<(Epoch, u64)> {
        let s = &self.seg;
        Some((
            Epoch(opt(s.h(H_EPOCH).load(Ordering::Acquire))?),
            opt(s.h(H_CATALOG).load(Ordering::Acquire))?,
        ))
    }

    /// `(closed, target)` for the slack histogram.
    pub fn slack(&self, t0: ClockReading) -> Option<i64> {
        let (m, _) = self.marks(t0)?;
        Some(m.closed?.0 as i64 - m.target.ok()?.0 as i64)
    }

    /// Slack `closed_c − target` of lead class `class` (per-class tuning).
    pub fn slack_class(&self, t0: ClockReading, class: usize) -> Option<i64> {
        let (m, _) = self.marks(t0)?;
        let closed = m.class_closed.get(class).copied().flatten().or(m.closed)?;
        Some(closed.0 as i64 - m.target.ok()?.0 as i64)
    }

    /// `g` of the last heartbeat the agent applied (0 before the first; observability only).
    pub fn last_g(&self) -> u64 {
        self.seg.h(H_LAST_G).load(Ordering::Acquire)
    }

    /// Number of publications so far (changes at every heartbeat): pods poll it to wake the
    /// reads waiting for `closed` to reach their target.
    pub fn heartbeats(&self) -> u64 {
        self.seg.h(H_HEARTBEATS).load(Ordering::Acquire)
    }
}

/// Mutation check for resets across processes: a pod reads the marks, the agent resets
/// (gap: zero the slots, then republish a new generation), the pod reads the slots. With the
/// reset-sequence check (`validate`) the pod discards that check; with `skip_validation` it
/// serves an entry whose token was touched after it was filled, i.e. a stale result.
/// Returns whether a stale hit is served.
#[cfg(feature = "mutations")]
pub fn reset_race_serves_stale(path: &Path, skip_validation: bool) -> bool {
    use pressagio_core::edge::{ServeDecision, serve_decision};
    let time = TimeConfig {
        boot_jump_max: 0,
        ..TimeConfig::default()
    };
    let w = Writer::create(path, 1 << 10, 2, 1000, time).expect("segment");
    let r = Reader::open(path).expect("segment");
    let now = ClockReading::raw(1_000_000);
    let marks = |generation| Published {
        epoch: Some(Epoch(1)),
        catalog: Some(0),
        generation,
        floor: Some(Tick(10)),
        closed: Some(Tick(2000)),
        applied_through: Some(Tick(1990)),
        class_closed: [None; MAX_CLASSES],
    };
    w.publish(&marks(1));
    w.set_anchor(Some((1_000_000, now)));
    let x = Token::pk(1, "1");
    let mut t = w.touch();
    // Filled at c = 1500; an omen on x at 1600 (<= closed) makes it stale.
    let e = Entry {
        tokens: vec![x],
        classes: ClassSet::EMPTY,
        c: Tick(1500),
        epoch: Epoch(1),
        catalog: 0,
        generation: Some(1),
        lanes: None,
    };
    t.bump(x, Tick(1600));
    let (m, seq) = r.marks(now).expect("published");
    t.clear();
    let d = serve_decision(
        &m,
        &e,
        |x| {
            let t = r.touch(x);
            (t, t)
        },
        Flags::default(),
    );
    w.publish(&marks(2));
    let served = matches!(d, ServeDecision::Hit { .. }) && (skip_validation || r.validate(seq));
    let _ = std::fs::remove_file(path);
    served
}

#[cfg(test)]
mod tests {
    use super::*;
    use pressagio_core::edge::{MissReason, ServeDecision};

    fn path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("pressagio-shm-test-{}-{name}", std::process::id()))
    }

    fn entry(tokens: Vec<Token>, c: u64, generation: u64) -> Entry {
        Entry {
            tokens,
            classes: ClassSet::EMPTY,
            c: Tick(c),
            epoch: Epoch(1),
            catalog: 0,
            generation: Some(generation),
            lanes: None,
        }
    }

    #[test]
    fn agent_to_pod() {
        let p = path("a2p");
        let time = TimeConfig {
            boot_jump_max: 0,
            ..TimeConfig::default()
        };
        let w = Writer::create(&p, 1 << 10, 2, 1000, time).unwrap();
        let r = Reader::open(&p).unwrap();
        let now = ClockReading::raw(1_000_000);
        // Nothing published yet: odd sequence.
        assert!(r.marks(now).is_none());
        w.publish(&Published {
            epoch: Some(Epoch(1)),
            catalog: Some(0),
            generation: 1,
            floor: Some(Tick(10)),
            closed: Some(Tick(2000)),
            applied_through: Some(Tick(1990)),
            class_closed: [None; MAX_CLASSES],
        });
        w.set_anchor(Some((1_000_000, ClockReading::raw(1_000_000))));
        let x = Token::pk(1, "1");
        let e = entry(vec![x], 1500, 1);
        assert!(matches!(r.check(&e, now), ServeDecision::Hit { .. }));
        // An omen on x with k > c: touched.
        let mut t = w.touch();
        t.bump(x, Tick(1600));
        assert_eq!(r.check(&e, now), ServeDecision::Miss(MissReason::Touched));
        // Reset: odd until the agent publishes again; the old generation is then refused.
        t.clear();
        assert_eq!(r.check(&e, now), ServeDecision::Miss(MissReason::Context));
        w.publish(&Published {
            epoch: Some(Epoch(1)),
            catalog: Some(0),
            generation: 2,
            floor: Some(Tick(10)),
            closed: Some(Tick(2000)),
            applied_through: Some(Tick(1990)),
            class_closed: [None; MAX_CLASSES],
        });
        assert_eq!(r.check(&e, now), ServeDecision::Miss(MissReason::Context));
        let t2 = r.begin_fill().unwrap();
        assert_eq!((t2.c, t2.generation), (Tick(1990), 2));
        let e2 = r.complete_fill(t2, vec![x], ClassSet::EMPTY).unwrap();
        assert!(matches!(r.check(&e2, now), ServeDecision::Hit { .. }));
        // Without an anchor the pod is fenced.
        w.set_anchor(None);
        assert!(matches!(
            r.check(&e2, now),
            ServeDecision::Miss(MissReason::Fenced(_))
        ));
        let _ = std::fs::remove_file(&p);
    }

    /// Across processes, the pod sees the agent's per-class `closed`.
    #[test]
    fn per_class_closed_reaches_the_pod() {
        let p = path("cls");
        let time = TimeConfig {
            boot_jump_max: 0,
            ..TimeConfig::default()
        };
        let w = Writer::create(&p, 1 << 10, 2, 1000, time).unwrap();
        let r = Reader::open(&p).unwrap();
        let now = ClockReading::raw(1_000_000); // target = 1000
        let mut cc = [None; MAX_CLASSES];
        cc[0] = Some(Tick(999));
        cc[1] = Some(Tick(1004));
        w.publish(&Published {
            epoch: Some(Epoch(1)),
            catalog: Some(0),
            generation: 1,
            floor: Some(Tick(10)),
            closed: Some(Tick(999)),
            applied_through: Some(Tick(990)),
            class_closed: cc,
        });
        w.set_anchor(Some((1_000_000, now)));
        let x = Token::pk(1, "1");
        let cold = Entry {
            classes: ClassSet(0b10),
            ..entry(vec![x], 900, 1)
        };
        assert_eq!(
            r.check(&cold, now),
            ServeDecision::Hit {
                recertify_to: Tick(1004)
            }
        );
        let hot = Entry {
            classes: ClassSet(0b01),
            ..cold
        };
        assert!(matches!(r.check(&hot, now), ServeDecision::Wait { .. }));
        let _ = std::fs::remove_file(&p);
    }

    /// Absolute ticks (the Sequencer's clock is the machine's uptime) fit after the base.
    #[test]
    fn absolute_ticks() {
        let p = path("abs");
        let w = Writer::create(&p, 1 << 10, 2, 250_000, TimeConfig::default()).unwrap();
        let r = Reader::open(&p).unwrap();
        let mut t = w.touch();
        let (x, y) = (Token::pk(1, "1"), Token::pk(1, "2"));
        t.bump(x, Tick(10_510_492_137));
        t.bump(y, Tick(10_510_492_137 - 5));
        assert_eq!(r.touch(x), Tick(10_510_492_137));
        assert_eq!(r.touch(y), Tick(10_510_492_132));
        assert_eq!(r.touch(Token::pk(1, "3")), Tick(0));
        // Far beyond 32 bits from the base: infinity (fail closed).
        t.bump(y, Tick(10_510_492_137 + (1 << 33)));
        assert_eq!(r.touch(y), Tick(u64::MAX));
        let _ = std::fs::remove_file(&p);
    }

    /// The sequence check is what keeps a pod from combining old marks with a cleared table:
    /// the interleaving "pod reads marks, agent resets and refills nothing, pod reads slots"
    /// serves a stale entry without it (the mutation), and misses with it.
    #[test]
    fn skipping_the_reset_check_serves_stale() {
        let p = path("seq");
        let time = TimeConfig {
            boot_jump_max: 0,
            ..TimeConfig::default()
        };
        let w = Writer::create(&p, 1 << 10, 2, 1000, time).unwrap();
        let r = Reader::open(&p).unwrap();
        let now = ClockReading::raw(1_000_000);
        let pubd = |generation| Published {
            epoch: Some(Epoch(1)),
            catalog: Some(0),
            generation,
            floor: Some(Tick(10)),
            closed: Some(Tick(2000)),
            applied_through: Some(Tick(1990)),
            class_closed: [None; MAX_CLASSES],
        };
        w.publish(&pubd(1));
        w.set_anchor(Some((1_000_000, ClockReading::raw(1_000_000))));
        let x = Token::pk(1, "1");
        let mut t = w.touch();
        t.bump(x, Tick(1600));
        let e = entry(vec![x], 1500, 1);
        // The pod takes the marks of generation 1 ...
        let (m, seq) = r.marks(now).unwrap();
        // ... the agent resets (gap) ...
        t.clear();
        // ... and the pod reads the cleared slots.
        let d = pressagio_core::edge::serve_decision(
            &m,
            &e,
            |x| {
                let t = r.touch(x);
                (t, t)
            },
            Flags::default(),
        );
        assert!(
            matches!(d, ServeDecision::Hit { .. }),
            "mutation: stale hit"
        );
        assert!(!r.validate(seq), "the check discards it");
        w.publish(&pubd(2));
        assert!(!r.validate(seq));
        let _ = std::fs::remove_file(&p);
    }
}
