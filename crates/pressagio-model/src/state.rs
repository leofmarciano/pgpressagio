//! Model state. Everything is `Hash + Eq` so the checker can deduplicate states.

use pressagio_core::edge::{Edge, Entry, FillTicket};
use pressagio_core::frame::Frame;
use pressagio_core::sequencer::Sequencer;
use pressagio_core::token::Token;
use pressagio_core::touch::{ExactTouch, MaxSketch, TouchTable};
use pressagio_core::{Epoch, RegId, Tick};

/// Touch table used by model Edges: exact or lossy.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum TouchM {
    Exact(ExactTouch),
    Sketch(MaxSketch),
}

impl TouchTable for TouchM {
    fn bump(&mut self, x: Token, k: Tick) {
        match self {
            TouchM::Exact(t) => t.bump(x, k),
            TouchM::Sketch(t) => t.bump(x, k),
        }
    }
    fn get(&self, x: Token) -> Tick {
        match self {
            TouchM::Exact(t) => t.get(x),
            TouchM::Sketch(t) => t.get(x),
        }
    }
    fn clear(&mut self) {
        match self {
            TouchM::Exact(t) => t.clear(),
            TouchM::Sketch(t) => t.clear(),
        }
    }
    fn top2(&self, x: Token) -> (Tick, Tick) {
        match self {
            TouchM::Exact(t) => t.top2(x),
            TouchM::Sketch(t) => t.top2(x),
        }
    }
    fn block(&mut self, x: Token, b: Tick) {
        match self {
            TouchM::Exact(t) => t.block(x, b),
            TouchM::Sketch(t) => t.block(x, b),
        }
    }
}

/// A frame in a Sequencer's stream plus bookkeeping for the properties.
///
/// Only the part of a stream that some Edge can still read is kept (see
/// [`crate::model::PressagioModel::trim_logs`] and `docs/PROOFS.md`, "Reductions"); the
/// properties that used to scan the whole stream are checked when the frame is emitted instead.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct LogEntry {
    pub frame: Frame,
    /// Largest `k` of the omens emitted before this frame since the start of its epoch
    /// segment (the last `NewEpoch`, or the start of the instance): the join-coverage
    /// the join-coverage property needs it for the first heartbeat an Edge applies.
    pub seg_max_k: Option<Tick>,
}

/// A Sequencer process and its stream.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct SeqInst {
    pub core: Sequencer,
    /// The readable suffix of the stream (index 0 is the oldest frame some Edge may still read).
    pub log: Vec<LogEntry>,
    /// Largest `k` emitted in the current epoch segment (the `seg_max_k` of the next frame).
    pub seg_max_k: Option<Tick>,
    /// Largest `applied_through` emitted by this instance in its newest epoch, with that epoch
    /// (applied-through lemma at registration: a heartbeat emitted before an omen must not cover it either).
    pub max_applied: Option<(Epoch, Tick)>,
    /// Registration whose clock was read but not appended yet (mutation SplitClockAndAppend only).
    #[cfg(feature = "mutations")]
    pub split: Option<(usize, pressagio_core::sequencer::SplitRegistration)>,
}

/// What a transaction writes.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum TxnKind {
    Key(u8),
    /// Keys 0 and 1 in one transaction.
    Pair,
    /// DDL: footprint `{ALL}`; rewrites every key.
    Ddl,
}

/// History record of a transaction (for the properties).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct TxnRec {
    pub gate: usize,
    pub epoch: Epoch,
    pub kind: TxnKind,
    pub footprint: Vec<Token>,
    /// `(sequencer instance, id, k)` once registered (at the commit: the footprint not
    /// covered by the first-touch omen).
    pub reg: Option<(usize, RegId, Tick)>,
    /// First-touch announcement: the omen registered when the first write statement
    /// completed, and the footprint it covers.
    pub early: Option<(usize, RegId, Tick)>,
    pub early_fp: Vec<Token>,
    /// Commit index (number of commits including it) once visible.
    pub visible: Option<usize>,
    /// Applied-through bookkeeping: some heartbeat of the Sequencer instance and epoch of one of this
    /// transaction's omens was emitted, before the transaction became visible, with
    /// `applied_through >= k` while that omen was not stuck. Becoming visible afterwards
    /// violates the applied-through lemma.
    pub applied_covered: bool,
    /// The Gate armed the transaction: false only for a write it misclassified as a pure
    /// read.
    pub armed: bool,
}

/// Gate-side phase of the transaction in flight.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum GatePhase {
    /// First-touch announcement: the first write statement completed; the rest of the
    /// transaction has not run yet.
    FirstWritten,
    /// Writes executed and sealed; footprint known.
    Sealed,
    /// Clock read but omen not appended yet (mutation SplitClockAndAppend).
    Registering,
    Registered,
    /// `RELEASE` received.
    Released,
    /// `COMMIT` forwarded; waiting for its completion or for the connection to break.
    AwaitingAck,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct GateTxn {
    pub txn: usize,
    pub phase: GatePhase,
    /// `RELEASE` received for the first-touch omen / for the commit-time omen.
    pub early_released: bool,
    pub main_released: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct GateM {
    pub epoch: Epoch,
    /// Index of the Sequencer instance this Gate talks to.
    pub seq: usize,
    /// False once the Gate is a zombie (partitioned from its Sequencer, still talking to DB).
    pub connected: bool,
    pub backend: Option<usize>,
    pub txn: Option<GateTxn>,
    pub txns_left: u8,
    pub reopens_left: u8,
    /// Session-open progress on the current backend: shared lock taken, epoch checked.
    pub setup_locked: bool,
    pub setup_checked: bool,
}

/// Database-side phase of a `COMMIT`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum DbCommit {
    /// In the socket, not yet read by the backend.
    Sent,
    /// Being executed (inside the commit critical section: termination cannot stop it).
    Executing,
    /// Visible; acknowledgement in flight.
    Visible,
    /// The backend died before reading it: aborted.
    Lost,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Backend {
    pub gate: usize,
    /// Epoch whose session lock this backend holds (shared) — or will take.
    pub epoch: Epoch,
    pub alive: bool,
    pub holds_shared: bool,
    /// `pg_terminate_backend` was called.
    pub dying: bool,
    pub commit: Option<(usize, DbCommit)>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Db {
    /// `pressagio.epoch.current` (committed).
    pub epoch_record: Epoch,
    /// Version of each key after `k` commits: `history[k]`.
    pub history: Vec<Vec<u8>>,
    pub backends: Vec<Backend>,
    /// Exclusive session lock held on the key of this epoch (last step of the epoch fence).
    pub exclusive: Option<Epoch>,
}

impl Db {
    pub fn current(&self) -> &Vec<u8> {
        self.history.last().expect("non-empty")
    }
    pub fn commits(&self) -> usize {
        self.history.len() - 1
    }
}

/// Epoch change in progress.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FenceM {
    pub old: Epoch,
    pub new: Epoch,
    /// Index in the (possibly mutated) plan of the next step.
    pub next: usize,
}

/// A read request waiting at an Edge.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Req {
    pub q: u8,
    /// Local clock read after arrival.
    pub t0: u64,
    /// Commits visible at arrival.
    pub j0: usize,
}

/// A fill in flight.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct FillM {
    pub req: Req,
    /// A refresh-ahead refill: started by the Edge, its answer goes to the cache only.
    pub refresh: bool,
    pub ticket: Option<FillTicket>,
    /// Result snapshot (taken by the database after receiving the query).
    pub snapshot: Option<Vec<u8>>,
}

/// Last value returned to the application by an Edge (checked for currency).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Served {
    pub q: u8,
    pub value: Vec<u8>,
    pub j0: usize,
    pub j1: usize,
    /// Served locally (true) or from the primary (false).
    pub local: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct EdgeM {
    pub core: Edge<TouchM>,
    /// Sequencer instance followed, if subscribed.
    pub joined: Option<usize>,
    /// Next log index to receive (relative to the readable suffix kept in `SeqInst::log`).
    pub pos: usize,
    /// A `NewEpoch` frame of the current view was skipped (lost) without being applied: the closed lemma
    /// says nothing about the frames after it (the next delivery resets the Edge anyway).
    pub skipped_epoch: bool,
    /// Set when the first heartbeat of the current view is applied: the largest `k` of the
    /// omens emitted before it in its epoch segment (the join-coverage property compares it with the floor).
    pub pre_hb_max_k: Option<Option<Tick>>,
    pub clock: u64,
    /// Local instant of the last ping.
    pub last_ping: Option<u64>,
    pub reads_left: u8,
    pub refreshes_left: u8,
    /// Clock reading of the previous read (mutation `StaleWaitTarget` only).
    pub last_t0: Option<u64>,
    pub losses_left: u8,
    pub joins_left: u8,
    pub req: Option<Req>,
    pub cache: Vec<Option<(Vec<u8>, Entry)>>,
    pub fill: Option<FillM>,
    pub last_served: Option<Served>,
    /// Coverage counters (saturating, small).
    /// (`hits` is only counted when the "two hits" or "hit after resync" coverage exists.)
    pub hits: u8,
    pub resyncs: u8,
    /// Draft answers not yet verified: `(query, value, entry)`.
    pub drafts: Vec<(u8, Vec<u8>, Entry)>,
    /// Values whose external effect was just released (after verification): checked by the
    /// draft property.
    pub effect: Option<Vec<(u8, Vec<u8>)>>,
    pub verified: u8,
}

/// Sticky violation flags of the properties checked at an event rather than over the state.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash, Debug)]
pub struct Violated {
    /// Exceptions: a heartbeat whose `applied_through` is below the exception oracle was emitted.
    pub exception_oracle: bool,
    /// Applied-through lemma: a transaction became visible after a heartbeat had covered its omen.
    pub applied_through: bool,
    /// Epoch fence (first half): a transaction of an older epoch became visible after the newest
    /// epoch emitted its first heartbeat.
    pub fence_late_commit: bool,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct State {
    pub now: u64,
    pub seqs: Vec<SeqInst>,
    pub gates: Vec<GateM>,
    pub db: Db,
    pub edges: Vec<EdgeM>,
    pub txns: Vec<TxnRec>,
    pub fence: Option<FenceM>,
    pub epoch_changes_left: u8,
    pub zombies_left: u8,
    /// The misclassified write of `ModelCfg::misclassified` happened.
    pub misclassified_done: bool,
    pub lead_changes_left: u8,
    /// The newest epoch that emitted its first heartbeat.
    pub first_hb_new_epoch: Option<Epoch>,
    /// Transaction that became visible in the step that produced this state (visibility after
    /// release is checked against `now` there; not remembered afterwards).
    pub just_visible: Option<usize>,
    /// Coverage: a heartbeat's `applied_through` passed a pending (excepted) omen in the step
    /// that produced this state.
    pub just_aw_passed_stuck: bool,
    /// Coverage: a zombie's omen was resolved by fencing (saturates at 1).
    pub fenced_resolutions: u8,
    /// Safety properties checked when a frame is emitted or a transaction becomes visible
    /// (sticky: once violated, every later state is a violation too).
    pub violated: Violated,
    /// Actual offsets `(Sequencer, Edges)` of the wall clocks in this run.
    pub wall_off: (i64, i64),
}
