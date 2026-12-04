//! Logical stream frames. Wire encoding lives in `pressagio-proto`.

use crate::token::Token;
use crate::types::{ClassSet, Epoch, Nanos, RegId, Tick};

/// A frame of the Sequencer stream. Every frame carries a gap-free sequence number.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Frame {
    /// `FP(id, k, classes, F)`: footprint `F` only becomes visible from tick `k` on. `classes`
    /// are the lead classes of the tables `F` writes (every class for `ALL`).
    Omen {
        seq: u64,
        id: RegId,
        k: Tick,
        classes: ClassSet,
        footprint: Vec<Token>,
    },
    /// `HB(g, closed, applied_through, horizon, catalog)`. `class_closed[c]` is `closed_c` of
    /// class `c`; `closed` is their minimum.
    Heartbeat {
        seq: u64,
        g: Nanos,
        closed: Tick,
        class_closed: Vec<Tick>,
        applied_through: Tick,
        horizon: Tick,
        catalog: u64,
        /// A lower bound (`earliest`, UNIX ns) of the true time at which `g` was read, when
        /// the Sequencer has a bounded wall clock ([`crate::wall`]).
        wall: Option<Nanos>,
    },
    /// `EXC(id, block, F)`: omen `id` is stuck; every token of
    /// `F` is touched at `block`, a tick `applied_through` will not reach while `id` is
    /// unresolved. Re-emitted with a higher `block` before `applied_through` could reach it.
    Exception {
        seq: u64,
        id: RegId,
        block: Tick,
        footprint: Vec<Token>,
    },
    /// `RES(id)`: an excepted omen was resolved (informational: serving needs nothing from it).
    Resolved { seq: u64, id: RegId },
    /// `EPOCH(e)`: everybody zeroes.
    NewEpoch { seq: u64, epoch: Epoch },
    /// Membership change of a quorum of announcers: `Config(V, members, k)`, appended right
    /// after the omen `CFG(V)` (footprint
    /// `{ALL}`, tick `k`) in the same critical section, so no heartbeat separates them.
    Config {
        seq: u64,
        notice: crate::quorum::ConfigNotice,
    },
}

impl Frame {
    pub fn seq(&self) -> u64 {
        match self {
            Frame::Omen { seq, .. }
            | Frame::Heartbeat { seq, .. }
            | Frame::Exception { seq, .. }
            | Frame::Resolved { seq, .. }
            | Frame::NewEpoch { seq, .. }
            | Frame::Config { seq, .. } => *seq,
        }
    }
}
