//! Epoch fence, and the session lock key every Gate session holds for its epoch.
//!
//! Epoch `e+1` emits its first heartbeat (and accepts its first `COMMIT`) only after a control
//! session has, in this order:
//! 1. **committed** `pressagio.epoch.current = e+1` (an autocommit statement: zombies read it
//!    in READ COMMITTED, so it must be committed, not merely written);
//! 2. terminated every backend holding `session_lock_key(e)`;
//! 3. obtained `pg_advisory_lock(session_lock_key(e))` in exclusive mode. Because
//!    `pg_terminate_backend` is asynchronous, step 3 is what *waits* for the terminated
//!    backends to be really gone (their session locks are released at exit, after their last
//!    transaction became visible or aborted).
//!
//! This module provides the plan and the SQL; the Gate executes it and the model drives it
//! step by step.

use crate::types::Epoch;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum FenceStep {
    CommitEpoch,
    TerminateHolders,
    AcquireExclusive,
}

/// The normative order.
pub const FENCE_PLAN: [FenceStep; 3] = [
    FenceStep::CommitEpoch,
    FenceStep::TerminateHolders,
    FenceStep::AcquireExclusive,
];

/// Advisory lock key of epoch `e`.
/// Namespaced so that it cannot collide with application advisory locks by accident:
/// high 32 bits are the ASCII of "PRSG".
pub fn session_lock_key(e: Epoch) -> i64 {
    (lock_namespace(None) << 32) | (e.0 as i64 & 0xFFFF_FFFF)
}

/// High 32 bits of the session lock keys: "PRSG" for the single Sequencer; with a quorum of
/// announcers every lane fences its own epochs, under "PRSG" + 1 + lane.
pub fn lock_namespace(lane: Option<u32>) -> i64 {
    0x5052_5347 + lane.map_or(0, |l| 1 + l as i64)
}

/// Session lock key of epoch `e` of lane `lane` (the epoch fence runs inside each lane).
pub fn lane_lock_key(lane: u32, e: Epoch) -> i64 {
    (lock_namespace(Some(lane)) << 32) | (e.0 as i64 & 0xFFFF_FFFF)
}

/// High 32 bits of the membership session locks: "PRMB", outside every lane namespace.
pub const MEMBERSHIP_NAMESPACE: i64 = 0x5052_4D42;

/// Session lock key of the membership row's sequence number `seq`: a Gate
/// session holds it in shared mode for the view it uses; the coordinator fences every older
/// view by taking it exclusively.
pub fn membership_lock_key(seq: u64) -> i64 {
    (MEMBERSHIP_NAMESPACE << 32) | (seq as i64 & 0xFFFF_FFFF)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_differ_by_epoch() {
        assert_ne!(session_lock_key(Epoch(1)), session_lock_key(Epoch(2)));
        assert_eq!(session_lock_key(Epoch(1)) >> 32, 0x5052_5347);
    }

    #[test]
    fn membership_keys_are_apart_from_lane_keys() {
        for lane in 0..16 {
            assert_ne!(lock_namespace(Some(lane)), MEMBERSHIP_NAMESPACE);
        }
        assert_eq!(membership_lock_key(7) >> 32, MEMBERSHIP_NAMESPACE);
    }
}
