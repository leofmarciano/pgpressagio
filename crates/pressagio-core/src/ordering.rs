//! The memory-ordering discipline of the serve check for a lock-free read path, checked with
//! loom.
//!
//! The applier publishes an omen's touches and only then advances `closed` (Release). A reader
//! must read `closed` (Acquire) *before* it reads the touches: every omen with `k <= closed` is
//! then visible to it. Reading the touches first can miss an omen applied in between while still
//! seeing the advanced `closed`, and serve a stale entry.
//!
//! The production Edge keeps its core under one mutex, where this order holds trivially;
//! this module pins down the order the lock-free fast path must keep, and the loom model shows
//! that the reversed order is wrong.

#[cfg(loom)]
use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(loom))]
use std::sync::atomic::{AtomicU64, Ordering};

pub struct Published {
    closed: AtomicU64,
    /// Latest omen tick that touched the token (one token is enough for the model).
    touch: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadOrder {
    ClosedFirst,
    /// Mutation: the touches are read before `closed`.
    TouchesFirst,
}

impl Default for Published {
    fn default() -> Self {
        Self::new()
    }
}

impl Published {
    pub fn new() -> Self {
        Published {
            closed: AtomicU64::new(0),
            touch: AtomicU64::new(0),
        }
    }

    /// Apply an omen at tick `k` (touches are published before any `closed >= k`).
    pub fn apply_omen(&self, k: u64) {
        self.touch.fetch_max(k, Ordering::Release);
    }

    /// A heartbeat advances `closed`.
    pub fn close(&self, closed: u64) {
        self.closed.fetch_max(closed, Ordering::Release);
    }

    /// May an entry filled at tick `c` be served at `target`?
    pub fn may_serve(&self, c: u64, target: u64, order: ReadOrder) -> bool {
        let (closed, touch) = match order {
            ReadOrder::ClosedFirst => {
                let closed = self.closed.load(Ordering::Acquire);
                (closed, self.touch.load(Ordering::Acquire))
            }
            ReadOrder::TouchesFirst => {
                let touch = self.touch.load(Ordering::Acquire);
                (self.closed.load(Ordering::Acquire), touch)
            }
        };
        // The serve conditions on `closed` and on the touches, literally.
        closed >= target && touch <= c
    }
}

#[cfg(all(test, loom))]
mod tests {
    use super::*;
    use loom::sync::Arc;

    /// Omen at tick 5 touches the entry filled at 0; then `closed` becomes 10. A reader at
    /// target 10 must never serve.
    fn model(order: ReadOrder) {
        loom::model(move || {
            let p = Arc::new(Published::new());
            let w = {
                let p = p.clone();
                loom::thread::spawn(move || {
                    p.apply_omen(5);
                    p.close(10);
                })
            };
            let served = p.may_serve(0, 10, order);
            w.join().unwrap();
            assert!(!served, "stale entry served ({order:?})");
        });
    }

    #[test]
    fn closed_before_touches_is_safe() {
        model(ReadOrder::ClosedFirst);
    }

    #[test]
    fn touches_before_closed_is_caught() {
        let r = std::panic::catch_unwind(|| model(ReadOrder::TouchesFirst));
        assert!(
            r.is_err(),
            "loom must find the stale read of the reversed order"
        );
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn sequential_semantics() {
        let p = Published::new();
        assert!(!p.may_serve(0, 10, ReadOrder::ClosedFirst));
        p.close(10);
        assert!(p.may_serve(0, 10, ReadOrder::ClosedFirst));
        p.apply_omen(5);
        assert!(!p.may_serve(0, 10, ReadOrder::ClosedFirst));
        assert!(p.may_serve(5, 10, ReadOrder::ClosedFirst));
        // Sequentially both orders agree; only interleavings tell them apart (loom).
        assert!(p.may_serve(5, 10, ReadOrder::TouchesFirst));
        assert!(!p.may_serve(4, 10, ReadOrder::TouchesFirst));
    }
}
