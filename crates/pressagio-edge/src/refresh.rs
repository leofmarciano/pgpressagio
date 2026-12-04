//! Refresh-ahead (SPEC.md section 3.4; docs/DESIGN-DECISIONS.md, "Refresh-ahead").
//!
//! A hot entry (hit at least twice since it was filled) is indexed by its tokens. When an omen
//! touches one of them, the entry is scheduled for a refresh at the omen's tick `k`; once a
//! heartbeat with `applied_through >= k` is applied the refresh is *ready*, and an idle session
//! of the same context replays the fill: an ordinary fill under the fill rule (ticket read before the query is
//! sent), made by the Edge instead of by a client. The next read then finds an entry certified
//! past the write and hits, instead of paying a miss.
//!
//! Nothing here decides what is served: a refreshed entry is served by the serve rule like any other.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use pressagio_core::token::Token;
use pressagio_core::types::Tick;
use pressagio_proxy::Group;

/// What a refresh needs to replay a fill: the session context it was filled in, the client's
/// group, and the named statements the group binds without parsing them.
pub struct Replay {
    pub ctx: [u8; 32],
    pub group: Group,
    /// `(name, sql, parameter types)` of every named statement the group refers to.
    pub named: Vec<(String, String, Vec<u32>)>,
    /// Result formats of the group's `Bind` (output type check of the refill).
    pub result_formats: Vec<i16>,
}

/// Decision of a session on one ready refresh.
pub enum Pick {
    /// This session runs it.
    Take,
    /// Not for this session (another context, incompatible statements): leave it.
    Skip,
    /// Useless now (entry gone, refilled already, no recent hit): forget it.
    Drop,
}

/// Indexed hot entries at most (the index is dropped and rebuilt from new hits beyond this).
const MAX_INDEXED: usize = 16_384;
/// Refreshes scheduled or ready at most (new ones are not scheduled beyond this).
const MAX_PENDING: usize = 4_096;
/// A ready refresh no session took within this time is forgotten (ns).
const READY_TTL_NS: u64 = 100_000_000;

#[derive(Default)]
pub struct Refresh {
    by_token: HashMap<Token, Vec<[u8; 32]>, foldhash::fast::RandomState>,
    indexed: HashSet<[u8; 32], foldhash::fast::RandomState>,
    /// Scheduled: `(tick of the touching omen, key)`, waiting for `applied_through`.
    due: BTreeSet<(Tick, [u8; 32])>,
    due_of: HashMap<[u8; 32], Tick, foldhash::fast::RandomState>,
    /// Ready: `(key, tick, local ns when it became ready)`.
    ready: VecDeque<([u8; 32], Tick, u64)>,
}

impl Refresh {
    /// Index a hot entry by its tokens (once per key).
    pub fn index(&mut self, key: [u8; 32], tokens: &[Token]) {
        if self.indexed.contains(&key) {
            return;
        }
        if self.indexed.len() >= MAX_INDEXED {
            self.by_token.clear();
            self.indexed.clear();
        }
        self.indexed.insert(key);
        for t in tokens {
            self.by_token.entry(*t).or_default().push(key);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.indexed.is_empty()
    }

    /// An omen with tick `k` and footprint `footprint` was applied: schedule the hot entries
    /// it touches. `ALL` (DDL) is ignored: it changes the catalog, which retires every key.
    /// Returns how many were scheduled.
    pub fn on_omen(&mut self, k: Tick, footprint: &[Token]) -> usize {
        if self.indexed.is_empty() || footprint.contains(&Token::all()) {
            return 0;
        }
        let mut keys = Vec::new();
        for t in footprint {
            if let Some(ks) = self.by_token.get(t) {
                keys.extend_from_slice(ks);
            }
        }
        keys.into_iter()
            .filter(|key| self.schedule(*key, k))
            .count()
    }

    fn schedule(&mut self, key: [u8; 32], k: Tick) -> bool {
        match self.due_of.get(&key) {
            Some(&d) if d >= k => return false,
            Some(&d) => {
                self.due.remove(&(d, key));
            }
            None if self.due.len() + self.ready.len() >= MAX_PENDING => return false,
            None => {}
        }
        self.due_of.insert(key, k);
        self.due.insert((k, key));
        true
    }

    /// A heartbeat with `applied_through = aw` was applied at local time `now_ns`: every
    /// refresh due at or below `aw` becomes ready. Returns how many did.
    pub fn on_applied(&mut self, aw: Tick, now_ns: u64) -> usize {
        let mut n = 0;
        while let Some(&(d, key)) = self.due.first() {
            if d > aw {
                break;
            }
            self.due.pop_first();
            self.due_of.remove(&key);
            self.ready.push_back((key, d, now_ns));
            n += 1;
        }
        while self
            .ready
            .front()
            .is_some_and(|r| now_ns.saturating_sub(r.2) > READY_TTL_NS)
        {
            self.ready.pop_front();
        }
        n
    }

    pub fn ready(&self) -> usize {
        self.ready.len()
    }

    /// Take the oldest ready refresh `pick` accepts: `(key, tick of the touching omen)`.
    pub fn take(
        &mut self,
        mut pick: impl FnMut(&[u8; 32], Tick) -> Pick,
    ) -> Option<([u8; 32], Tick)> {
        let mut i = 0;
        while i < self.ready.len() {
            let (key, d, _) = self.ready[i];
            match pick(&key, d) {
                Pick::Take => {
                    self.ready.remove(i);
                    return Some((key, d));
                }
                Pick::Drop => {
                    self.ready.remove(i);
                }
                Pick::Skip => i += 1,
            }
        }
        None
    }

    /// A new epoch or a resubscription: scheduled ticks belong to the old view.
    pub fn clear_pending(&mut self) {
        self.due.clear();
        self.due_of.clear();
        self.ready.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduled_at_omen_ready_once_applied() {
        let mut r = Refresh::default();
        let (a, b) = ([1u8; 32], [2u8; 32]);
        let (x, y) = (Token::pk(1, "1"), Token::pk(1, "2"));
        r.index(a, &[x]);
        r.index(b, &[y]);
        assert_eq!(r.on_omen(Tick(10), &[x]), 1);
        // A later omen of the same key moves it up; an earlier one does not.
        assert_eq!(r.on_omen(Tick(12), &[x]), 1);
        assert_eq!(r.on_omen(Tick(11), &[x]), 0);
        assert_eq!(r.on_omen(Tick(20), &[Token::all(), y]), 0);
        assert_eq!(r.on_applied(Tick(11), 0), 0);
        assert_eq!(r.on_applied(Tick(12), 0), 1);
        assert_eq!(r.take(|_, _| Pick::Skip), None);
        assert_eq!(
            r.take(|k, d| {
                assert_eq!((*k, d), (a, Tick(12)));
                Pick::Take
            }),
            Some((a, Tick(12)))
        );
        assert_eq!(r.ready(), 0);
        // Ready refreshes nobody takes expire.
        r.on_omen(Tick(13), &[x]);
        r.on_applied(Tick(13), 1);
        assert_eq!(r.ready(), 1);
        r.on_applied(Tick(13), 1 + READY_TTL_NS + 1);
        assert_eq!(r.ready(), 0);
    }
}
