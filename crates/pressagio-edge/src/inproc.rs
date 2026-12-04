//! The Edge in process: the decisions of the Edge for a client library that lives in the
//! application process (`pressagio-node`), without the PostgreSQL wire protocol.
//!
//! The client library keeps the *results* (in its own representation); this module keeps the
//! *entries* (tokens, classes, `c`, context: what the serve decision depends on) and an id per
//! result, never reused. Every rule is the Edge's: the serve decision through
//! [`EdgeState::check`] (the core of a standalone Edge or the node agent's shared memory of a
//! pod), fills through [`EdgeState::begin_fill`] / [`EdgeState::complete_fill`] (the ticket is
//! taken before the query is sent), tokens through `pressagio-sql` from the Gate's `ANALYZE`,
//! classes and the cacheable output types as in the proxy.
//!
//! What the client library must guarantee (the proxy guarantees it at the wire level):
//! * `ns` identifies everything else the result depends on: the session's user, search path
//!   and output settings (a probe of a session outside any transaction and without temporary
//!   objects), and the library's own decoding configuration;
//! * a result is only served locally on a session that is idle (no transaction, nothing in
//!   flight), and the fill query is sent after [`InProc::prepare_fill`] returned, on such a
//!   session, through the Gate.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use pressagio_core::ClassSet;
use pressagio_core::edge::{Entry, FillTicket, MissReason, ServeDecision};
use pressagio_core::token::Token;
use pressagio_sql::Param;

use crate::session::{cache_key, output_types_ok, push_bytes, relation_classes, relation_infos};
use crate::state::EdgeState;

/// One parameter as the client sends it: `None` (NULL) or its bytes and format.
pub type ParamValue = Option<(Vec<u8>, bool)>;

/// Decision of [`InProc::lookup`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// Served: the id of the result.
    Hit(u64),
    /// Cacheable, not servable now: fill it ([`InProc::prepare_fill`]).
    Fill,
    /// `closed` has not reached the target yet ([`InProc::wait`]).
    Wait,
    /// Not a cacheable read: send it as is (it may change the session).
    NotCacheable,
    /// A cacheable read the Edge cannot decide now (fenced, not subscribed, context
    /// changed): send it as is.
    Unavailable,
}

struct PendingFill {
    /// Local clock (ns) when the ticket was taken: a miss-cost sample at completion.
    started: u64,
    ticket: FillTicket,
    tokens: Vec<Token>,
    classes: ClassSet,
    key: [u8; 32],
}

pub struct InProc {
    pub st: Arc<EdgeState>,
    /// Entries by key, with the id of their result (shared: a lookup copies no tokens).
    store: quick_cache::sync::Cache<[u8; 32], Arc<(Entry, u64)>>,
    fills: Mutex<HashMap<u64, PendingFill>>,
    next: AtomicU64,
}

impl InProc {
    pub fn new(st: Arc<EdgeState>, capacity: usize) -> InProc {
        InProc {
            st,
            store: quick_cache::sync::Cache::new(capacity.max(16)),
            fills: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
        }
    }

    /// The key material of a statement: `ns`, the SQL text and every parameter.
    pub fn material(ns: &[u8], sql: &str, params: &[ParamValue]) -> Vec<u8> {
        let mut m = Vec::with_capacity(ns.len() + sql.len() + 32 + 16 * params.len());
        push_bytes(&mut m, ns);
        m.push(b'Q');
        push_bytes(&mut m, sql.as_bytes());
        for p in params {
            match p {
                None => m.push(0),
                Some((v, binary)) => {
                    m.push(if *binary { 2 } else { 1 });
                    push_bytes(&mut m, v);
                }
            }
        }
        m
    }

    fn key_now(&self, material: &[u8]) -> Option<[u8; 32]> {
        let (epoch, catalog) = self.st.epoch_catalog()?;
        Some(cache_key(material, epoch.0, catalog))
    }

    /// Serve decision for the statement `sql` with key material `material`, at a clock reading
    /// taken now.
    pub fn lookup(&self, sql: &str, material: &[u8]) -> Lookup {
        if self.st.cacheable(sql).is_none() {
            return Lookup::NotCacheable;
        }
        let Some(key) = self.key_now(material) else {
            self.st.counters.inc("miss_context");
            return Lookup::Unavailable;
        };
        let Some(hit) = self.store.get(&key) else {
            self.st.counters.inc("miss_cold");
            return Lookup::Fill;
        };
        self.decide(&hit.0, hit.1, true)
    }

    fn decide(&self, entry: &Entry, id: u64, count: bool) -> Lookup {
        self.decide_at(entry, id, count, self.st.now())
    }

    fn decide_at(
        &self,
        entry: &Entry,
        id: u64,
        count: bool,
        t0: pressagio_core::clock::ClockReading,
    ) -> Lookup {
        let why = match self.st.check_t0(entry, t0) {
            ServeDecision::Hit { .. } => {
                self.st.counters.inc("hits");
                return Lookup::Hit(id);
            }
            ServeDecision::Wait { .. } => return Lookup::Wait,
            ServeDecision::Miss(MissReason::Fenced(_)) => ("miss_fenced", Lookup::Unavailable),
            ServeDecision::Miss(MissReason::Context) => ("miss_context", Lookup::Unavailable),
            ServeDecision::Miss(MissReason::Touched) => ("miss_touched", Lookup::Fill),
        };
        if count {
            self.st.counters.inc(why.0);
        }
        why.1
    }

    /// Wait for `closed` to reach the target, then decide (docs/DESIGN-DECISIONS.md, "Wait-or-go"): the
    /// target is the one of a single clock reading taken now (right after the `lookup` that
    /// answered `Wait`), and the read waits only while the expected wait (the ticks `closed`
    /// is short, one per heartbeat) fits in the estimated cost of a miss, never more than
    /// `w_max`; otherwise it goes to the database at once.
    pub async fn wait(&self, material: &[u8]) -> Lookup {
        let t0 = self.st.now();
        let budget = self.st.wait_budget(0);
        let deadline = tokio::time::Instant::now() + budget;
        let tau = self.st.tau_ns();
        self.st.counters.inc("waits");
        let mut waited = false;
        loop {
            let notified = self.st.heartbeat.notified();
            let Some(key) = self.key_now(material) else {
                self.st.counters.inc("miss_context");
                return Lookup::Unavailable;
            };
            let Some(hit) = self.store.get(&key) else {
                return Lookup::Fill;
            };
            match self.st.check_t0(&hit.0, t0) {
                ServeDecision::Wait { closed, target } => {
                    let short = closed.map_or(u64::MAX, |c| target.0.saturating_sub(c.0));
                    let est = std::time::Duration::from_nanos(short.saturating_mul(tau));
                    if tokio::time::Instant::now()
                        .checked_add(est)
                        .is_none_or(|t| t > deadline)
                    {
                        self.st.counters.inc("miss_wait_skipped");
                        return Lookup::Fill;
                    }
                }
                _ => {
                    let r = self.decide_at(&hit.0, hit.1, false, t0);
                    if waited && matches!(r, Lookup::Hit(_)) {
                        self.st.counters.inc("waited_hits");
                    }
                    return r;
                }
            }
            waited = true;
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                self.st.counters.inc("miss_wait_timeout");
                return Lookup::Fill;
            }
        }
    }

    /// Analyze the statement (Gate `ANALYZE`, memoized), compute its tokens and take the
    /// fill ticket. The query must be sent only after this returns `Some(fill id)`.
    pub async fn prepare_fill(
        &self,
        sql: &str,
        material: &[u8],
        params: &[ParamValue],
        search_path: &str,
    ) -> Option<u64> {
        let reject = |why: &str| {
            self.st.counters.inc("not_cacheable");
            if self.st.debug {
                eprintln!("pressagio-node: not cacheable ({why}): {sql}");
            }
            None
        };
        let query = self.st.cacheable(sql)?;
        let rels = match self.st.analyze(sql, search_path).await {
            Ok(r) => r,
            Err(why) => return reject(&why),
        };
        let info = relation_infos(&rels);
        let ps: Vec<Param> = params
            .iter()
            .map(|p| Param {
                value: p.as_ref().map(|(v, _)| v.as_slice()),
                binary: p.as_ref().is_some_and(|(_, b)| *b),
                declared_oid: 0,
            })
            .collect();
        let tokens = match query.tokens(&info, &ps) {
            Ok(t) => t,
            Err(why) => return reject(&format!("{why:?}")),
        };
        let Some(classes) = relation_classes(&rels) else {
            return reject("class out of range");
        };
        // The ticket (applied_through) must be read before the query is sent.
        let Some(ticket) = self.st.begin_fill() else {
            self.st.counters.inc("fill_rejected");
            return None;
        };
        if rels.iter().any(|r| r.catalog != ticket.catalog) {
            self.st.counters.inc("fill_rejected");
            return None;
        }
        let key = cache_key(material, ticket.epoch.0, ticket.catalog);
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.fills.lock().expect("fills").insert(
            id,
            PendingFill {
                started: self.st.now().raw,
                ticket,
                tokens,
                classes,
                key,
            },
        );
        Some(id)
    }

    /// The fill's query succeeded with text-format columns of types `types`: store the entry
    /// and return the id of the result (the fill id), or `None` (not cacheable, context
    /// changed meanwhile).
    pub fn complete_fill(&self, fill: u64, types: &[u32]) -> Option<u64> {
        let f = self.fills.lock().expect("fills").remove(&fill)?;
        self.st
            .note_miss_cost(self.st.now().raw.saturating_sub(f.started));
        if !output_types_ok(types, &[]) {
            self.st.counters.inc("fill_rejected");
            return None;
        }
        match self.st.complete_fill(f.ticket, f.tokens, f.classes) {
            Some(entry) => {
                self.st.counters.inc("fills");
                self.store.insert(f.key, Arc::new((entry, fill)));
                Some(fill)
            }
            None => {
                self.st.counters.inc("fill_rejected");
                None
            }
        }
    }

    /// The fill's query failed, or the session was not clean: forget the ticket.
    pub fn abort_fill(&self, fill: u64) {
        self.fills.lock().expect("fills").remove(&fill);
    }

    pub fn entries(&self) -> usize {
        self.store.len()
    }
}
