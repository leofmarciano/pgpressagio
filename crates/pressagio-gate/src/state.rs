//! The embedded Sequencer and the state shared by every Gate session.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use pressagio_core::clock::{Clock, OsClock};
use pressagio_core::quorum::{ConfigNotice, GateView, Membership, QuorumMutations};
use pressagio_core::sequencer::{SeqError, Sequencer};
use pressagio_core::token::Token;
use pressagio_core::types::{ClassId, ClassSet, Epoch, Nanos, Owner, RegId};
use pressagio_proxy::Counters;
use pressagio_sql::Class;
use tokio::sync::broadcast;

use crate::config::Config;

pub const COUNTERS: &[&str] = &[
    "sessions",
    "groups",
    "forward",
    "wrapped_autocommit",
    "commit_direct",
    "commit_registered",
    "coarse",
    "forbidden",
    "begin_split",
    "rejected_flush",
    "release_wait_ns",
    "releases",
    "wrapped_execute_ns",
    "wrapped_register_ns",
    "wrapped_commit_ns",
    "wrapped_total_ns",
    "wrapped_timed",
    "resolved",
    "resolved_by_backend_gone",
    "unexpected_commit",
    "analyze",
    "epoch_changes",
    "lease_renewals",
    "lease_failures",
    "session_setup_redo",
    "slack_reports",
    "lead_changes",
    "lead_below_floor",
    "lead_raised",
    "lead_idle_zero",
    "class_map_changes",
    "client_gone_terminations",
    "paused_segments",
    "wrapped_segments",
    "first_touch_announced",
    "first_touch_skipped",
    "own_statements_missing",
    "predict_covered",
    "predict_partial",
    "predict_missed",
    "predict_skipped",
    "tripwire_commits_checked",
    "tripwire_alarms",
    "tripwire_errors",
    "link_drops",
    "link_late_registrations",
    "link_congested",
    "gate_links",
    "gate_link_orphans",
    "lane_epoch_mismatch",
    "lane_register_failures",
    "membership_changes",
    "membership_setup_retries",
    "cfg_registered",
    "drains",
    "replication_sessions",
];

/// A registration made by a session.
#[derive(Clone, Copy, Debug)]
pub struct Reg {
    pub id: RegId,
    pub all: bool,
    pub epoch: Epoch,
}

#[derive(Debug)]
pub enum ReleaseError {
    /// The omen is gone (epoch change) or the lease lapsed: the commit must not be forwarded.
    Lost,
    Timeout,
}

/// A classified statement string.
#[derive(Clone, Debug)]
pub struct Classified {
    pub classes: Arc<Vec<Class>>,
    /// 0-based parameters used as `set_config` names; checked at `Bind`.
    pub guards: Arc<Vec<usize>>,
    /// What the Gate learned about its writes (shared by every session).
    pub predict: Arc<crate::predict::Statement>,
}

/// Quorum mode: one omen of a session: the view it was registered under, and `(lane,
/// registration)`.
type QuorumReg = (GateView, Vec<(usize, Reg)>);

pub struct Gate {
    pub cfg: Config,
    pub clock: OsClock,
    seq: Mutex<Sequencer>,
    frames: broadcast::Sender<Bytes>,
    pub epoch: AtomicU64,
    pub counters: Counters,
    /// Keyed by client SQL text: a fast hash with a per-process random seed.
    memo: Mutex<HashMap<String, Classified, foldhash::fast::RandomState>>,
    /// Predicted footprints of autocommit writes.
    pub predictor: crate::predict::Predictor,
    /// Sessions waiting for `RELEASE(id)`, woken by the heartbeat thread.
    waiters: Mutex<HashMap<RegId, tokio::sync::oneshot::Sender<()>>>,
    /// `TABLE(R)` token → class of `R` (`pressagio.tracked.lead_class`).
    classes: Mutex<HashMap<Token, ClassId>>,
    /// The catalog read before the class map was last loaded (`u64::MAX`: never): the map
    /// holds every tracking change resolved before the catalog reached it.
    class_map_catalog: AtomicU64,
    /// Fleet slack histogram of each lead class since its last tuning step.
    slack: Mutex<Vec<Vec<u64>>>,
    /// Per class: the next tuning step discards its samples (they straddle a lead change).
    slack_stale: Mutex<Vec<bool>>,
    /// Measured lead floor per class (ticks; 0 until measured) and the last floor logged.
    lead_floor: Vec<AtomicU64>,
    lead_warned: Vec<AtomicU64>,
    /// Measured delivery bound per class (ticks), and the raise asked for in the previous
    /// round (0: none).
    lead_bound: Vec<AtomicU64>,
    lead_up: Vec<AtomicU64>,
    /// Registrations per class since the class's slack histogram was last taken (the write
    /// side of auto-L's cost).
    class_writes: Vec<AtomicU64>,
    /// Tuning rounds in a row without any slack sample, per class.
    idle_rounds: Vec<AtomicU64>,
    /// Measured `ε` of the fleet (round trip of each Edge's anchor ping), last samples.
    eps: Mutex<std::collections::VecDeque<u64>>,
    /// Tripwire: omens announced per transaction id, coarse windows.
    pub ledger: Mutex<crate::tripwire::Ledger>,
    /// A new epoch was requested (the tripwire tripped).
    pub epoch_request: tokio::sync::Notify,
    /// `gate` role: the link to the remote Sequencer (unset: the embedded one).
    pub remote: std::sync::OnceLock<Arc<crate::link::Link>>,
    /// `gate` role with a quorum of announcers: one link per lane id
    /// (`MAX_LANES` of them; a link runs once its lane is in the membership).
    pub lanes: std::sync::OnceLock<Vec<Arc<crate::link::Link>>>,
    /// `gate` role in quorum mode: the membership as last read (sessions open against it).
    pub membership: std::sync::RwLock<Option<Arc<Membership>>>,
    /// Quorum mode: registrations of the sessions, by handle: the view they were registered under
    /// and `(lane, registration at that lane)`.
    qregs: Arc<Mutex<HashMap<u64, QuorumReg>>>,
    /// Announcer in quorum mode: the configuration this lane announces to new subscribers (the
    /// newest `Config` frame it appended, or the one read at start with `k = 0`). Locked
    /// after the Sequencer lock.
    notice: Mutex<Option<ConfigNotice>>,
    next_qreg: AtomicU64,
    /// Sequencer side: the current epoch, for the Gate links (`GATE_EPOCH`).
    pub epoch_watch: tokio::sync::watch::Sender<u64>,
    /// Identity of this Sequencer's stream (random per process, `WELCOME`).
    pub stream_id: u64,
    /// The bounded wall clock that stamps heartbeats, if configured.
    pub wall: Option<pressagio_proxy::wall::WallSource>,
}

impl Gate {
    pub fn new(cfg: Config, seq: Sequencer) -> Arc<Gate> {
        let (frames, _) = broadcast::channel(cfg.stream_window);
        let seq_epoch = seq.epoch().0;
        let epoch = AtomicU64::new(seq_epoch);
        Arc::new(Gate {
            cfg,
            clock: OsClock,
            wall: pressagio_proxy::wall::from_env(),
            seq: Mutex::new(seq),
            frames,
            epoch,
            counters: Counters::new(COUNTERS),
            memo: Mutex::new(HashMap::default()),
            predictor: Default::default(),
            waiters: Mutex::new(HashMap::new()),
            classes: Mutex::new(HashMap::new()),
            class_map_catalog: AtomicU64::new(u64::MAX),
            slack: Mutex::new(vec![
                vec![0; pressagio_proto::SLACK_BUCKETS];
                pressagio_core::MAX_CLASSES
            ]),
            slack_stale: Mutex::new(vec![false; pressagio_core::MAX_CLASSES]),
            lead_floor: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            lead_warned: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            lead_bound: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            lead_up: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            class_writes: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            idle_rounds: (0..pressagio_core::MAX_CLASSES)
                .map(|_| AtomicU64::new(0))
                .collect(),
            eps: Mutex::new(std::collections::VecDeque::new()),
            ledger: Mutex::new(crate::tripwire::Ledger::default()),
            epoch_request: tokio::sync::Notify::new(),
            remote: std::sync::OnceLock::new(),
            lanes: std::sync::OnceLock::new(),
            membership: std::sync::RwLock::new(None),
            qregs: Arc::new(Mutex::new(HashMap::new())),
            notice: Mutex::new(None),
            next_qreg: AtomicU64::new(1),
            epoch_watch: tokio::sync::watch::channel(seq_epoch).0,
            stream_id: random_u64(),
        })
    }

    /// Install the classes of the tracked tables. Classes without a configured lead fall
    /// back to class 0. An Edge entry relies on the class of each table it
    /// reads and a write on the classes of the tables it writes, so both must come from one
    /// map. The map is therefore constant per catalog: a different map is installed under the
    /// Sequencer lock together with a catalog bump, so every entry filled under the new
    /// catalog sees only omens registered with the new map, and every omen registered with
    /// the old one precedes the heartbeat that announces the new catalog. Returns whether the
    /// map changed.
    pub fn set_classes(&self, tracked: Vec<(u32, u32)>) -> bool {
        self.predictor.set_roots(tracked.iter().map(|(id, _)| *id));
        let n = self.cfg.class_leads.len() as u32;
        let m: HashMap<Token, ClassId> = tracked
            .into_iter()
            .map(|(id, c)| (Token::table(id), ClassId(if c < n { c as u16 } else { 0 })))
            .collect();
        let mut seq = self.seq.lock().expect("sequencer lock");
        let mut classes = self.classes.lock().expect("classes lock");
        if *classes == m {
            return false;
        }
        *classes = m;
        seq.bump_catalog();
        drop(classes);
        self.publish(&mut seq);
        self.counters.inc("class_map_changes");
        true
    }

    /// The classes a footprint registers under: the classes of the tables it writes (each
    /// write's footprint holds `TABLE(R)` for every table `R` it writes); class 0
    /// when none is known; every class for `ALL` (the Sequencer expands it). The Sequencer
    /// gives the omen the largest lead of these classes and a tick above each class's promise.
    /// Must be called under the Sequencer lock (the map is constant per catalog).
    fn classes_of(&self, footprint: &[Token]) -> ClassSet {
        let classes = self.classes.lock().expect("classes lock");
        let mut set = ClassSet::EMPTY;
        for t in footprint {
            if let Some(&c) = classes.get(t) {
                set.insert(c);
            }
        }
        if set.is_empty() {
            set.insert(ClassId(0));
        }
        set
    }

    /// `(catalog, class of each table)` read atomically (for `ANALYZE` replies): the classes
    /// an Edge entry of this catalog depends on.
    pub fn catalog_and_classes(&self) -> (u64, HashMap<Token, ClassId>) {
        let seq = self.seq.lock().expect("sequencer lock");
        let classes = self.classes.lock().expect("classes lock");
        (seq.catalog(), classes.clone())
    }

    /// Add an Edge's slack report of one lead class and its measured `ε`.
    pub fn add_slack(&self, class: u16, eps_ns: u64, counts: &[u64]) {
        self.counters.inc("slack_reports");
        if eps_ns > 0 {
            let mut e = self.eps.lock().expect("eps lock");
            if e.len() >= 4096 {
                e.pop_front();
            }
            e.push_back(eps_ns);
        }
        let mut h = self.slack.lock().expect("slack lock");
        let Some(h) = h.get_mut(class as usize) else {
            return;
        };
        for (a, b) in h.iter_mut().zip(counts) {
            *a += b;
        }
    }

    /// Quantile `q` of the measured `ε` samples (ns).
    pub fn eps_quantile(&self, q: f64) -> Option<u64> {
        let mut v: Vec<u64> = self.eps.lock().expect("eps lock").iter().copied().collect();
        if v.is_empty() {
            return None;
        }
        v.sort_unstable();
        let i = ((v.len() as f64 - 1.0) * q).round() as usize;
        Some(v[i.min(v.len() - 1)])
    }

    /// One tuning step, per lead class: set each tuned class's lead so that a fraction
    /// `auto_lead_quantile` of the fleet's reads of entries of that class find
    /// `closed_c >= target` (slack `>= 0`) without waiting. The slack is measured with each
    /// Edge's real `U_E` (its real ping, so the measured `ε` is in it), not a modeled one.
    /// Safe at any time and for any class: safety does not depend on `L`, and the heartbeat's
    /// horizon also covers the highest tick registered, so lowering a lead is safe too.
    pub fn tune_lead(&self) {
        use crate::config::LeadFloor;
        for c in 0..self.cfg.class_leads.len() {
            let class = c as u16;
            let tuned = self.cfg.auto_lead && self.cfg.auto_lead_classes.contains(&class);
            if !tuned && self.cfg.lead_floor == LeadFloor::Off {
                continue;
            }
            let h = {
                let mut s = self.slack.lock().expect("slack lock");
                let n: u64 = s[c].iter().sum();
                if tuned {
                    // A class nobody reads through a cache: its writes stop paying a lead
                    // that serves no read; back to its configured lead at the first read.
                    if n == 0 {
                        let idle = self.idle_rounds[c].fetch_add(1, Ordering::Relaxed) + 1;
                        if idle == IDLE_ROUNDS {
                            let mut seq = self.seq.lock().expect("sequencer lock");
                            if seq.class_lead(ClassId(class)) > 0 {
                                seq.set_class_lead(ClassId(class), 0);
                                drop(seq);
                                self.counters.inc("lead_changes");
                                self.counters.inc("lead_idle_zero");
                                eprintln!(
                                    "pressagio-gate: class {class}: no cached reads for {IDLE_ROUNDS} s; lead -> 0"
                                );
                            }
                        }
                        continue;
                    }
                    if self.idle_rounds[c].swap(0, Ordering::Relaxed) >= IDLE_ROUNDS {
                        let mut seq = self.seq.lock().expect("sequencer lock");
                        if seq.class_lead(ClassId(class)) == 0 {
                            seq.set_class_lead(ClassId(class), self.cfg.class_leads[c]);
                            drop(seq);
                            self.counters.inc("lead_changes");
                            s[c] = vec![0; pressagio_proto::SLACK_BUCKETS];
                            self.slack_stale.lock().expect("stale lock")[c] = true;
                            continue;
                        }
                    }
                }
                if n < 1000 {
                    continue;
                }
                std::mem::replace(&mut s[c], vec![0; pressagio_proto::SLACK_BUCKETS])
            };
            // The writes of the same window as the histogram.
            let writes = self.class_writes[c].swap(0, Ordering::Relaxed);
            {
                let mut stale = self.slack_stale.lock().expect("stale lock");
                if std::mem::replace(&mut stale[c], false) {
                    continue;
                }
            }
            let (Some(p), Some(p50)) = (
                slack_quantile(&h, 1.0 - self.cfg.auto_lead_quantile),
                slack_quantile(&h, 0.5),
            ) else {
                continue;
            };
            let mut seq = self.seq.lock().expect("sequencer lock");
            let cur = seq.class_lead(ClassId(class));
            let clamp = |x: i64| x.clamp(0, self.cfg.lead_max as i64) as u64;
            // The smallest lead at which the quantile's reads find `closed >= target` (ε, δ
            // and the heartbeat period are all in the slack), and the delivery bound itself:
            // the lead below which most reads find `closed` short on arrival.
            let floor = clamp(cur as i64 - p);
            let bound = clamp(cur as i64 - p50);
            // Auto-L: the lead with the smallest total cost for this class, writes and reads
            // together (ties: the smaller lead).
            let best = self.cheapest_lead(&h, cur, writes);
            self.lead_floor[c].store(floor, Ordering::Relaxed);
            self.lead_bound[c].store(bound, Ordering::Relaxed);
            // Raising needs two rounds in a row asking for it (to the smaller of the two): a
            // single burst of late reads (a pause, a slow network moment) must not ratchet
            // the lead up — every write of the class would pay for it.
            let target = if tuned { best } else { floor };
            let wanted = if tuned { best > cur } else { bound > cur };
            let prev = self.lead_up[c].swap(if wanted { target } else { 0 }, Ordering::Relaxed);
            let up = (wanted && prev > cur).then(|| target.min(prev));
            let new = if tuned {
                match up {
                    Some(u) => u,
                    None if best < cur => best,
                    None => cur,
                }
            } else {
                match up {
                    Some(u) if cur > 0 && self.cfg.lead_floor == LeadFloor::Raise => u,
                    _ => cur,
                }
            };
            if !tuned && cur < bound {
                self.counters.inc("lead_below_floor");
                if self.lead_warned[c].swap(bound, Ordering::Relaxed) != bound {
                    eprintln!(
                        "pressagio-gate: class {class}: lead {cur} ticks is below the measured delivery bound {bound} (most reads find closed short); {}",
                        if new != cur {
                            format!("raised to {new} (PRESSAGIO_LEAD_FLOOR=raise)")
                        } else if cur == 0 {
                            "kept: L = 0 is a choice (reads wait or go to the database)".to_string()
                        } else if self.cfg.lead_floor == LeadFloor::Raise {
                            "raised if it persists (PRESSAGIO_LEAD_FLOOR=raise)".to_string()
                        } else {
                            "kept (PRESSAGIO_LEAD_FLOOR=warn)".to_string()
                        }
                    );
                }
            }
            if new != cur {
                seq.set_class_lead(ClassId(class), new);
                drop(seq);
                self.lead_up[c].store(0, Ordering::Relaxed);
                self.slack_stale.lock().expect("stale lock")[c] = true;
                self.counters.inc("lead_changes");
                if !tuned {
                    self.counters.inc("lead_raised");
                } else if pressagio_proxy::env::debug() {
                    eprintln!(
                        "pressagio-gate: class {class}: lead {cur} -> {new} (auto; floor {floor}, bound {bound}, {writes} writes)"
                    );
                }
            }
        }
    }

    /// Auto-L's choice for one class (see [`cheapest_lead`]); the miss cost is estimated as
    /// the median ping round trip the Edges report plus a tick, at least four ticks.
    fn cheapest_lead(&self, h: &[u64], cur: u64, writes: u64) -> u64 {
        let tau = self.cfg.tau;
        let miss = self
            .eps_quantile(0.5)
            .map_or(4 * tau, |e| (e + tau).max(4 * tau));
        cheapest_lead(h, cur, writes, tau, miss, self.cfg.lead_max)
    }

    pub fn class_leads(&self) -> Vec<u64> {
        let seq = self.seq.lock().expect("sequencer lock");
        (0..self.cfg.class_leads.len())
            .map(|i| seq.class_lead(ClassId(i as u16)))
            .collect()
    }

    pub fn now(&self) -> Nanos {
        self.clock.read().raw
    }

    pub fn epoch(&self) -> Epoch {
        Epoch(self.epoch.load(Ordering::Acquire))
    }

    /// Publish the Sequencer's pending frames (under its lock, so the stream order is the
    /// order in which the Sequencer appended them).
    fn publish(&self, seq: &mut Sequencer) {
        for f in seq.drain_frames() {
            let mut buf = Vec::with_capacity(64);
            pressagio_proto::encode(&f, &mut buf);
            let _ = self.frames.send(Bytes::from(buf));
        }
    }

    /// Subscribe a stream connection: `(epoch, next_seq, receiver, notice)` taken atomically
    /// (the notice is the newest lane configuration announced before `next_seq`).
    pub fn subscribe(&self) -> (Epoch, u64, broadcast::Receiver<Bytes>, Option<ConfigNotice>) {
        let seq = self.seq.lock().expect("sequencer lock");
        let notice = self.notice.lock().expect("notice lock").clone();
        (seq.epoch(), seq.next_seq(), self.frames.subscribe(), notice)
    }

    /// The configuration this lane announces from its start (read before its first
    /// heartbeat, `k = 0`).
    pub fn set_notice(&self, n: ConfigNotice) {
        let _seq = self.seq.lock().expect("sequencer lock");
        *self.notice.lock().expect("notice lock") = Some(n);
    }

    /// Membership change at this lane: `CFG(V)` (`{ALL}`) and `Config(V, members, k)` right
    /// after it.
    pub fn register_config_local(
        &self,
        owner: Owner,
        notice: ConfigNotice,
    ) -> Result<Reg, SeqError> {
        let mut seq = self.seq.lock().expect("sequencer lock");
        let (id, notice) = seq.register_config(&self.clock, owner, notice)?;
        let epoch = seq.epoch();
        self.publish(&mut seq);
        *self.notice.lock().expect("notice lock") = Some(notice);
        self.counters.inc("cfg_registered");
        Ok(Reg {
            id,
            all: true,
            epoch,
        })
    }

    /// Membership change drain: the omens pending now.
    pub fn pending_snapshot(&self) -> (Epoch, Vec<RegId>) {
        let seq = self.seq.lock().expect("sequencer lock");
        (seq.epoch(), seq.pending().keys().copied().collect())
    }

    /// Is any of `ids` (of `epoch`) still pending? An epoch change ended them all.
    pub fn any_pending(&self, epoch: Epoch, ids: &[RegId]) -> bool {
        let seq = self.seq.lock().expect("sequencer lock");
        seq.epoch() == epoch && ids.iter().any(|id| seq.pending().contains_key(id))
    }

    /// Heartbeat, then wake every session whose omen became releasable.
    pub fn heartbeat_and_release(&self) {
        let released = {
            let mut seq = self.seq.lock().expect("sequencer lock");
            let beat = match &self.wall {
                // The wall clock is read before `g`, under the same lock.
                Some(w) => seq.heartbeat_stamped(&self.clock, &*w.clock, &w.cfg),
                None => seq.heartbeat(&self.clock),
            };
            if beat.is_ok() {
                self.publish(&mut seq);
            }
            seq.releases(&self.clock)
        };
        if released.is_empty() {
            return;
        }
        let mut w = self.waiters.lock().expect("waiters lock");
        for (id, _) in released {
            if let Some(tx) = w.remove(&id) {
                let _ = tx.send(());
            }
        }
    }

    pub fn set_lease(&self, until: Nanos) {
        let mut seq = self.seq.lock().expect("sequencer lock");
        let cur = seq.lease_until().unwrap_or(0);
        seq.set_lease(Some(until.max(cur)));
    }

    pub fn expire_lease(&self) {
        self.seq.lock().expect("sequencer lock").set_lease(Some(0));
    }

    /// `g` for a pong: read after the ping arrived; `None` without a valid lease.
    pub fn pong_g(&self) -> Option<Nanos> {
        let seq = self.seq.lock().expect("sequencer lock");
        let g = self.clock.read().raw;
        match seq.lease_until() {
            Some(l) if g <= l => Some(g),
            _ => None,
        }
    }

    pub fn catalog(&self) -> u64 {
        self.seq.lock().expect("sequencer lock").catalog()
    }

    /// The class map was loaded from `pressagio.tracked` after the catalog was read as `cat`.
    pub fn class_map_loaded_at(&self, cat: u64) {
        self.class_map_catalog.store(cat, Ordering::Release);
    }

    pub fn must_change_epoch(&self) -> bool {
        self.seq
            .lock()
            .expect("sequencer lock")
            .must_change_epoch(&self.clock, self.cfg.epoch_tick_limit)
    }

    /// Start epoch `e` after the epoch fence (forced epoch change).
    pub fn begin_epoch(&self, e: Epoch) {
        let mut seq = self.seq.lock().expect("sequencer lock");
        seq.begin_epoch(e);
        // Every omen of the old epoch is over, `CFG` included: the new epoch's heartbeats
        // follow it, as for a lane incarnation that starts after the drain (`k = 0`).
        if let Some(n) = self.notice.lock().expect("notice lock").as_mut() {
            n.k = pressagio_core::types::Tick(0);
        }
        self.epoch.store(e.0, Ordering::Release);
        self.epoch_watch.send_replace(e.0);
        // Omens of the old epoch are gone: their waiters fail (the commit is not forwarded).
        self.waiters.lock().expect("waiters lock").clear();
        self.publish(&mut seq);
        self.counters.inc("epoch_changes");
    }

    /// Key of an omen in the tripwire's coarse windows.
    pub fn coarse_key(r: Reg) -> u64 {
        (r.epoch.0 << 40) ^ r.id.0
    }

    /// `gate` role: the remote Sequencer's epoch (from the link).
    pub fn set_remote_epoch(&self, e: Epoch) {
        self.epoch.store(e.0, Ordering::Release);
    }

    /// Register a footprint, at the embedded Sequencer or through the link.
    pub async fn register(
        &self,
        footprint: Vec<Token>,
        owner: Owner,
        xid: Option<u64>,
    ) -> Result<Reg, SeqError> {
        match self.remote.get() {
            Some(l) => {
                l.register(footprint, owner.backend, xid, self.cfg.release_timeout)
                    .await
            }
            None => self.register_local(footprint, owner, xid),
        }
    }

    /// The membership as last read (`gate` role with a quorum of announcers).
    pub fn membership(&self) -> Option<Arc<Membership>> {
        self.membership.read().expect("membership lock").clone()
    }

    /// Install a membership read from the database; returns whether it changed.
    pub fn set_membership(&self, m: Membership) -> bool {
        let mut cur = self.membership.write().expect("membership lock");
        if cur.as_deref() == Some(&m) {
            return false;
        }
        if cur.as_ref().is_some_and(|c| c.seq > m.seq) {
            return false; // an older read
        }
        *cur = Some(Arc::new(m));
        self.counters.inc("membership_changes");
        true
    }

    /// Register at every lane of the session's view whose session lock the session holds for the
    /// lane's current epoch (`held[lane]`, taken when the session opened). A registration answered
    /// with another epoch is dropped (the session is not fenced by that epoch). Fails unless the
    /// lanes registered could release it under `view`.
    pub async fn register_quorum(
        &self,
        footprint: Vec<Token>,
        owner: Owner,
        xid: Option<u64>,
        held: &[Option<u64>],
        view: &GateView,
    ) -> Result<Reg, SeqError> {
        let links = self.lanes.get().expect("quorum");
        let all = footprint.contains(&Token::all());
        let mut set = tokio::task::JoinSet::new();
        for lane in view.lanes() {
            let i = lane as usize;
            let (Some(l), Some(e)) = (links.get(i), held.get(i).copied().flatten()) else {
                continue;
            };
            if !l.is_up() || l.epoch.load(Ordering::Acquire) != e {
                continue;
            }
            let (l, fp, timeout) = (l.clone(), footprint.clone(), self.cfg.release_timeout);
            let backend = owner.backend;
            set.spawn(async move { (i, e, l.register(fp, backend, xid, timeout).await) });
        }
        // Return as soon as the lanes registered so far make a quorum of the view: that is all
        // the release needs. Lanes that answer later are added to the registration (or resolved
        // at once if it is already resolved), so no omen is left behind at any lane.
        let mut got = Vec::new();
        let mut quorum = false;
        while let Some(r) = set.join_next().await {
            let Ok((i, e, r)) = r else { continue };
            match r {
                Ok(reg) if reg.epoch.0 == e => got.push((i, reg)),
                Ok(reg) => {
                    self.counters.inc("lane_epoch_mismatch");
                    links[i].resolve(reg);
                }
                Err(_) => self.counters.inc("lane_register_failures"),
            }
            let lanes: Vec<u64> = got.iter().map(|(i, _)| *i as u64).collect();
            if view.release_ok(&lanes, QuorumMutations::default()) {
                quorum = true;
                break;
            }
        }
        if !quorum {
            for (i, reg) in got {
                links[i].resolve(reg);
            }
            return Err(SeqError::LeaseExpired);
        }
        let h = self.next_qreg.fetch_add(1, Ordering::Relaxed);
        self.qregs
            .lock()
            .expect("qregs")
            .insert(h, (view.clone(), got));
        if !set.is_empty() {
            let (qregs, links) = (self.qregs.clone(), links.clone());
            tokio::spawn(async move {
                while let Some(r) = set.join_next().await {
                    let Ok((i, e, Ok(reg))) = r else { continue };
                    let mut q = qregs.lock().expect("qregs");
                    match q.get_mut(&h) {
                        Some((_, regs)) if reg.epoch.0 == e => regs.push((i, reg)),
                        _ => {
                            drop(q);
                            links[i].resolve(reg);
                        }
                    }
                }
            });
        }
        Ok(Reg {
            id: RegId(h),
            all,
            epoch: Epoch(0),
        })
    }

    /// Waits for `RELEASE` from a majority of every configuration of the view the omen was
    /// registered under.
    async fn await_release_quorum(&self, r: Reg) -> Result<(), ReleaseError> {
        let links = self.lanes.get().expect("quorum");
        let (view, regs) = self
            .qregs
            .lock()
            .expect("qregs")
            .get(&r.id.0)
            .cloned()
            .ok_or(ReleaseError::Lost)?;
        let start = self.now();
        let mut set = tokio::task::JoinSet::new();
        for (i, reg) in regs.iter().copied() {
            let (l, timeout) = (links[i].clone(), self.cfg.release_timeout);
            set.spawn(async move { (i, l.await_release(reg, timeout).await) });
        }
        let mut pending: Vec<u64> = regs.iter().map(|(i, _)| *i as u64).collect();
        let mut released = Vec::new();
        let mut timeout = false;
        while let Some(res) = set.join_next().await {
            match res {
                Ok((i, Ok(()))) => released.push(i as u64),
                Ok((i, Err(e))) => {
                    timeout |= matches!(e, ReleaseError::Timeout);
                    pending.retain(|l| *l != i as u64);
                }
                Err(_) => {}
            }
            if view.release_ok(&released, QuorumMutations::default()) {
                self.released(start);
                return Ok(());
            }
            // Could the lanes still waiting complete a quorum?
            if !view.release_ok(&pending, QuorumMutations::default()) {
                break;
            }
        }
        Err(if timeout {
            ReleaseError::Timeout
        } else {
            ReleaseError::Lost
        })
    }

    /// Resolve at every lane the omen was registered at.
    fn resolve_quorum(&self, r: Reg) {
        let links = self.lanes.get().expect("quorum");
        let regs = self.qregs.lock().expect("qregs").remove(&r.id.0);
        for (i, reg) in regs.into_iter().flat_map(|(_, v)| v) {
            links[i].resolve(reg);
        }
        self.counters.inc("resolved");
    }

    /// Wait for the release, from the embedded Sequencer or through the link.
    pub async fn await_release(&self, r: Reg) -> Result<(), ReleaseError> {
        if self.lanes.get().is_some() {
            return self.await_release_quorum(r).await;
        }
        match self.remote.get() {
            Some(l) => {
                let start = self.now();
                l.await_release(r, self.cfg.release_timeout).await?;
                self.released(start);
                Ok(())
            }
            None => self.await_release_local(r).await,
        }
    }

    /// Resolve the omen, at the embedded Sequencer or through the link.
    pub fn resolve(&self, r: Reg) {
        if self.lanes.get().is_some() {
            return self.resolve_quorum(r);
        }
        match self.remote.get() {
            Some(l) => {
                l.resolve(r);
                self.counters.inc("resolved");
            }
            None => self.resolve_local(r),
        }
    }

    /// Tripwire window of a coarse group (at the Sequencer, wherever it runs).
    pub fn open_coarse(&self, key: u64, lsn: u64) {
        if self.lanes.get().is_some() {
            return; // no tripwire with a quorum of announcers
        }
        match self.remote.get() {
            Some(l) => l.coarse_open(key, lsn),
            None => self
                .ledger
                .lock()
                .expect("ledger lock")
                .open_coarse(key, lsn, self.now()),
        }
    }

    /// Register a footprint. `xid`: the transaction id it belongs to, for the
    /// tripwire (announced before the omen, hence before the `COMMIT` is forwarded).
    pub fn register_local(
        &self,
        footprint: Vec<Token>,
        owner: Owner,
        xid: Option<u64>,
    ) -> Result<Reg, SeqError> {
        let all = footprint.contains(&Token::all());
        if self.cfg.tripwire
            && let Some(x) = xid
        {
            self.ledger
                .lock()
                .expect("ledger lock")
                .announce(x, &footprint, self.now());
        }
        let mut seq = self.seq.lock().expect("sequencer lock");
        let classes = self.classes_of(&footprint);
        if !all {
            for c in classes.iter() {
                if let Some(w) = self.class_writes.get(c.0 as usize) {
                    w.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let (id, _k) = seq.register(&self.clock, classes, footprint, owner)?;
        let epoch = seq.epoch();
        self.publish(&mut seq);
        Ok(Reg { id, all, epoch })
    }

    /// Wait until the Sequencer released the omen (`g >= k·τ`, under a valid lease).
    pub async fn await_release_local(&self, r: Reg) -> Result<(), ReleaseError> {
        let start = self.now();
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            // Registered under the Sequencer lock, so a release cannot slip in between the
            // check and the registration.
            let mut seq = self.seq.lock().expect("sequencer lock");
            match seq.pending().get(&r.id).map(|p| p.released) {
                Some(released) if seq.epoch() == r.epoch => {
                    // Already releasable (`g >= k·τ`, e.g. `L = 0`): release it now rather
                    // than at the next heartbeat (the release check is the same either way).
                    if released || seq.release_one(&self.clock, r.id) {
                        drop(seq);
                        self.released(start);
                        return Ok(());
                    }
                    self.waiters.lock().expect("waiters lock").insert(r.id, tx);
                }
                _ => return Err(ReleaseError::Lost),
            }
        }
        let res = tokio::time::timeout(self.cfg.release_timeout, rx).await;
        self.waiters.lock().expect("waiters lock").remove(&r.id);
        match res {
            Ok(Ok(())) => {
                // Still ours (no epoch change since)?
                let seq = self.seq.lock().expect("sequencer lock");
                if seq.epoch() != r.epoch || !seq.pending().get(&r.id).is_some_and(|p| p.released) {
                    return Err(ReleaseError::Lost);
                }
                drop(seq);
                self.released(start);
                Ok(())
            }
            Ok(Err(_)) => Err(ReleaseError::Lost),
            Err(_) => Err(ReleaseError::Timeout),
        }
    }

    fn released(&self, start: Nanos) {
        self.counters.inc("releases");
        self.counters
            .add("release_wait_ns", self.now().saturating_sub(start));
    }

    /// Resolve after the end of the `COMMIT` (or after the backend is gone). A resolved `ALL`
    /// footprint (DDL, coarse path) bumps the catalog.
    pub fn resolve_local(&self, r: Reg) {
        let mut seq = self.seq.lock().expect("sequencer lock");
        if seq.epoch() != r.epoch {
            return;
        }
        if seq.resolve(r.id) {
            if r.all {
                seq.bump_catalog();
                if self.cfg.tripwire {
                    self.ledger
                        .lock()
                        .expect("ledger lock")
                        .closing_coarse(Self::coarse_key(r));
                }
            }
            self.counters.inc("resolved");
        }
    }

    /// Exception statistics of the Sequencer (exceptions issued, renewed, resolved; pending now).
    pub fn seq_stats(&self) -> pressagio_core::sequencer::SeqStats {
        self.seq.lock().expect("sequencer lock").stats()
    }

    pub fn pending_count(&self) -> usize {
        self.seq.lock().expect("sequencer lock").pending().len()
    }

    /// Memoized classification: the classes of the statements of `sql`, and the parameters to check
    /// at `Bind` ([`pressagio_sql::classify_with_guards`]).
    pub fn classify(&self, sql: &str) -> Classified {
        if let Some(c) = self.memo.lock().expect("memo lock").get(sql) {
            return c.clone();
        }
        let (classes, guards) = pressagio_sql::classify_with_guards(sql);
        let c = Classified {
            classes: Arc::new(classes),
            guards: Arc::new(guards),
            predict: Arc::default(),
        };
        let mut m = self.memo.lock().expect("memo lock");
        if m.len() > 50_000 {
            m.clear();
        }
        m.insert(sql.to_string(), c.clone());
        c
    }

    pub fn metrics(&self) -> String {
        let mut s = self.counters.render("pressagio_gate");
        if let Some(l) = self.remote.get() {
            // `gate` role: the Sequencer's state is at the Sequencer.
            s.push_str(&format!("pressagio_gate_epoch {}\n", self.epoch().0));
            s.push_str(&format!(
                "pressagio_gate_linked {}\n",
                (l.gate_id.load(Ordering::Acquire) != 0) as u8
            ));
            return s;
        }
        s.push_str(&format!(
            "pressagio_gate_pending {}\n",
            self.pending_count()
        ));
        s.push_str(&format!("pressagio_gate_epoch {}\n", self.epoch().0));
        let catalog = self.catalog();
        s.push_str(&format!("pressagio_gate_catalog {catalog}\n"));
        // 1: the class map was loaded at the current catalog (no tracking change is waiting
        // for the next load, which would install a new map with a catalog bump).
        s.push_str(&format!(
            "pressagio_gate_class_map_current {}\n",
            (self.class_map_catalog.load(Ordering::Acquire) == catalog) as u8
        ));
        for (i, l) in self.class_leads().iter().enumerate() {
            s.push_str(&format!("pressagio_gate_class_lead{{class=\"{i}\"}} {l}\n"));
            s.push_str(&format!(
                "pressagio_gate_class_lead_floor{{class=\"{i}\"}} {}\npressagio_gate_class_lead_bound{{class=\"{i}\"}} {}\n",
                self.lead_floor[i].load(Ordering::Relaxed),
                self.lead_bound[i].load(Ordering::Relaxed)
            ));
        }
        for q in [0.5, 0.99, 0.999] {
            if let Some(e) = self.eps_quantile(q) {
                s.push_str(&format!("pressagio_gate_eps_ns{{quantile=\"{q}\"}} {e}\n"));
            }
        }
        let st = self.seq_stats();
        s.push_str(&format!(
            "pressagio_gate_exceptions {}\npressagio_gate_exception_renewals {}\npressagio_gate_exceptions_resolved {}\npressagio_gate_excepted_pending {}\n",
            st.exceptions, st.exception_renewals, st.exceptions_resolved, st.excepted_pending
        ));
        s
    }
}

/// Tuning rounds (seconds) without a cached read after which a tuned class's lead drops to 0.
const IDLE_ROUNDS: u64 = 30;

/// A random 64-bit value (stream identity; not security sensitive).
fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.write_u32(std::process::id());
    h.finish() | 1
}

/// The lead `L'` in `0..=lead_max` minimizing `writes · L'·τ + Σ reads · penalty(slack + L' −
/// cur)`, from a slack histogram measured at lead `cur` (`closed_c` moves one for one with the
/// lead). A read short by `x` ticks waits `x` heartbeats if that is cheaper than a miss, else it
/// goes to the database (the serve rule's wait-or-go). Ties go to the smaller lead.
pub fn cheapest_lead(h: &[u64], cur: u64, writes: u64, tau: u64, miss: u64, lead_max: u64) -> u64 {
    let cost = |l: u64| -> u128 {
        let shift = l as i64 - cur as i64;
        let mut c = writes as u128 * l as u128 * tau as u128;
        for (i, &n) in h.iter().enumerate() {
            let x = i as i64 - pressagio_proto::SLACK_RANGE + shift;
            if n > 0 && x < 0 {
                c += n as u128 * ((-x) as u64 * tau).min(miss) as u128;
            }
        }
        c
    };
    (0..=lead_max).min_by_key(|&l| (cost(l), l)).unwrap_or(cur)
}

/// The slack below which a fraction `q` of the samples lie (lower tail).
pub fn slack_quantile(h: &[u64], q: f64) -> Option<i64> {
    let n: u64 = h.iter().sum();
    if n == 0 {
        return None;
    }
    let want = ((n as f64) * q).ceil().max(1.0) as u64;
    let mut cum = 0;
    for (i, c) in h.iter().enumerate() {
        cum += c;
        if cum >= want {
            return Some(i as i64 - pressagio_proto::SLACK_RANGE);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cheapest_lead_weighs_writes_against_reads() {
        let tau = 250_000;
        let miss = 1_250_000; // 5 ticks
        // Measured at L = 8: every read 3 ticks short.
        let mut h = vec![0; pressagio_proto::SLACK_BUCKETS];
        h[pressagio_proto::slack_bucket(-3)] = 1000;
        // No writes: cover every read.
        assert_eq!(cheapest_lead(&h, 8, 0, tau, miss, 64), 11);
        // As many writes as reads: a tick of lead costs a write what it saves a read; the
        // smaller lead wins ties.
        assert_eq!(cheapest_lead(&h, 8, 1000, tau, miss, 64), 0);
        // Few writes: still cover the reads.
        assert_eq!(cheapest_lead(&h, 8, 10, tau, miss, 64), 11);
        // A rare late read is not worth a higher lead for every write.
        h[pressagio_proto::slack_bucket(-3)] = 0;
        h[pressagio_proto::slack_bucket(2)] = 990;
        h[pressagio_proto::slack_bucket(-40)] = 10;
        let l = cheapest_lead(&h, 8, 100, tau, miss, 64);
        assert!(l <= 8, "{l}");
    }

    #[test]
    fn slack_quantile_is_the_lower_tail() {
        let mut h = vec![0; pressagio_proto::SLACK_BUCKETS];
        h[pressagio_proto::slack_bucket(-2)] = 1;
        h[pressagio_proto::slack_bucket(5)] = 9_999;
        // p0.01 % is the single -2 sample; p0.1 % is already 5.
        assert_eq!(slack_quantile(&h, 0.0001), Some(-2));
        assert_eq!(slack_quantile(&h, 0.001), Some(5));
    }
}
