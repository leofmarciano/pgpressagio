//! Edge state shared by all sessions: protocol state, the subscription to the Sequencer
//! stream, the `ANALYZE` client and the result cache.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pressagio_core::clock::{Clock, OsClock};
use pressagio_core::edge::{
    Certify, DraftDecision, Edge, EdgeConfig, Entry, FillTicket, ServeDecision,
};
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::{ExactTouch, TouchTable};
use pressagio_core::types::{ClassSet, Epoch};
use pressagio_proto::{Msg, PROTOCOL_VERSION, Relation};
use pressagio_proxy::Counters;
use pressagio_proxy::stream::{encoded, read_msg};
use pressagio_sql::Class;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use crate::config::{Config, EdgeMode};

/// The touch table of the core: in memory (standalone Edge) or the node agent's shared one.
pub enum Touch {
    Exact(ExactTouch),
    Shm(pressagio_shm::ShmTouch),
}

impl TouchTable for Touch {
    fn bump(&mut self, x: Token, k: pressagio_core::types::Tick) {
        match self {
            Touch::Exact(t) => t.bump(x, k),
            Touch::Shm(t) => t.bump(x, k),
        }
    }
    fn get(&self, x: Token) -> pressagio_core::types::Tick {
        match self {
            Touch::Exact(t) => t.get(x),
            Touch::Shm(t) => t.get(x),
        }
    }
    fn clear(&mut self) {
        match self {
            Touch::Exact(t) => t.clear(),
            Touch::Shm(t) => t.clear(),
        }
    }
    // The two-tick check needs the two largest ticks: the exact table keeps them; the shared
    // sketch keeps the maximum only (the default disables the two-tick check there).
    fn top2(&self, x: Token) -> (pressagio_core::types::Tick, pressagio_core::types::Tick) {
        match self {
            Touch::Exact(t) => t.top2(x),
            Touch::Shm(t) => t.top2(x),
        }
    }
    fn block(&mut self, x: Token, b: pressagio_core::types::Tick) {
        match self {
            Touch::Exact(t) => t.block(x, b),
            Touch::Shm(t) => t.block(x, b),
        }
    }
}

pub const COUNTERS: &[&str] = &[
    "sessions",
    "groups",
    "hits",
    "miss_cold",
    "miss_touched",
    "miss_context",
    "miss_fenced",
    "miss_wait_timeout",
    "miss_wait_skipped",
    "waits",
    "waited_hits",
    "refresh_indexed",
    "fill_not_replayable",
    "refresh_scheduled",
    "refresh_ready",
    "refreshes",
    "refresh_rejected",
    "refresh_dropped",
    "fills",
    "miss_coalesced",
    "miss_queued",
    "fill_rejected",
    "fill_rejected_no_ticket",
    "fill_rejected_catalog",
    "fill_rejected_error",
    "fill_rejected_reply",
    "fill_rejected_types",
    "fill_rejected_types_unknown",
    "fill_rejected_too_large",
    "fill_rejected_classes",
    "fill_rejected_ticket_stale",
    "not_cacheable",
    "forwarded",
    "lazy_begin",
    "lazy_end_local",
    "lazy_opened",
    "analyze_requests",
    "analyze_by_shape",
    "analyze_shape_failed",
    "probes",
    "opaque_sessions",
    "resyncs",
    "upstream_other_stream",
    "upstream_joins",
    "duplicate_frames",
    "merge_gaps",
    "frames",
    "pings",
    "wall_fenced",
    "chaos_dropped_frames",
    "drafts",
    "draft_verify_ok",
    "draft_verify_fail",
    "draft_broken",
    "certify_requests",
    "certify_ok",
    "certify_fail",
    "backpack_opened",
    "backpack_imported",
    "backpack_rejected",
    "backpack_sealed",
    "backpack_items",
    "backpack_hits",
    "draft_reads",
    "forbidden",
    "paused_segments",
    "replication_sessions",
    "result_type_checks",
    "result_type_changed",
    "miss_result_type",
    "lone_sync_local",
];

/// `true` with probability `ppm / 1e6` (chaos testing; no RNG dependency).
#[cfg(feature = "chaos")]
fn chaos_roll(ppm: u64) -> bool {
    use std::sync::atomic::AtomicU64 as A;
    static STATE: A = A::new(0x9e37_79b9_7f4a_7c15);
    let mut x = STATE.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    x % 1_000_000 < ppm
}

/// In-memory maps keyed by client-controlled text: a fast hash with a per-process random seed.
type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

/// `(catalog version when asked, ANALYZE answer)`.
type AnalysisMemo = (u64, Result<Arc<Vec<Relation>>, String>);

/// One `ANALYZE` in flight: its answer, set once.
type AnalysisFlight = tokio::sync::OnceCell<Result<Arc<Vec<Relation>>, String>>;

/// Where the answer to a pending `ANALYZE` goes.
type AnalysisReply = oneshot::Sender<Result<Vec<Relation>, String>>;

/// A cached result: the exact response bytes (without `ReadyForQuery`) and its entry.
pub struct Cached {
    pub entry: Entry,
    pub bytes: Bytes,
    /// Measured cost of the fill (ns of the local clock; for backpack selection and the
    /// wait-or-go budget).
    pub fill_ns: u64,
    /// Came from a backpack.
    pub imported: bool,
    /// Reads served from this entry (refresh-ahead: only entries with recent hits are
    /// refreshed).
    pub hits: std::sync::atomic::AtomicU32,
    /// How to fill it again (refresh-ahead); `None`: not refreshable.
    pub replay: Option<Arc<crate::refresh::Replay>>,
    /// The row description of the answer (the one its result types were checked against;
    /// `None`: unknown, e.g. an imported reply without `RowDescription`). A hit on a prepared
    /// statement whose own result type differs is not served (docs/DESIGN-DECISIONS.md,
    /// "Result type of a statement the Edge re-creates").
    pub row_desc: Option<Bytes>,
}

/// Per-session statistics for backpack selection: `requests` sealed so far and,
/// per key, how many of them used it.
#[derive(Default)]
pub struct SidStats {
    pub requests: u64,
    pub keys: HashMap<[u8; 32], u64>,
}

/// Bounds of the per-session statistics.
const MAX_SIDS: usize = 100_000;
const MAX_KEYS_PER_SID: usize = 256;

#[derive(Clone)]
struct Weighter;

impl quick_cache::Weighter<[u8; 32], Arc<Cached>> for Weighter {
    fn weight(&self, _k: &[u8; 32], v: &Arc<Cached>) -> u64 {
        (v.bytes.len() + 32 * v.entry.tokens.len() + 128) as u64
    }
}

pub struct EdgeState {
    pub cfg: Config,
    pub debug: bool,
    pub clock: OsClock,
    core: Mutex<Edge<Touch>>,
    /// The bounded wall clock of a far Edge, if configured.
    pub wall: Option<pressagio_proxy::wall::WallSource>,
    /// Node agent: the shared memory it publishes into.
    agent: Option<pressagio_shm::Writer>,
    /// Pod of a node agent: the agent's shared memory (the core above is then unused).
    pod: Option<pressagio_shm::Reader>,
    /// Reads waiting for `closed` to reach their target (a pod polls the agent only while some
    /// wait).
    pub waiting: std::sync::atomic::AtomicUsize,
    /// Notified on every heartbeat (reads waiting for `closed` wait on it).
    pub heartbeat: Notify,
    pub counters: Counters,
    cache: quick_cache::sync::Cache<[u8; 32], Arc<Cached>, Weighter>,
    /// `(catalog when asked, answer)`: an answer is only used while the catalog is unchanged.
    /// By search path, then by query (looked up without building a key).
    analysis: Mutex<FastMap<String, FastMap<String, AnalysisMemo>>>,
    pending_analysis: Mutex<HashMap<u64, AnalysisReply>>,
    /// `ANALYZE` requests in flight, shared by the sessions that need the same answer.
    analysis_flights: Mutex<FastMap<(u64, String, String), Arc<AnalysisFlight>>>,
    next_id: AtomicU64,
    out: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    /// The writers of the live upstreams of the subscription (pings go round robin).
    #[allow(clippy::type_complexity)]
    up_writers: Mutex<Option<watch::Sender<Vec<Option<mpsc::UnboundedSender<Vec<u8>>>>>>>,
    memo: Mutex<FastMap<String, Arc<Vec<Class>>>>,
    cacheable_memo: Mutex<FastMap<String, Option<Arc<pressagio_sql::CacheableQuery>>>>,
    /// Single flight: keys being filled; followers wait for the leader's fill.
    inflight: Mutex<HashMap<[u8; 32], watch::Receiver<()>>>,
    /// Miss limiter: concurrent fills.
    misses: Arc<Semaphore>,
    /// Refresh-ahead: hot entries by token, scheduled and ready refreshes.
    refresh: Mutex<crate::refresh::Refresh>,
    /// Notified when refreshes become ready (idle sessions wait on it).
    pub refresh_notify: Notify,
    /// Ready refreshes (mirror of the queue length, read without the lock) and refreshes
    /// running now.
    refresh_ready: std::sync::atomic::AtomicUsize,
    refresh_running: std::sync::atomic::AtomicUsize,
    /// Online estimate of what a miss costs (EWMA of fill latencies, ns; 0 = no sample yet).
    /// Wait-or-go (docs/DESIGN-DECISIONS.md, "Wait-or-go"): a read never waits for `closed` longer than this.
    miss_cost: AtomicU64,
    /// Slack `closed_c − target` per lead class of the reads checked since the last report:
    /// `slack[class][bucket]`.
    slack: Vec<Vec<AtomicU64>>,
    /// Remote certifier for drafts.
    pub certifier: Option<Arc<crate::certify::Certifiers>>,
    /// Backpack keys; `None` = backpack off.
    pub keyring: Option<pressagio_backpack::Keyring>,
    sids: Mutex<HashMap<String, SidStats>>,
    /// Quorum of announcers: one state per lane id (each subscribes to its announcer and keeps
    /// its own `touch`, marks and time bound), set once the lane is known (configured, or
    /// learned from a configuration a lane announced); empty without a quorum of announcers.
    /// This state's own core is then unused: fills take a ticket in every lane and reads decide
    /// by quorum (`crate::quorum`).
    pub lanes: Vec<std::sync::OnceLock<Arc<EdgeState>>>,
    pub(crate) lane_spawned: Mutex<Vec<bool>>,
    /// On the Edge: every configuration a lane announced, by version.
    pub(crate) configs:
        Mutex<std::collections::BTreeMap<u64, pressagio_core::quorum::ConfigNotice>>,
    /// On a lane's state: the Edge it belongs to, its id, and what it announced.
    pub(crate) parent: std::sync::OnceLock<std::sync::Weak<EdgeState>>,
    lane_id: AtomicU64,
    pub(crate) notices: Mutex<crate::quorum::LaneNotices>,
}

/// Role of a session in the single flight of a key.
pub enum Flight {
    /// Fill; dropping the guard wakes the followers.
    Leader(FlightGuard),
    /// Another session is filling the key: wait for it, then look again.
    Follower(watch::Receiver<()>),
}

pub struct FlightGuard {
    st: Arc<EdgeState>,
    key: [u8; 32],
    _done: watch::Sender<()>,
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        // Followers see the sender dropped (`changed()` returns) once the entry is gone.
        self.st
            .inflight
            .lock()
            .expect("inflight lock")
            .remove(&self.key);
    }
}

/// A slot of the refresh limiter.
pub struct RefreshGuard {
    st: Arc<EdgeState>,
}

impl Drop for RefreshGuard {
    fn drop(&mut self) {
        self.st.refresh_running.fetch_sub(1, Ordering::AcqRel);
    }
}

impl EdgeState {
    fn set_upstream_writers(&self, w: watch::Sender<Vec<Option<mpsc::UnboundedSender<Vec<u8>>>>>) {
        *self.up_writers.lock().expect("up writers") = Some(w);
    }

    fn publish_upstream_writers(&self, outs: &[Option<mpsc::UnboundedSender<Vec<u8>>>]) {
        if let Some(w) = self.up_writers.lock().expect("up writers").as_ref() {
            w.send_replace(outs.to_vec());
        }
    }

    pub fn new(cfg: Config) -> Arc<EdgeState> {
        let core = Edge::new(
            EdgeConfig {
                tau: 1_000_000,
                time: TimeConfig {
                    rho_num: cfg.rho_ppm,
                    rho_den: 1_000_000,
                    p_max: cfg.p_max.as_nanos() as u64,
                    boot_jump_max: 5_000_000,
                },
            },
            Touch::Exact(ExactTouch::new()),
        );
        let time = *core.time().config();
        let (mut core, mut agent, mut pod) = (core, None, None);
        match cfg.mode {
            EdgeMode::Standalone => {}
            EdgeMode::Agent => {
                let w = pressagio_shm::Writer::create(
                    &cfg.shm_path,
                    1 << cfg.shm_slots_log2,
                    cfg.shm_hashes,
                    1_000_000,
                    time,
                )
                .expect("create the agent's shared memory");
                core = Edge::new(
                    EdgeConfig {
                        tau: 1_000_000,
                        time,
                    },
                    Touch::Shm(w.touch()),
                );
                agent = Some(w);
            }
            EdgeMode::Pod => {
                pod = Some(
                    pressagio_shm::Reader::open(&cfg.shm_path)
                        .expect("open the node agent's shared memory"),
                );
            }
        }
        let cap = cfg.cache_bytes;
        let cfg_max_misses = cfg.max_misses;
        let certifier = cfg
            .certifier
            .as_deref()
            .map(crate::certify::Certifiers::new);
        let keyring = cfg.backpack_keys.as_deref().map(|spec| {
            let ids: Vec<u32> = spec
                .split(',')
                .filter_map(|kv| kv.trim().split(':').next()?.parse().ok())
                .collect();
            let current = cfg
                .backpack_key_id
                .or_else(|| ids.iter().copied().max())
                .expect("PRESSAGIO_BACKPACK_KEYS: no key");
            pressagio_backpack::Keyring::parse(spec, current)
                .unwrap_or_else(|e| panic!("PRESSAGIO_BACKPACK_KEYS: {e}"))
        });
        let mut lanes = Vec::new();
        if cfg.quorum {
            assert!(
                cfg.mode == EdgeMode::Standalone,
                "PRESSAGIO_ANNOUNCERS=quorum: standalone Edges only"
            );
            let streams: Vec<&str> = cfg
                .stream
                .split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            assert!(
                streams.len() >= 3
                    && streams.len() % 2 == 1
                    && streams.len() <= pressagio_core::quorum::MAX_LANES,
                "PRESSAGIO_ANNOUNCERS=quorum: PRESSAGIO_STREAM needs an odd number (>= 3) of \
                 lanes separated by ';'"
            );
            lanes = (0..pressagio_core::quorum::MAX_LANES)
                .map(|_| std::sync::OnceLock::new())
                .collect();
            for (i, s) in streams.into_iter().enumerate() {
                let mut c = cfg.clone();
                c.quorum = false;
                c.stream = s.to_string();
                c.cache_bytes = 1 << 16;
                // Each lane keeps its own certifier-free view; drafts and backpacks are the
                // Edge's (quorum rules over the lanes).
                c.certifier = None;
                c.certify_listen = None;
                c.backpack_keys = None;
                let _ = lanes[i].set(EdgeState::new(c));
            }
        }
        let n_lanes = lanes.len();
        let wall = pressagio_proxy::wall::from_env();
        assert!(
            wall.is_some() || cfg.time_source == crate::config::TimeSource::Ping,
            "PRESSAGIO_TIME_SOURCE=wall|both needs PRESSAGIO_WALL_CLOCK"
        );
        Arc::new(EdgeState {
            wall,
            debug: pressagio_proxy::env::debug(),
            cfg,
            clock: OsClock,
            core: Mutex::new(core),
            agent,
            pod,
            waiting: std::sync::atomic::AtomicUsize::new(0),
            heartbeat: Notify::new(),
            counters: Counters::new(COUNTERS),
            cache: quick_cache::sync::Cache::with_weighter(100_000, cap, Weighter),
            analysis: Mutex::new(FastMap::default()),
            pending_analysis: Mutex::new(HashMap::new()),
            analysis_flights: Mutex::new(FastMap::default()),
            next_id: AtomicU64::new(1),
            out: Mutex::new(None),
            up_writers: Mutex::new(None),
            memo: Mutex::new(FastMap::default()),
            cacheable_memo: Mutex::new(FastMap::default()),
            inflight: Mutex::new(HashMap::new()),
            misses: Arc::new(Semaphore::new(cfg_max_misses)),
            miss_cost: AtomicU64::new(0),
            refresh: Mutex::new(crate::refresh::Refresh::default()),
            refresh_notify: Notify::new(),
            refresh_ready: std::sync::atomic::AtomicUsize::new(0),
            refresh_running: std::sync::atomic::AtomicUsize::new(0),
            slack: (0..pressagio_core::MAX_CLASSES)
                .map(|_| {
                    (0..pressagio_proto::SLACK_BUCKETS)
                        .map(|_| AtomicU64::new(0))
                        .collect()
                })
                .collect(),
            certifier,
            keyring,
            sids: Mutex::new(HashMap::new()),
            lanes,
            lane_spawned: Mutex::new(vec![false; n_lanes]),
            configs: Mutex::new(std::collections::BTreeMap::new()),
            parent: std::sync::OnceLock::new(),
            lane_id: AtomicU64::new(0),
            notices: Mutex::new(crate::quorum::LaneNotices::default()),
        })
        .adopt_lanes()
    }

    /// Tie the configured lanes to this Edge.
    fn adopt_lanes(self: Arc<Self>) -> Arc<Self> {
        for i in 0..self.lanes.len() {
            self.adopt_lane(i);
        }
        self
    }

    pub(crate) fn set_lane_id(&self, i: usize) {
        self.lane_id.store(i as u64, Ordering::Relaxed);
    }

    /// Serve decision at a reading taken now, with the target at that same reading (the quorum
    /// rule across a membership change needs both).
    pub(crate) fn check_with_target(
        &self,
        e: &Entry,
    ) -> (ServeDecision, Option<pressagio_core::types::Tick>) {
        let t0 = self.clock.read();
        self.check_at(e, t0)
    }

    /// Serve decision and the target at reading `t0`.
    pub(crate) fn check_at(
        &self,
        e: &Entry,
        t0: pressagio_core::clock::ClockReading,
    ) -> (ServeDecision, Option<pressagio_core::types::Tick>) {
        let c = self.core();
        (c.check_serve(e, t0), c.target(t0).ok())
    }

    /// Draft check with the local clock read now.
    pub fn check_draft(&self, e: &Entry) -> DraftDecision {
        if !self.lanes.is_empty() {
            return self.quorum_check_draft(e);
        }
        let t0 = self.clock.read();
        if let Some(r) = &self.pod {
            return r.check_draft(e, t0);
        }
        self.core().check_draft(e, t0)
    }

    /// "Validate since `c`" at reading `t0` (taken after the request arrived).
    pub fn certify_at(&self, items: &[Entry], t0: pressagio_core::clock::ClockReading) -> Certify {
        if !self.lanes.is_empty() {
            return self.quorum_certify(items, t0);
        }
        if let Some(r) = &self.pod {
            return r.certify(items, t0);
        }
        self.core().certify(items, t0)
    }

    /// Record the end of a request of session `sid` that used `keys`.
    pub fn note_request(&self, sid: &str, keys: &[[u8; 32]]) {
        let mut m = self.sids.lock().expect("sids");
        if m.len() >= MAX_SIDS && !m.contains_key(sid) {
            m.clear();
        }
        let s = m.entry(sid.to_string()).or_default();
        s.requests += 1;
        for k in keys {
            *s.keys.entry(*k).or_default() += 1;
        }
        if s.keys.len() > MAX_KEYS_PER_SID {
            let mut v: Vec<_> = s.keys.iter().map(|(k, n)| (*n, *k)).collect();
            v.sort_unstable();
            for (_, k) in v.iter().take(s.keys.len() - MAX_KEYS_PER_SID) {
                s.keys.remove(k);
            }
        }
    }

    /// `(p_i, key)` for every key of session `sid` (`p_i` = fraction of its requests that
    /// used the key).
    pub fn sid_keys(&self, sid: &str) -> Vec<(f64, [u8; 32])> {
        let m = self.sids.lock().expect("sids");
        let Some(s) = m.get(sid) else {
            return vec![];
        };
        let n = s.requests.max(1) as f64;
        s.keys.iter().map(|(k, u)| (*u as f64 / n, *k)).collect()
    }

    /// The current epoch (for backpacks and validation).
    pub fn epoch(&self) -> Option<Epoch> {
        self.epoch_catalog().map(|(e, _)| e)
    }

    /// Join the single flight of `key`.
    pub fn flight(self: &Arc<Self>, key: [u8; 32]) -> Flight {
        let mut m = self.inflight.lock().expect("inflight lock");
        if let Some(rx) = m.get(&key) {
            return Flight::Follower(rx.clone());
        }
        let (tx, rx) = watch::channel(());
        m.insert(key, rx);
        Flight::Leader(FlightGuard {
            st: self.clone(),
            key,
            _done: tx,
        })
    }

    /// A slot of the miss limiter (waits while `max_misses` fills are running).
    pub async fn miss_permit(&self) -> OwnedSemaphorePermit {
        if let Ok(p) = self.misses.clone().try_acquire_owned() {
            return p;
        }
        self.counters.inc("miss_queued");
        self.misses
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore never closed")
    }

    /// Ping anchors are installed (time source `ping` or `both`).
    fn uses_pings(&self) -> bool {
        self.cfg.time_source != crate::config::TimeSource::Wall
    }

    fn core(&self) -> std::sync::MutexGuard<'_, Edge<Touch>> {
        self.core.lock().expect("edge lock")
    }

    /// Node agent: publish the core's marks and time anchor (after every change).
    fn publish(&self, c: &Edge<Touch>) {
        if let Some(w) = &self.agent {
            w.publish(&pressagio_shm::Published {
                epoch: c.epoch(),
                catalog: c.catalog(),
                generation: c.generation(),
                floor: c.floor(),
                closed: c.closed(),
                class_closed: {
                    let mut cc = [None; pressagio_core::MAX_CLASSES];
                    for (i, v) in c.class_closed().iter().enumerate() {
                        cc[i] = Some(*v);
                    }
                    cc
                },
                applied_through: c.applied_through(),
            });
            w.set_anchor(c.time().best_anchor(self.clock.read()));
        }
    }

    pub fn is_pod(&self) -> bool {
        self.pod.is_some()
    }

    /// A pod: publications of the agent so far (changes at every heartbeat).
    pub fn agent_publications(&self) -> u64 {
        self.pod.as_ref().map_or(0, |r| r.heartbeats())
    }

    pub fn epoch_catalog(&self) -> Option<(Epoch, u64)> {
        if !self.lanes.is_empty() {
            return self.primary_lane().map(|(_, _, cat)| (Epoch(0), cat));
        }
        if let Some(r) = &self.pod {
            return r.epoch_catalog();
        }
        let c = self.core();
        Some((c.epoch()?, c.catalog()?))
    }

    /// Fill ticket; must be taken before the query is sent.
    pub fn begin_fill(&self) -> Option<FillTicket> {
        if !self.lanes.is_empty() {
            return self.quorum_begin_fill();
        }
        if let Some(r) = &self.pod {
            return r.begin_fill();
        }
        self.core().begin_fill()
    }

    pub fn complete_fill(
        &self,
        t: FillTicket,
        tokens: Vec<Token>,
        classes: ClassSet,
    ) -> Option<Entry> {
        if !self.lanes.is_empty() {
            return self.quorum_complete_fill(t, tokens, classes);
        }
        if let Some(r) = &self.pod {
            return r.complete_fill(t, tokens, classes);
        }
        self.core().complete_fill(t, tokens, classes)
    }

    pub fn lookup(&self, key: &[u8; 32]) -> Option<Arc<Cached>> {
        self.cache.get(key)
    }

    pub fn store(&self, key: [u8; 32], v: Cached) {
        self.cache.insert(key, Arc::new(v));
    }

    /// Import a backpack entry unless the cache already holds one at least as recent.
    pub fn import(&self, key: [u8; 32], v: Cached) -> bool {
        if self.cache.get(&key).is_some_and(|c| c.entry.c >= v.entry.c) {
            return false;
        }
        self.cache.insert(key, Arc::new(v));
        true
    }

    /// Record the slack `closed_c − target` a read of an entry of `classes` finds on arrival,
    /// per class (an entry without classes counts as class 0 with the global `closed`).
    pub fn sample_slack(&self, classes: ClassSet) {
        if !self.lanes.is_empty() {
            return;
        }
        let t0 = self.clock.read();
        match &self.pod {
            Some(r) => self.record_slack(classes, |class| r.slack_class(t0, class)),
            None => {
                let c = self.core();
                self.record_slack(classes, |class| core_slack(&c, t0, class));
            }
        }
    }

    /// [`Self::sample_slack`] and [`Self::check`] at one clock reading (taken after the request
    /// arrived), under one acquisition of the core's lock.
    pub fn check_sampled(&self, e: &Entry) -> ServeDecision {
        if !self.lanes.is_empty() {
            return self.quorum_check(e);
        }
        let t0 = self.clock.read();
        if let Some(r) = &self.pod {
            self.record_slack(e.classes, |class| r.slack_class(t0, class));
            return r.check(e, t0);
        }
        let c = self.core();
        self.record_slack(e.classes, |class| core_slack(&c, t0, class));
        c.check_serve(e, t0)
    }

    fn record_slack(&self, classes: ClassSet, slack_of: impl Fn(usize) -> Option<i64>) {
        let classes = if classes.is_empty() {
            ClassSet::single(pressagio_core::ClassId(0))
        } else {
            classes
        };
        for class in classes.iter() {
            if let Some(s) = slack_of(class.0 as usize)
                && let Some(h) = self.slack.get(class.0 as usize)
            {
                h[pressagio_proto::slack_bucket(s)].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// The slack histograms since the last call: `(class, counts)` of every class with samples.
    pub fn take_slack(&self) -> Vec<(u16, Vec<u64>)> {
        self.slack
            .iter()
            .enumerate()
            .filter_map(|(i, h)| {
                let counts: Vec<u64> = h.iter().map(|c| c.swap(0, Ordering::Relaxed)).collect();
                counts.iter().any(|&c| c > 0).then_some((i as u16, counts))
            })
            .collect()
    }

    /// The measured `ε` (round trip of the anchor ping), 0 when unknown (a pod).
    pub fn eps_ns(&self) -> u64 {
        if self.pod.is_some() {
            return 0;
        }
        self.core()
            .time()
            .anchor_rtt(self.clock.read())
            .unwrap_or(0)
    }

    /// Encoded slack reports of the classes with samples (one message per class).
    pub fn slack_reports(&self) -> Vec<Vec<u8>> {
        let eps_ns = self.eps_ns();
        self.take_slack()
            .into_iter()
            .map(|(class, counts)| {
                encoded(&Msg::Slack {
                    class,
                    eps_ns,
                    counts,
                })
            })
            .collect()
    }

    /// Benchmarks only (not used by the binaries): subscribe the core at `epoch`, anchor its time
    /// bound with one ping answered `g_upper` now, and apply `frames` in order.
    #[doc(hidden)]
    pub fn bench_feed(&self, epoch: Epoch, g_upper: u64, frames: &[pressagio_core::frame::Frame]) {
        let now = self.clock.read();
        let mut c = self.core();
        c.subscribe(frames.first().map_or(0, |f| f.seq()), epoch);
        let n = c.time_mut().start_ping(now);
        c.time_mut().on_pong(n, g_upper);
        for f in frames {
            c.on_frame(f, now).expect("bench frames apply in order");
        }
    }

    /// Benchmarks only: the core's generation (entries filled now carry it).
    #[doc(hidden)]
    pub fn bench_generation(&self) -> u64 {
        self.core().generation()
    }

    /// A read was served from `hit`: on its second hit a refreshable entry becomes hot and is
    /// indexed by its tokens (refresh-ahead).
    pub fn note_hit(&self, key: &[u8; 32], hit: &Cached) {
        if hit.replay.is_none() || self.cfg.refresh_max == 0 {
            return;
        }
        if hit.hits.fetch_add(1, Ordering::Relaxed) == 1 {
            self.counters.inc("refresh_indexed");
            self.refresh
                .lock()
                .expect("refresh")
                .index(*key, &hit.entry.tokens);
        }
    }

    /// Refresh-ahead, stream side: an omen was applied.
    fn refresh_on_omen(&self, k: pressagio_core::types::Tick, footprint: &[Token]) {
        if self.cfg.refresh_max == 0 {
            return;
        }
        let mut r = self.refresh.lock().expect("refresh");
        if r.is_empty() {
            return;
        }
        let n = r.on_omen(k, footprint);
        drop(r);
        if n > 0 {
            self.counters.add("refresh_scheduled", n as u64);
        }
    }

    /// Refresh-ahead, stream side: a heartbeat was applied; wake idle sessions when refreshes
    /// became ready.
    fn refresh_on_applied(&self, aw: pressagio_core::types::Tick) {
        if self.cfg.refresh_max == 0 {
            return;
        }
        let mut r = self.refresh.lock().expect("refresh");
        let n = r.on_applied(aw, self.clock.read().raw);
        let ready = r.ready();
        drop(r);
        self.refresh_ready.store(ready, Ordering::Release);
        if n > 0 {
            self.counters.add("refresh_ready", n as u64);
            if self.refresh_running.load(Ordering::Acquire) < self.cfg.refresh_max {
                self.refresh_notify.notify_waiters();
            }
        }
    }

    fn refresh_clear(&self) {
        self.refresh.lock().expect("refresh").clear_pending();
        self.refresh_ready.store(0, Ordering::Release);
    }

    /// Are refreshes ready and is there room for one more?
    pub fn refresh_wanted(&self) -> bool {
        self.refresh_ready.load(Ordering::Acquire) > 0
            && self.refresh_running.load(Ordering::Acquire) < self.cfg.refresh_max
    }

    /// Take a ready refresh `pick` accepts, with a slot of the refresh limiter (released when
    /// the guard drops).
    pub fn take_refresh(
        self: &Arc<Self>,
        pick: impl FnMut(&[u8; 32], pressagio_core::types::Tick) -> crate::refresh::Pick,
    ) -> Option<([u8; 32], pressagio_core::types::Tick, RefreshGuard)> {
        let running = self.refresh_running.fetch_add(1, Ordering::AcqRel);
        let guard = RefreshGuard { st: self.clone() };
        if running >= self.cfg.refresh_max {
            return None;
        }
        let mut r = self.refresh.lock().expect("refresh");
        let before = r.ready();
        let got = r.take(pick);
        let after = r.ready();
        drop(r);
        self.refresh_ready.store(after, Ordering::Release);
        let dropped = before - after - usize::from(got.is_some());
        if dropped > 0 {
            self.counters.add("refresh_dropped", dropped as u64);
        }
        got.map(|(k, d)| (k, d, guard))
    }

    /// Record the latency of a fill (from its ticket to its complete result).
    pub fn note_miss_cost(&self, ns: u64) {
        let ns = ns.max(1);
        let old = self.miss_cost.load(Ordering::Relaxed);
        let new = if old == 0 { ns } else { old - old / 8 + ns / 8 };
        self.miss_cost.store(new.max(1), Ordering::Relaxed);
    }

    /// How long a read of an entry whose fill took `fill_ns` may wait for `closed` before it
    /// goes to the database instead: the estimated cost of a miss (the fleet-wide EWMA, or the
    /// entry's own fill when there is no sample yet), never more than `w_max`.
    pub fn wait_budget(&self, fill_ns: u64) -> Duration {
        let est = match self.miss_cost.load(Ordering::Relaxed) {
            0 => fill_ns,
            n => n,
        };
        if est == 0 {
            return self.cfg.w_max;
        }
        Duration::from_nanos(est).min(self.cfg.w_max)
    }

    /// `τ` of the stream (ns).
    pub fn tau_ns(&self) -> u64 {
        if !self.lanes.is_empty() {
            return self
                .primary_lane()
                .and_then(|(i, _, _)| self.lanes[i].get().cloned())
                .map_or(1_000_000, |l| l.tau_ns());
        }
        if let Some(r) = &self.pod {
            return r.tau();
        }
        self.core().tau()
    }

    /// The local clock (`t0` of a request is read once, after it arrived).
    pub fn now(&self) -> pressagio_core::clock::ClockReading {
        self.clock.read()
    }

    /// [`Self::check_sampled`] at reading `t0`.
    pub fn check_sampled_at(
        &self,
        e: &Entry,
        t0: pressagio_core::clock::ClockReading,
    ) -> ServeDecision {
        if !self.lanes.is_empty() {
            return self.quorum_check_at(e, t0);
        }
        if let Some(r) = &self.pod {
            self.record_slack(e.classes, |class| r.slack_class(t0, class));
            return r.check(e, t0);
        }
        let c = self.core();
        self.record_slack(e.classes, |class| core_slack(&c, t0, class));
        c.check_serve(e, t0)
    }

    /// Serve decision at reading `t0` (taken once, after the request arrived: a read that
    /// waits for `closed` keeps its target: SPEC.md, serve rule).
    pub fn check_t0(&self, e: &Entry, t0: pressagio_core::clock::ClockReading) -> ServeDecision {
        if !self.lanes.is_empty() {
            return self.quorum_check_at(e, t0);
        }
        if let Some(r) = &self.pod {
            return r.check(e, t0);
        }
        self.core().check_serve(e, t0)
    }

    /// Serve decision, with the local clock read now (after the request arrived).
    pub fn check(&self, e: &Entry) -> ServeDecision {
        if !self.lanes.is_empty() {
            return self.quorum_check(e);
        }
        let t0 = self.clock.read();
        if let Some(r) = &self.pod {
            return r.check(e, t0);
        }
        self.core().check_serve(e, t0)
    }

    pub fn classify(&self, sql: &str) -> Arc<Vec<Class>> {
        if let Some(c) = self.memo.lock().expect("memo").get(sql) {
            return c.clone();
        }
        let c = Arc::new(pressagio_sql::classify(sql));
        let mut m = self.memo.lock().expect("memo");
        if m.len() > 50_000 {
            m.clear();
        }
        m.insert(sql.to_string(), c.clone());
        c
    }

    pub fn cacheable(&self, sql: &str) -> Option<Arc<pressagio_sql::CacheableQuery>> {
        if let Some(c) = self.cacheable_memo.lock().expect("memo").get(sql) {
            return c.clone();
        }
        let c = pressagio_sql::recognize(sql).map(Arc::new);
        let mut m = self.cacheable_memo.lock().expect("memo");
        if m.len() > 50_000 {
            m.clear();
        }
        m.insert(sql.to_string(), c.clone());
        c
    }

    /// `ANALYZE` of a cacheable query: through its literal shape
    /// ([`pressagio_sql::literal_shape`]) when it has constants, so that statements that differ
    /// only in their literal values (the simple protocol) share one analysis, exactly as the
    /// executions of a prepared statement share the analysis of its `$n` text. The shape must
    /// name the same tables; a shape the Gate cannot analyze (an untyped parameter, say) falls
    /// back to the statement itself.
    pub async fn analyze(
        &self,
        sql: &str,
        search_path: &str,
    ) -> Result<Arc<Vec<Relation>>, String> {
        if let Some(shape) = pressagio_sql::literal_shape(sql)
            && let (Some(s), Some(q)) = (self.cacheable(&shape), self.cacheable(sql))
            && s.tables == q.tables
        {
            match self.analyze_exact(&shape, search_path).await {
                Ok(r) => {
                    self.counters.inc("analyze_by_shape");
                    return Ok(r);
                }
                Err(_) => self.counters.inc("analyze_shape_failed"),
            }
        }
        self.analyze_exact(sql, search_path).await
    }

    /// `ANALYZE` of exactly `sql`, memoized per (query, search_path); a result is only used
    /// while its catalog is current.
    async fn analyze_exact(
        &self,
        sql: &str,
        search_path: &str,
    ) -> Result<Arc<Vec<Relation>>, String> {
        if !self.lanes.is_empty() {
            let Some((i, _, _)) = self.primary_lane() else {
                return Err("not subscribed".into());
            };
            let lane = self.lanes[i].get().cloned().ok_or("not subscribed")?;
            let mut rels = (*Box::pin(lane.analyze(sql, search_path)).await?).clone();
            for r in &mut rels {
                r.catalog = ((i as u64 + 1) << 48) | (r.catalog & ((1 << 48) - 1));
            }
            return Ok(Arc::new(rels));
        }
        let Some((_, asked_at)) = self.epoch_catalog() else {
            return Err("not subscribed".into());
        };
        if let Some((at, r)) = self
            .analysis
            .lock()
            .expect("analysis")
            .get(search_path)
            .and_then(|m| m.get(sql))
            && *at == asked_at
        {
            return r.clone();
        }
        // One request per (catalog, search path, query) at a time: the sessions that miss the
        // same statement together wait for the first one's answer instead of queueing as many
        // analyses at the Gate.
        let key = (asked_at, search_path.to_string(), sql.to_string());
        let flight = self
            .analysis_flights
            .lock()
            .expect("flights")
            .entry(key.clone())
            .or_default()
            .clone();
        let r = flight
            .get_or_init(|| self.request_analysis(sql, search_path, asked_at))
            .await
            .clone();
        let mut flights = self.analysis_flights.lock().expect("flights");
        if flights.get(&key).is_some_and(|f| Arc::ptr_eq(f, &flight)) {
            flights.remove(&key);
        }
        r
    }

    /// Send one `ANALYZE` to the Gate and remember its answer (transport failures excepted).
    async fn request_analysis(
        &self,
        sql: &str,
        search_path: &str,
        asked_at: u64,
    ) -> Result<Arc<Vec<Relation>>, String> {
        self.counters.inc("analyze_requests");
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending_analysis
            .lock()
            .expect("pending")
            .insert(id, tx);
        let b = encoded(&Msg::Analyze {
            id,
            sql: sql.to_string(),
            param_types: vec![],
            search_path: search_path.to_string(),
        });
        let sent = self
            .out
            .lock()
            .expect("out")
            .as_ref()
            .is_some_and(|o| o.send(b).is_ok());
        if !sent {
            self.pending_analysis.lock().expect("pending").remove(&id);
            return Err("not subscribed".into());
        }
        let r = match tokio::time::timeout(Duration::from_secs(2), rx).await {
            Ok(Ok(r)) => r.map(Arc::new),
            _ => {
                // Transport failures are not remembered.
                self.pending_analysis.lock().expect("pending").remove(&id);
                return Err("analyze timed out".into());
            }
        };
        let mut m = self.analysis.lock().expect("analysis");
        if m.values().map(FastMap::len).sum::<usize>() > 10_000 {
            m.clear();
        }
        m.entry(search_path.to_string())
            .or_default()
            .insert(sql.to_string(), (asked_at, r.clone()));
        r
    }

    pub fn metrics(&self) -> String {
        let mut s = self.counters.render("pressagio_edge");
        let c = self.core();
        s.push_str(&format!(
            "pressagio_edge_fill_cost_ns {}\npressagio_edge_subscribed {}\npressagio_edge_epoch {}\npressagio_edge_catalog {}\npressagio_edge_closed {}\npressagio_edge_applied_through {}\npressagio_edge_floor {}\npressagio_edge_cache_entries {}\npressagio_edge_cache_bytes {}\n",
            self.miss_cost.load(Ordering::Relaxed),
            if self.is_pod() {
                self.epoch_catalog().is_some() as u8
            } else {
                c.subscribed() as u8
            },
            c.epoch().map_or(0, |e| e.0),
            c.catalog().unwrap_or(0),
            c.closed().map_or(0, |t| t.0),
            c.applied_through().map_or(0, |t| t.0),
            c.floor().map_or(0, |t| t.0),
            self.cache.len(),
            self.cache.weight(),
        ));
        for (i, l) in self.lane_states() {
            for line in l.metrics().lines() {
                if let Some(rest) = line.strip_prefix("pressagio_edge_") {
                    s.push_str(&format!("pressagio_edge_lane{i}_{rest}\n"));
                }
            }
        }
        s
    }
}

/// Keep the subscription alive: connect, subscribe, apply frames, ping; on any gap, clock
/// violation or disconnection reset everything and resubscribe.
/// `closed_c − target` of class `class` (the global `closed` past the stream's classes) at `t0`.
fn core_slack(
    c: &Edge<Touch>,
    t0: pressagio_core::clock::ClockReading,
    class: usize,
) -> Option<i64> {
    match (
        c.target(t0),
        c.class_closed().get(class).copied().or(c.closed()),
    ) {
        (Ok(target), Some(closed)) => Some(closed.0 as i64 - target.0 as i64),
        _ => None,
    }
}

pub async fn subscription(st: Arc<EdgeState>) {
    if !st.lanes.is_empty() {
        // One subscription per lane; their heartbeats wake the reads waiting here.
        // Lanes learned later (from an announced configuration) are started when learned.
        for i in 0..st.lanes.len() {
            st.spawn_lane(i);
        }
        return std::future::pending().await;
    }
    subscription_one(st).await
}

/// One lane's subscription.
pub(crate) async fn subscription_lane(st: Arc<EdgeState>) {
    subscription_one(st).await
}

/// One stream (the Sequencer's, or one lane's).
async fn subscription_one(st: Arc<EdgeState>) {
    let mut backoff = Duration::from_millis(10);
    loop {
        let r = subscribe_once(&st).await;
        {
            let mut c = st.core();
            c.reset();
            c.time_mut().clear();
            st.publish(&c);
        }
        st.refresh_clear();
        // A lane counts again once it announced its configuration.
        st.forget_lane_notices();
        *st.out.lock().expect("out") = None;
        st.counters.inc("resyncs");
        if pressagio_proxy::env::debug() {
            eprintln!("pressagio-edge: resubscribing after: {r:?}");
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
        if r.is_ok() {
            backoff = Duration::from_millis(10);
        }
    }
}

/// What an upstream connection tells the merger.
enum Up {
    Joined {
        idx: usize,
        welcome: (Epoch, u64, u64, u64),
        out: mpsc::UnboundedSender<Vec<u8>>,
    },
    Msg(usize, Msg),
    Left(usize),
}

/// One upstream (Sequencer or Relay): connect, `HELLO`, then report everything to the merger;
/// reconnect after a loss (it rejoins the merge if it still carries the same stream).
async fn upstream(addr: String, idx: usize, tx: mpsc::UnboundedSender<Up>) {
    loop {
        let r = async {
            let sock = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(&addr))
                .await
                .map_err(|_| pressagio_proxy::io_err("connect timeout"))??;
            sock.set_nodelay(true)?;
            let (mut r, mut w) = sock.into_split();
            let hello = encoded(&Msg::Hello {
                version: PROTOCOL_VERSION,
            });
            w.write_all(&hello).await?;
            let mut buf = bytes::BytesMut::new();
            let Msg::Welcome {
                epoch,
                next_seq,
                tau,
                stream_id,
                ..
            } = read_msg(&mut r, &mut buf).await?
            else {
                return Err(pressagio_proxy::io_err("expected welcome"));
            };
            let (otx, mut orx) = mpsc::unbounded_channel::<Vec<u8>>();
            let writer = tokio::spawn(async move {
                while let Some(b) = orx.recv().await {
                    if w.write_all(&b).await.is_err() {
                        return;
                    }
                }
            });
            if tx
                .send(Up::Joined {
                    idx,
                    welcome: (epoch, next_seq, tau, stream_id),
                    out: otx,
                })
                .is_err()
            {
                writer.abort();
                return Ok(());
            }
            let res = loop {
                match read_msg(&mut r, &mut buf).await {
                    Ok(m) => {
                        if tx.send(Up::Msg(idx, m)).is_err() {
                            break Ok(());
                        }
                    }
                    Err(e) => break Err(e),
                }
            };
            writer.abort();
            res
        }
        .await;
        if tx.send(Up::Left(idx)).is_err() {
            return;
        }
        let _ = r;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Most frames an upstream may run ahead of the merged position.
const MERGE_AHEAD: usize = 1 << 16;

/// One subscription: frames from every upstream of `PRESSAGIO_STREAM` (comma separated: the
/// Sequencer, or one or two Relays) merged by sequence number. All upstreams of a
/// subscription carry the same stream (`stream_id` of the first `WELCOME`); each upstream is
/// gapless (a Relay cuts its subscribers rather than skip), so a frame missing in the merge
/// is a gap only when no live upstream can still deliver it (then reset).
async fn subscribe_once(st: &Arc<EdgeState>) -> std::io::Result<()> {
    let addrs: Vec<String> = st
        .cfg
        .stream
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    let (tx, mut rx) = mpsc::unbounded_channel::<Up>();
    let tasks: Vec<_> = addrs
        .iter()
        .enumerate()
        .map(|(i, a)| tokio::spawn(upstream(a.clone(), i, tx.clone())))
        .collect();
    drop(tx);
    let res = merge(st, &mut rx, addrs.len()).await;
    for t in tasks {
        t.abort();
    }
    *st.out.lock().expect("out") = None;
    res
}

async fn merge(
    st: &Arc<EdgeState>,
    rx: &mut mpsc::UnboundedReceiver<Up>,
    n: usize,
) -> std::io::Result<()> {
    let err = pressagio_proxy::io_err;
    // Per upstream: its writer and the sequence number of the next frame it will deliver.
    let mut outs: Vec<Option<mpsc::UnboundedSender<Vec<u8>>>> = vec![None; n];
    let mut pos: Vec<u64> = vec![0; n];
    let mut stream: Option<u64> = None;
    let mut expected = 0u64;
    let mut ahead: std::collections::BTreeMap<u64, pressagio_core::frame::Frame> =
        Default::default();
    // The first upstream to join fixes the stream and the position.
    let mut background: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    let res = async {
        loop {
            let Some(u) = rx.recv().await else {
                return Err(err("no upstream"));
            };
            match u {
                Up::Joined { idx, welcome, out } => {
                    let (epoch, next_seq, tau, stream_id) = welcome;
                    match stream {
                        None => {
                            stream = Some(stream_id);
                            expected = next_seq;
                            {
                                let mut c = st.core();
                                c.set_tau(tau);
                                c.subscribe(next_seq, epoch);
                                if let Some(w) = &st.agent {
                                    w.set_tau(tau);
                                }
                                st.publish(&c);
                            }
                            // Pings round robin over the upstreams, slack reports and
                            // ANALYZE through the first live one: `st.out` is a fan-in.
                            let (ftx, mut frx) = mpsc::unbounded_channel::<Vec<u8>>();
                            *st.out.lock().expect("out") = Some(ftx.clone());
                            let (wtx, wrx) = watch::channel::<
                                Vec<Option<mpsc::UnboundedSender<Vec<u8>>>>,
                            >(Vec::new());
                            st.set_upstream_writers(wtx);
                            let wrx2 = wrx.clone();
                            background.push(tokio::spawn(async move {
                                while let Some(b) = frx.recv().await {
                                    let ws = wrx2.borrow().clone();
                                    if let Some(w) = ws.iter().flatten().next() {
                                        let _ = w.send(b);
                                    }
                                }
                            }));
                            let st3 = st.clone();
                            let tx3 = ftx.clone();
                            background.push(tokio::spawn(async move {
                                loop {
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    for b in st3.slack_reports() {
                                        if tx3.send(b).is_err() {
                                            return;
                                        }
                                    }
                                }
                            }));
                            let st2 = st.clone();
                            background.push(tokio::spawn(async move {
                                if !st2.uses_pings() {
                                    return; // Wall clock only (a far Edge): no pings.
                                }
                                let mut turn = 0usize;
                                loop {
                                    let ws: Vec<_> =
                                        wrx.borrow().iter().flatten().cloned().collect();
                                    if !ws.is_empty() {
                                        let w = &ws[turn % ws.len()];
                                        turn += 1;
                                        let nonce = {
                                            let mut c = st2.core();
                                            let s = st2.clock.read();
                                            c.time_mut().start_ping(s)
                                        };
                                        let b = encoded(&Msg::Ping { nonce });
                                        st2.counters.inc("pings");
                                        let _ = w.send(b);
                                    }
                                    tokio::time::sleep(st2.cfg.ping_interval).await;
                                }
                            }));
                        }
                        Some(s) if s != stream_id => {
                            // Another stream (the upstream follows another Sequencer): not
                            // mergeable; this subscription keeps its stream.
                            st.counters.inc("upstream_other_stream");
                            continue;
                        }
                        Some(_) => {}
                    }
                    pos[idx] = next_seq;
                    outs[idx] = Some(out);
                    st.publish_upstream_writers(&outs);
                    st.counters.inc("upstream_joins");
                }
                Up::Left(idx) => {
                    outs[idx] = None;
                    st.publish_upstream_writers(&outs);
                    if stream.is_some() && outs.iter().all(Option::is_none) {
                        return Err(err("every upstream is gone"));
                    }
                }
                Up::Msg(idx, m) => {
                    if outs[idx].is_none() {
                        continue; // an upstream of another stream
                    }
                    match m {
                        Msg::Frame(f) => {
                            let seq = f.seq();
                            if seq != pos[idx] {
                                return Err(err("upstream not gapless"));
                            }
                            pos[idx] = seq + 1;
                            // Chaos testing only: lose this copy of the frame.
                            #[cfg(feature = "chaos")]
                            let dropped =
                                st.cfg.chaos_drop_ppm > 0 && chaos_roll(st.cfg.chaos_drop_ppm);
                            #[cfg(not(feature = "chaos"))]
                            let dropped = false;
                            if dropped {
                                st.counters.inc("chaos_dropped_frames");
                                // This upstream can no longer deliver it.
                            } else if seq == expected {
                                apply(st, &f)?;
                                expected += 1;
                                while let Some(f) = ahead.remove(&expected) {
                                    apply(st, &f)?;
                                    expected += 1;
                                }
                            } else if seq > expected {
                                if ahead.len() >= MERGE_AHEAD {
                                    return Err(err("merge window exceeded"));
                                }
                                ahead.entry(seq).or_insert(f);
                            } else {
                                st.counters.inc("duplicate_frames");
                            }
                            // `expected` is lost when no live upstream can still deliver it
                            // (each one is past it, or dropped its copy): a gap, so reset.
                            let missing = outs
                                .iter()
                                .zip(&pos)
                                .filter(|(o, _)| o.is_some())
                                .all(|(_, p)| *p > expected);
                            if missing && !ahead.is_empty() {
                                st.counters.inc("merge_gaps");
                                return Err(pressagio_proxy::io_err(format!(
                                    "resync: gap at {expected}"
                                )));
                            }
                        }
                        Msg::Pong { nonce, g } => {
                            let received = st.clock.read();
                            let mut c = st.core();
                            if st.uses_pings() {
                                c.time_mut().on_pong_at(nonce, g, received);
                            }
                            if let Some(w) = &st.agent {
                                w.set_anchor(c.time().best_anchor(received));
                            }
                        }
                        Msg::AnalyzeReply { id, result } => {
                            if let Some(tx) =
                                st.pending_analysis.lock().expect("pending").remove(&id)
                            {
                                let _ = tx.send(result);
                            }
                        }
                        // The configuration the lane announced before this upstream's
                        // first frame.
                        Msg::LaneConfig { notice } => st.on_lane_notice(&notice),
                        _ => return Err(err("unexpected message")),
                    }
                }
            }
        }
    }
    .await;
    for b in background {
        b.abort();
    }
    res
}

/// Apply one frame in stream order (any violation resets); the clock is read at application.
fn apply(st: &Arc<EdgeState>, f: &pressagio_core::frame::Frame) -> std::io::Result<()> {
    let now = st.clock.read();
    let is_hb = matches!(f, pressagio_core::frame::Frame::Heartbeat { .. });
    let res = {
        let mut c = st.core();
        let res = c.on_frame(f, now);
        // Re-anchor the wall clock after every heartbeat (a new stamp): local clock first, then
        // the wall.
        if is_hb
            && res.is_ok()
            && let Some(w) = &st.wall
            && c.refresh_wall(&st.clock, &*w.clock, &w.cfg).is_err()
        {
            st.counters.inc("wall_fenced");
        }
        st.publish(&c);
        if let (Some(w), pressagio_core::frame::Frame::Heartbeat { g, .. }) = (&st.agent, f) {
            w.set_last_g(*g);
        }
        res
    };
    st.counters.inc("frames");
    if let Err(e) = res {
        return Err(pressagio_proxy::io_err(format!("resync: {e:?}")));
    }
    // Lane announcements are recorded in stream order, before the next frame of the lane.
    match f {
        pressagio_core::frame::Frame::Config { notice, .. } => st.on_lane_notice(notice),
        pressagio_core::frame::Frame::NewEpoch { .. } => {
            st.refresh_clear();
            st.on_lane_epoch()
        }
        pressagio_core::frame::Frame::Omen { k, footprint, .. } => {
            st.refresh_on_omen(*k, footprint)
        }
        pressagio_core::frame::Frame::Heartbeat {
            applied_through, ..
        } => st.refresh_on_applied(*applied_through),
        _ => {}
    }
    if is_hb {
        st.heartbeat.notify_waiters();
    }
    Ok(())
}

/// A pod of a node agent: no subscription (the agent has it), only a control connection to
/// the Gate for `ANALYZE` and slack reports.
pub async fn control(st: Arc<EdgeState>) {
    let mut backoff = Duration::from_millis(10);
    loop {
        let r = control_once(&st).await;
        *st.out.lock().expect("out") = None;
        if st.debug {
            eprintln!("pressagio-edge: control connection ended: {r:?}");
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(1));
    }
}

async fn control_once(st: &Arc<EdgeState>) -> std::io::Result<()> {
    let first = st.cfg.stream.split(',').next().unwrap_or_default().trim();
    let sock = TcpStream::connect(first).await?;
    sock.set_nodelay(true)?;
    let (mut r, mut w) = sock.into_split();
    let hello = encoded(&Msg::HelloControl {
        version: PROTOCOL_VERSION,
    });
    w.write_all(&hello).await?;
    let (tx, mut out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    *st.out.lock().expect("out") = Some(tx.clone());
    let writer = tokio::spawn(async move {
        while let Some(b) = out_rx.recv().await {
            if w.write_all(&b).await.is_err() {
                return;
            }
        }
    });
    let st3 = st.clone();
    let reporter = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            for b in st3.slack_reports() {
                if tx.send(b).is_err() {
                    return;
                }
            }
        }
    });
    let mut buf = bytes::BytesMut::new();
    let res = async {
        loop {
            match read_msg(&mut r, &mut buf).await? {
                Msg::AnalyzeReply { id, result } => {
                    if let Some(tx) = st.pending_analysis.lock().expect("pending").remove(&id) {
                        let _ = tx.send(result);
                    }
                }
                _ => return Err(pressagio_proxy::io_err("unexpected message")),
            }
        }
    }
    .await;
    reporter.abort();
    writer.abort();
    res
}

/// A pod: wake the reads waiting for `closed` when the agent publishes (polled: the
/// agent cannot signal another process cheaply). Polls every `interval` while reads wait,
/// every millisecond otherwise.
pub fn pod_poller(st: Arc<EdgeState>, interval: Duration) {
    let mut seen = st.agent_publications();
    loop {
        let busy = st.waiting.load(Ordering::Acquire) > 0;
        std::thread::sleep(if busy {
            interval
        } else {
            Duration::from_millis(1)
        });
        let now = st.agent_publications();
        if now != seen {
            seen = now;
            st.heartbeat.notify_waiters();
        }
    }
}
