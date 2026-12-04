//! `pressagio-node`: the Edge in the Node.js process, for the `pg` driver path of
//! `@pressagio/node` (`sdk/node/src/inprocess.js`).
//!
//! FFI only: every decision is `pressagio_edge::inproc` (which uses the Edge's state, the
//! core's serve and fill rules and `pressagio-sql`), the subscription is the Edge's (`standalone`: its own
//! stream; `pod`: the node agent's shared memory and a control connection). The binding runs
//! the Edge's tasks on a runtime of its own.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use napi::bindgen_prelude::{Buffer, Either};
use napi_derive::napi;
use pressagio_edge::config::{Config, EdgeMode, TimeSource};
use pressagio_edge::inproc::{InProc, Lookup, ParamValue};
use pressagio_edge::state::{self, EdgeState};

/// Options of [`Edge::new`]; anything unset comes from the `PRESSAGIO_*` environment, as
/// for the `pressagio-edge` binary.
#[napi(object)]
#[derive(Default)]
pub struct EdgeOptions {
    /// `standalone` (subscribes to `stream` itself) or `pod` (reads the node agent's shared
    /// memory at `shm`).
    pub mode: Option<String>,
    /// Stream addresses (Gates, Relays), comma separated.
    pub stream: Option<String>,
    /// Node agent's shared memory file (pod mode).
    pub shm: Option<String>,
    /// How long a read may wait for `closed` instead of going to the database, in microseconds.
    pub w_max_us: Option<u32>,
    /// Fenced without a valid ping for this long (milliseconds).
    pub p_max_ms: Option<u32>,
    pub ping_ms: Option<u32>,
    pub rho_ppm: Option<u32>,
    /// `ping` | `wall` | `both` (`wall` uses a bounded wall clock, for far Edges).
    pub time_source: Option<String>,
    /// Entries kept (each refers to one result held by the SDK).
    pub capacity: Option<u32>,
}

fn params_of(params: Vec<Option<Either<String, Buffer>>>) -> Vec<ParamValue> {
    params
        .into_iter()
        .map(|p| {
            p.map(|v| match v {
                Either::A(s) => (s.into_bytes(), false),
                Either::B(b) => (b.to_vec(), true),
            })
        })
        .collect()
}

fn code(l: Lookup) -> i64 {
    match l {
        Lookup::Hit(id) => id as i64,
        Lookup::Fill => 0,
        Lookup::Wait => -1,
        Lookup::NotCacheable => -2,
        Lookup::Unavailable => -3,
    }
}

#[napi]
pub struct Edge {
    inner: Arc<InProc>,
    rt: Mutex<Option<tokio::runtime::Runtime>>,
    handle: tokio::runtime::Handle,
}

#[napi]
impl Edge {
    #[napi(constructor)]
    pub fn new(opts: Option<EdgeOptions>) -> napi::Result<Edge> {
        let o = opts.unwrap_or_default();
        let mut cfg = Config::from_env();
        match o.mode.as_deref() {
            None => {}
            Some("standalone") => cfg.mode = EdgeMode::Standalone,
            Some("pod") => cfg.mode = EdgeMode::Pod,
            Some(m) => {
                return Err(napi::Error::from_reason(format!(
                    "mode {m}: expected standalone or pod"
                )));
            }
        }
        if let Some(s) = o.stream {
            cfg.stream = s;
        }
        if let Some(s) = o.shm {
            cfg.shm_path = s.into();
        }
        if let Some(v) = o.w_max_us {
            cfg.w_max = Duration::from_micros(v as u64);
        }
        if let Some(v) = o.p_max_ms {
            cfg.p_max = Duration::from_millis(v as u64);
        }
        if let Some(v) = o.ping_ms {
            cfg.ping_interval = Duration::from_millis(v as u64);
        }
        if let Some(v) = o.rho_ppm {
            cfg.rho_ppm = v as u64;
        }
        match o.time_source.as_deref() {
            None => {}
            Some("ping") => cfg.time_source = TimeSource::Ping,
            Some("wall") => cfg.time_source = TimeSource::Wall,
            Some("both") => cfg.time_source = TimeSource::Both,
            Some(t) => {
                return Err(napi::Error::from_reason(format!(
                    "timeSource {t}: expected ping, wall or both"
                )));
            }
        }
        // The binding never listens: no certifier, no metrics port.
        cfg.certify_listen = None;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("pressagio-node")
            .enable_all()
            .build()
            .map_err(|e| napi::Error::from_reason(e.to_string()))?;
        let handle = rt.handle().clone();
        let mode = cfg.mode;
        let st = {
            let _g = rt.enter();
            EdgeState::new(cfg)
        };
        match mode {
            EdgeMode::Standalone => {
                rt.spawn(state::subscription(st.clone()));
            }
            EdgeMode::Pod => {
                rt.spawn(state::control(st.clone()));
                let st = st.clone();
                std::thread::Builder::new()
                    .name("pressagio-node-poller".into())
                    .spawn(move || state::pod_poller(st, Duration::from_micros(100)))
                    .map_err(|e| napi::Error::from_reason(e.to_string()))?;
            }
            EdgeMode::Agent => unreachable!("not selectable"),
        }
        Ok(Edge {
            inner: Arc::new(InProc::new(st, o.capacity.unwrap_or(100_000) as usize)),
            rt: Mutex::new(Some(rt)),
            handle,
        })
    }

    /// Subscribed (epoch and catalog known).
    #[napi]
    pub fn ready(&self) -> bool {
        self.inner.st.epoch_catalog().is_some()
    }

    /// Whether the read can be served now: a result id (> 0), `0` fill, `-1` wait, `-2` not
    /// cacheable (send it; it may change the session), `-3` unavailable (fenced, not subscribed:
    /// send it).
    #[napi]
    pub fn lookup(
        &self,
        sql: String,
        ns: Buffer,
        params: Vec<Option<Either<String, Buffer>>>,
    ) -> i64 {
        let m = InProc::material(&ns, &sql, &params_of(params));
        code(self.inner.lookup(&sql, &m))
    }

    /// Waits up to `w_max` for the stream to catch up, then the same codes as [`Edge::lookup`].
    #[napi]
    pub async fn wait_for(
        &self,
        ns: Buffer,
        sql: String,
        params: Vec<Option<Either<String, Buffer>>>,
    ) -> napi::Result<i64> {
        let m = InProc::material(&ns, &sql, &params_of(params));
        let inner = self.inner.clone();
        self.handle
            .spawn(async move { code(inner.wait(&m).await) })
            .await
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }

    /// Analyze and take the ticket; the query must be sent after this resolves. Returns
    /// the fill id, or `0` (not cacheable: send it as is).
    #[napi]
    pub async fn prepare_fill(
        &self,
        ns: Buffer,
        sql: String,
        params: Vec<Option<Either<String, Buffer>>>,
        search_path: String,
    ) -> napi::Result<i64> {
        let ps = params_of(params);
        let m = InProc::material(&ns, &sql, &ps);
        let inner = self.inner.clone();
        self.handle
            .spawn(async move {
                inner
                    .prepare_fill(&sql, &m, &ps, &search_path)
                    .await
                    .map_or(0, |id| id as i64)
            })
            .await
            .map_err(|e| napi::Error::from_reason(e.to_string()))
    }

    /// The fill's query succeeded with columns of `types` (text format): the result id under
    /// which the SDK keeps the result, or `0` (do not keep it).
    #[napi]
    pub fn complete_fill(&self, fill: i64, types: Vec<u32>) -> i64 {
        if fill <= 0 {
            return 0;
        }
        self.inner
            .complete_fill(fill as u64, &types)
            .map_or(0, |id| id as i64)
    }

    #[napi]
    pub fn abort_fill(&self, fill: i64) {
        if fill > 0 {
            self.inner.abort_fill(fill as u64);
        }
    }

    /// Prometheus text of the Edge's counters (`pressagio_edge_*`).
    #[napi]
    pub fn metrics(&self) -> String {
        self.inner.st.metrics()
    }

    /// Stop the Edge's tasks (the subscription ends; every later lookup forwards).
    #[napi]
    pub fn close(&self) {
        if let Some(rt) = self.rt.lock().expect("rt").take() {
            rt.shutdown_background();
        }
    }
}
