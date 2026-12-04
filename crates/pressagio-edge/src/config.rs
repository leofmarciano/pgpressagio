//! Edge configuration (environment variables).

use std::time::Duration;

use pressagio_proxy::env::{choice, quorum, string as env, u64 as env_u64};

#[derive(Clone, Debug)]
pub struct Config {
    /// Applications connect here.
    pub listen: String,
    pub metrics_listen: String,
    /// The Gate's PostgreSQL port (misses and writes).
    pub gate: String,
    /// The Gate's stream port.
    pub stream: String,
    /// Clock rate error bound ρ, in parts per million.
    pub rho_ppm: u64,
    /// Without a valid ping for this long the Edge is fenced (serves nothing locally).
    pub p_max: Duration,
    pub ping_interval: Duration,
    /// How long a read waits for `closed` to reach its target instead of going to the database.
    pub w_max: Duration,
    /// Largest cached result, in bytes.
    pub max_entry: usize,
    pub cache_bytes: u64,
    /// Miss limiter: fills running at once; further misses queue for a slot.
    pub max_misses: usize,
    /// Refresh-ahead: refreshes running at once (`PRESSAGIO_REFRESH_MAX`, 0 = off).
    pub refresh_max: usize,
    /// Chaos testing only: probability (per million) of losing a stream frame.
    #[cfg(feature = "chaos")]
    pub chaos_drop_ppm: u64,
    /// `standalone` (subscribes itself), `agent` (node agent: subscribes once per node and
    /// publishes into shared memory, serves no client) or `pod` (reads the agent's shared
    /// memory, does not subscribe).
    pub mode: EdgeMode,
    /// The agent's shared memory file.
    pub shm_path: std::path::PathBuf,
    /// Touch table of the agent: `2^shm_slots_log2` slots of 4 bytes, `shm_hashes` hashes.
    pub shm_slots_log2: u32,
    pub shm_hashes: u32,
    /// Serve "validate since `c`" (draft certification) on this address (`PRESSAGIO_CERTIFY_LISTEN`).
    pub certify_listen: Option<String>,
    /// Remote certifier for drafts (`PRESSAGIO_CERTIFIER`); without one the Edge certifies
    /// its drafts itself (waiting for its own `closed`).
    pub certifier: Option<String>,
    /// How long a certification may wait for `closed` (`PRESSAGIO_CERTIFY_WAIT_MS`).
    pub certify_wait: Duration,
    /// Backpack keys `id:hex64,...` (`PRESSAGIO_BACKPACK_KEYS`); none = backpack off.
    pub backpack_keys: Option<String>,
    /// Key id new backpacks are sealed with (`PRESSAGIO_BACKPACK_KEY_ID`; default: largest).
    pub backpack_key_id: Option<u32>,
    /// Application name bound into every backpack (`PRESSAGIO_APP`).
    pub app: String,
    /// Backpack size limit in bytes of cookie text (`PRESSAGIO_BACKPACK_LIMIT`).
    pub backpack_limit: usize,
    /// How the Edge bounds the Sequencer clock (`PRESSAGIO_TIME_SOURCE`).
    pub time_source: TimeSource,
    /// A quorum of announcers (`PRESSAGIO_ANNOUNCERS=quorum`). `PRESSAGIO_STREAM`
    /// then lists one stream per lane separated by `;` (each a comma list as usual).
    pub quorum: bool,
}

/// Sources of an upper bound of the Sequencer clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeSource {
    /// Pings to the upstream (the error is the round trip).
    Ping,
    /// Heartbeat wall stamps and a bounded wall clock only (far Edges; no pings).
    Wall,
    /// Both; the smaller valid bound wins.
    Both,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeMode {
    Standalone,
    Agent,
    Pod,
}

impl Config {
    pub fn from_env() -> Config {
        #[cfg(not(feature = "chaos"))]
        assert!(
            env_u64("PRESSAGIO_CHAOS_DROP_PPM", 0) == 0,
            "PRESSAGIO_CHAOS_DROP_PPM: fault injection needs a build with the `chaos` feature"
        );
        Config {
            listen: env("PRESSAGIO_EDGE_LISTEN", "0.0.0.0:6432"),
            metrics_listen: env("PRESSAGIO_EDGE_METRICS", "0.0.0.0:9188"),
            gate: env("PRESSAGIO_GATE", "127.0.0.1:6543"),
            stream: env("PRESSAGIO_STREAM", "127.0.0.1:7432"),
            rho_ppm: env_u64("PRESSAGIO_RHO_PPM", 500),
            p_max: Duration::from_millis(env_u64("PRESSAGIO_P_MAX_MS", 50)),
            ping_interval: Duration::from_millis(env_u64("PRESSAGIO_PING_MS", 5)),
            w_max: Duration::from_micros(env_u64("PRESSAGIO_W_MAX_US", 5000)),
            max_entry: env_u64("PRESSAGIO_MAX_ENTRY", 64 * 1024) as usize,
            cache_bytes: env_u64("PRESSAGIO_CACHE_BYTES", 256 << 20),
            max_misses: env_u64("PRESSAGIO_MAX_MISSES", 32).max(1) as usize,
            refresh_max: env_u64("PRESSAGIO_REFRESH_MAX", 2) as usize,
            #[cfg(feature = "chaos")]
            chaos_drop_ppm: env_u64("PRESSAGIO_CHAOS_DROP_PPM", 0),
            mode: choice(
                "PRESSAGIO_EDGE_MODE",
                "standalone",
                "standalone|agent|pod",
                |v| match v {
                    "agent" => Some(EdgeMode::Agent),
                    "pod" => Some(EdgeMode::Pod),
                    "standalone" => Some(EdgeMode::Standalone),
                    _ => None,
                },
            ),
            shm_path: std::env::var_os("PRESSAGIO_SHM")
                .map(Into::into)
                .unwrap_or_else(|| {
                    let shm = std::path::Path::new("/dev/shm");
                    if shm.is_dir() {
                        shm.join("pressagio-agent")
                    } else {
                        std::env::temp_dir().join("pressagio-agent")
                    }
                }),
            shm_slots_log2: env_u64("PRESSAGIO_SHM_SLOTS_LOG2", 22).clamp(10, 30) as u32,
            shm_hashes: env_u64("PRESSAGIO_SHM_HASHES", 2).clamp(1, 4) as u32,
            certify_listen: std::env::var("PRESSAGIO_CERTIFY_LISTEN").ok(),
            certifier: std::env::var("PRESSAGIO_CERTIFIER").ok(),
            certify_wait: Duration::from_millis(env_u64("PRESSAGIO_CERTIFY_WAIT_MS", 50)),
            backpack_keys: std::env::var("PRESSAGIO_BACKPACK_KEYS").ok(),
            backpack_key_id: std::env::var("PRESSAGIO_BACKPACK_KEY_ID")
                .ok()
                .map(|v| v.parse().expect("PRESSAGIO_BACKPACK_KEY_ID")),
            app: env("PRESSAGIO_APP", "pressagio"),
            backpack_limit: env_u64("PRESSAGIO_BACKPACK_LIMIT", 4096) as usize,
            time_source: choice(
                "PRESSAGIO_TIME_SOURCE",
                "ping",
                "ping|wall|both",
                |v| match v {
                    "ping" => Some(TimeSource::Ping),
                    "wall" => Some(TimeSource::Wall),
                    "both" => Some(TimeSource::Both),
                    _ => None,
                },
            ),
            quorum: quorum(),
        }
    }
}
