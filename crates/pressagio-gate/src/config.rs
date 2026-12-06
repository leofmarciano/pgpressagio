//! Gate configuration (environment variables).

use std::time::Duration;

use pressagio_proxy::env::{choice, quorum, string as env, u64 as env_u64};

#[derive(Clone, Debug)]
pub struct Config {
    /// PostgreSQL clients (apps, Edges) connect here.
    pub listen: String,
    /// Sequencer stream for Edges (frames, pings, ANALYZE).
    pub stream_listen: String,
    /// `GET /metrics`.
    pub metrics_listen: String,
    /// The primary, `host:port`.
    pub upstream: String,
    /// Control connection (superuser): fence, lease, backend checks, ANALYZE.
    pub control_url: String,
    pub gate_id: u32,
    /// τ in nanoseconds.
    pub tau: u64,
    /// Lead `L` of every class, in ticks (class 0 is the default: `PRESSAGIO_LEAD`), indexed by
    /// `pressagio.tracked.lead_class` (`PRESSAGIO_CLASS_LEADS`, e.g. `8,0`; default: `[lead]`).
    pub class_leads: Vec<u64>,
    /// Automatic tuning of the leads from the Edges' per-class slack histograms.
    pub auto_lead: bool,
    /// Classes whose lead is tuned (`PRESSAGIO_AUTO_LEAD_CLASSES`, e.g. `0,2`; default: every
    /// class configured with a lead above 0 — an `L = 0` class is a deliberate choice).
    pub auto_lead_classes: Vec<u16>,
    /// Upper bound of an automatically tuned lead, in ticks.
    pub lead_max: u64,
    /// Fraction of reads that must find `closed >= target` without waiting (default: p99; a
    /// read that does not still waits a little or goes to the database under the serve rule).
    pub auto_lead_quantile: f64,
    /// What to do with a fixed lead above 0 below its measured delivery bound (the lead below
    /// which most reads find `closed < target` on arrival, from the Edges' slack reports; two
    /// rounds in a row), raised to the floor at `auto_lead_quantile`:
    /// `PRESSAGIO_LEAD_FLOOR=raise` (default: raise it to the floor), `warn` (log and
    /// metric only) or `off`. A class configured with `L = 0` is never raised (writes of
    /// that class pay no lead by choice; its reads wait or go to the database under the serve rule).
    pub lead_floor: LeadFloor,
    /// Heartbeat period `h`.
    pub heartbeat: Duration,
    /// Sequencer lease duration.
    pub lease: Duration,
    /// Bound ρ on the clock rate divergence, in parts per million, used for the takeover wait.
    pub rho_ppm: u64,
    /// Change epoch after this many ticks, before the 4-byte touch slots overflow.
    pub epoch_tick_limit: u64,
    /// Broadcast window: a subscriber further behind is disconnected, so a slow Edge never holds
    /// back writers.
    pub stream_window: usize,
    pub release_timeout: Duration,
    /// Exceptions: an omen still unresolved this long after its tick is
    /// excepted (`PRESSAGIO_EXC_MS`, 0 = off).
    pub t_exc: Option<u64>,
    /// Exception blocks are placed this many ticks above `closed` (`PRESSAGIO_EXC_BLOCK_AHEAD`).
    pub block_ahead: u64,
    /// First-touch announcement (`PRESSAGIO_FIRST_TOUCH`, default on): register the
    /// footprint of a transaction's first write statement when it completes.
    pub first_touch: bool,
    /// Predicted announcement (`PRESSAGIO_PREDICT`, default on; off with the tripwire, which
    /// matches commits to omens by transaction id): register an autocommit write's predicted
    /// footprint before sending it.
    pub predict: bool,
    /// Tripwire (`PRESSAGIO_TRIPWIRE`, default off; needs `wal_level = logical`): compare
    /// the commits decoded from a logical slot with the announced omens.
    pub tripwire: bool,
    /// Tripwire poll period (`PRESSAGIO_TRIPWIRE_MS`).
    pub tripwire_period: Duration,
    /// Logical replication slot of the tripwire (`PRESSAGIO_TRIPWIRE_SLOT`).
    pub tripwire_slot: String,
    /// Process role (`PRESSAGIO_ROLE`): `all` (Gate with the embedded Sequencer),
    /// `sequencer` (the Sequencer alone: stream, Gate links, lease; standby until it holds
    /// the lease) or `gate` (a stateless Gate registering with a remote Sequencer).
    pub role: Role,
    /// `gate` role: Sequencer addresses (`PRESSAGIO_SEQUENCER`, comma separated: the active
    /// one and its standbys; the Gate links to whichever accepts).
    pub sequencers: Vec<String>,
    /// Quorum of announcers (`PRESSAGIO_ANNOUNCERS=quorum`). A `sequencer` then owns lane
    /// `PRESSAGIO_LANE` (its epochs and session locks are the lane's); a `gate`
    /// links to every lane: `PRESSAGIO_SEQUENCER` lists the lanes separated by `;` (each a
    /// comma list of that lane's announcer and standbys).
    pub quorum: bool,
    pub lane: Option<u32>,
    pub lanes: Vec<Vec<String>>,
    /// `gate` role in quorum mode: how often the lane membership is read
    /// (`PRESSAGIO_MEMBERSHIP_POLL_MS`).
    pub membership_poll: Duration,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum LeadFloor {
    Raise,
    Warn,
    Off,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    All,
    Sequencer,
    Gate,
}

impl Config {
    pub fn from_env() -> Config {
        let mut c = Config::from_env_raw();
        c.auto_lead_classes = match std::env::var("PRESSAGIO_AUTO_LEAD_CLASSES") {
            Ok(v) => v
                .split(',')
                .filter(|x| !x.trim().is_empty())
                .map(|x| {
                    x.trim()
                        .parse()
                        .expect("PRESSAGIO_AUTO_LEAD_CLASSES: class ids")
                })
                .collect(),
            Err(_) => (0..c.class_leads.len() as u16)
                .filter(|&i| c.class_leads[i as usize] > 0)
                .collect(),
        };
        c
    }

    fn from_env_raw() -> Config {
        let tau_us = env_u64("PRESSAGIO_TAU_US", 250).max(1);
        // Settings counted in ticks default to a duration, so changing `τ` alone keeps them
        // the same in time (2 ms of lead, at most 16 ms, exception blocks 100 ms ahead, a
        // heartbeat per tick); a value set explicitly stays in ticks.
        let ticks = |us: u64| us.div_ceil(tau_us);
        Config {
            listen: env("PRESSAGIO_GATE_LISTEN", "0.0.0.0:6543"),
            stream_listen: env("PRESSAGIO_STREAM_LISTEN", "0.0.0.0:7432"),
            metrics_listen: env("PRESSAGIO_GATE_METRICS", "0.0.0.0:9187"),
            upstream: env("PRESSAGIO_UPSTREAM", "127.0.0.1:5432"),
            control_url: env(
                "PRESSAGIO_CONTROL_URL",
                "host=127.0.0.1 port=5432 user=postgres dbname=postgres",
            ),
            gate_id: env_u64("PRESSAGIO_GATE_ID", 1) as u32,
            tau: tau_us * 1000,
            class_leads: {
                let lead = env_u64("PRESSAGIO_LEAD", ticks(2_000));
                match std::env::var("PRESSAGIO_CLASS_LEADS") {
                    Ok(v) => {
                        let mut leads: Vec<u64> = v
                            .split(',')
                            .map(|x| x.trim().parse().expect("PRESSAGIO_CLASS_LEADS: ticks"))
                            .collect();
                        if leads.is_empty() {
                            leads.push(lead);
                        }
                        leads
                    }
                    Err(_) => vec![lead],
                }
            },
            auto_lead: env("PRESSAGIO_AUTO_LEAD", "on") == "on",
            auto_lead_classes: Vec::new(),
            lead_max: env_u64("PRESSAGIO_LEAD_MAX", ticks(16_000)),
            auto_lead_quantile: env("PRESSAGIO_AUTO_LEAD_QUANTILE", "0.99")
                .parse()
                .unwrap_or(0.99),
            lead_floor: choice(
                "PRESSAGIO_LEAD_FLOOR",
                "raise",
                "raise|warn|off",
                |v| match v {
                    "raise" => Some(LeadFloor::Raise),
                    "warn" => Some(LeadFloor::Warn),
                    "off" => Some(LeadFloor::Off),
                    _ => None,
                },
            ),
            heartbeat: Duration::from_micros(env_u64("PRESSAGIO_HEARTBEAT_US", tau_us)),
            lease: Duration::from_millis(env_u64("PRESSAGIO_LEASE_MS", 1000)),
            rho_ppm: env_u64("PRESSAGIO_RHO_PPM", 500),
            epoch_tick_limit: env_u64("PRESSAGIO_EPOCH_TICK_LIMIT", (1u64 << 32) - (1 << 24)),
            stream_window: env_u64("PRESSAGIO_STREAM_WINDOW", 65_536) as usize,
            release_timeout: Duration::from_millis(env_u64("PRESSAGIO_RELEASE_TIMEOUT_MS", 10_000)),
            t_exc: match env_u64("PRESSAGIO_EXC_MS", 100) {
                0 => None,
                ms => Some(ms * 1_000_000),
            },
            block_ahead: env_u64("PRESSAGIO_EXC_BLOCK_AHEAD", ticks(100_000)),
            first_touch: env("PRESSAGIO_FIRST_TOUCH", "on") == "on",
            predict: env("PRESSAGIO_PREDICT", "on") == "on"
                && env("PRESSAGIO_TRIPWIRE", "off") != "on",
            tripwire: env("PRESSAGIO_TRIPWIRE", "off") == "on",
            tripwire_period: Duration::from_millis(env_u64("PRESSAGIO_TRIPWIRE_MS", 100)),
            tripwire_slot: env("PRESSAGIO_TRIPWIRE_SLOT", "pressagio_tripwire"),
            role: choice("PRESSAGIO_ROLE", "all", "all|sequencer|gate", |v| match v {
                "all" => Some(Role::All),
                "sequencer" => Some(Role::Sequencer),
                "gate" => Some(Role::Gate),
                _ => None,
            }),
            sequencers: env("PRESSAGIO_SEQUENCER", "127.0.0.1:7432")
                .split([',', ';'])
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            quorum: quorum(),
            lane: std::env::var("PRESSAGIO_LANE")
                .ok()
                .map(|v| v.parse().expect("PRESSAGIO_LANE: a lane number")),
            lanes: env("PRESSAGIO_SEQUENCER", "127.0.0.1:7432")
                .split(';')
                .map(|l| {
                    l.split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                })
                .filter(|l| !l.is_empty())
                .collect(),
            membership_poll: Duration::from_millis(env_u64("PRESSAGIO_MEMBERSHIP_POLL_MS", 50)),
        }
    }
}
