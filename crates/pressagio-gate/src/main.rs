//! `pressagio-gate`: the Gate with the embedded Sequencer, or, by `PRESSAGIO_ROLE`, the
//! Sequencer alone (with standbys) or a stateless Gate linked to it.

mod config;
mod control;
mod link;
mod predict;
mod session;
mod state;
mod stream;
mod tripwire;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pressagio_core::clock::{Clock, OsClock};
use pressagio_core::sequencer::{Sequencer, SequencerConfig};
use pressagio_core::types::Epoch;
use tokio::net::TcpListener;

use pressagio_gate::membership;

use crate::config::{Config, Role};
use crate::state::Gate;

async fn connect_retry(url: &str) -> tokio_postgres::Client {
    loop {
        match control::connect(url).await {
            Ok(c) => return c,
            Err(e) => {
                eprintln!("pressagio-gate: waiting for the database: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Emit a heartbeat every `h` and deliver due releases. Plain `nanosleep` (sub-millisecond on Linux
/// and macOS; a late wake-up only delays a beat, which the liveness bound accounts for in `h`).
fn heartbeat_loop(gate: Arc<Gate>) {
    let h = gate.cfg.heartbeat.as_nanos() as u64;
    // Beats on multiples of `h`: with `h = τ` (the default) a release is due exactly at a tick
    // start `k·τ`, so a beat aligned on tick starts releases a commit as soon as the release rule allows
    // instead of up to `h` later (half a beat on average, on every write).
    let align = |t: u64| (t / h + 1) * h;
    let mut next = align(gate.clock.read().raw);
    loop {
        let now = gate.clock.read().raw;
        if next > now {
            std::thread::sleep(Duration::from_nanos(next - now));
        }
        gate.heartbeat_and_release();
        let now = gate.clock.read().raw;
        // The next multiple of `h` (skipping the beats missed if the process was paused).
        next = align(now.max(next));
    }
}

/// Tripwire: decode the committed changes and compare them with the announced omens; an
/// unannounced commit of a tracked table raises the alarm and asks for a new epoch.
async fn tripwire_loop(gate: Arc<Gate>, c: tokio_postgres::Client) {
    let mut ids = std::collections::HashMap::new();
    let mut open = std::collections::HashMap::new();
    loop {
        tokio::time::sleep(gate.cfg.tripwire_period).await;
        let r = async {
            let now = gate.now();
            // Windows of resolved coarse omens close at a position read after resolution.
            let lsn = tripwire::wal_lsn(&c).await?;
            gate.ledger
                .lock()
                .expect("ledger lock")
                .close_resolved(lsn, now);
            let rows = tripwire::poll(&c, &gate.cfg.tripwire_slot).await?;
            // Names loaded after the changes were decoded: every table a decoded commit
            // changed was tracked under one of the ids loaded so far.
            tripwire::load_names(&c, &mut ids).await?;
            Ok::<_, tokio_postgres::Error>(tripwire::fold(&rows, &mut open))
        }
        .await;
        let commits = match r {
            Ok(c) => c,
            Err(e) => {
                gate.counters.inc("tripwire_errors");
                eprintln!("pressagio-gate: tripwire: {e}");
                continue;
            }
        };
        let mut tripped = false;
        {
            let mut l = gate.ledger.lock().expect("ledger lock");
            for cm in &commits {
                if !cm.tables.iter().any(|t| ids.contains_key(t)) {
                    continue;
                }
                gate.counters.inc("tripwire_commits_checked");
                if let tripwire::Verdict::Unannounced(tables) =
                    l.check(cm.xid, cm.lsn, &cm.tables, &ids)
                {
                    gate.counters.inc("tripwire_alarms");
                    eprintln!(
                        "pressagio-gate: TRIPWIRE: transaction {} changed tracked tables {:?} \
                         without an announced omen; starting a new epoch",
                        cm.xid, tables
                    );
                    tripped = true;
                }
            }
            l.prune(gate.now());
        }
        if tripped {
            gate.epoch_request.notify_one();
        }
    }
}

async fn sleep_until(clock: &OsClock, t: u64) {
    let now = clock.read().raw;
    if t > now {
        tokio::time::sleep(Duration::from_nanos(t - now)).await;
    }
}

/// The `gate` role: no Sequencer here; registrations go through the link.
async fn gate_role(cfg: Config) {
    let control = Arc::new(connect_retry(&cfg.control_url).await);
    let seq = Sequencer::new(
        SequencerConfig {
            tau: cfg.tau,
            class_lead: cfg.class_leads.clone(),
            t_exc: None,
            block_ahead: 0,
        },
        Epoch(0),
        0,
    );
    let gate = Gate::new(cfg, seq);
    if gate.cfg.quorum {
        // Quorum of announcers: one link per lane id; the links that run follow the lane
        // membership. Serve once the linked lanes can release under the membership's view.
        let links: Vec<Arc<link::Link>> = (0..pressagio_core::quorum::MAX_LANES)
            .map(|i| Arc::new(link::Link::for_lane(i)))
            .collect();
        let _ = gate.lanes.set(links.clone());
        let m = loop {
            match membership::load(&control).await {
                Ok(m) => break m,
                Err(e) => {
                    eprintln!("pressagio-gate: waiting for the lane membership: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        };
        let n = gate.cfg.lanes.len();
        assert!(
            m.config.version > 1 || m.config.members == (0..n as u64).collect::<Vec<_>>(),
            "PRESSAGIO_ANNOUNCERS=quorum: PRESSAGIO_SEQUENCER lists {n} lanes but the lane \
             membership is {:?} (run `pressagio announcers init {n}`)",
            m.config.members
        );
        assert!(
            m.config.members.len() >= 3 && m.config.members.len() % 2 == 1,
            "PRESSAGIO_ANNOUNCERS=quorum: an odd number (>= 3) of lanes is required"
        );
        gate.set_membership(m);
        let started = Arc::new(std::sync::Mutex::new(vec![false; links.len()]));
        follow_lanes(&gate, &control, &started).await;
        {
            let (gate, control, started) = (gate.clone(), control.clone(), started.clone());
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(gate.cfg.membership_poll).await;
                    match membership::load(&control).await {
                        Ok(m) => {
                            if gate.set_membership(m) {
                                eprintln!(
                                    "pressagio-gate: lane membership now {:?}",
                                    gate.membership()
                                );
                            }
                            follow_lanes(&gate, &control, &started).await;
                        }
                        Err(e) => eprintln!("pressagio-gate: lane membership: {e}"),
                    }
                }
            });
        }
        loop {
            let view = gate.membership().expect("membership").gate_view();
            let up: Vec<u64> = view
                .lanes()
                .into_iter()
                .filter(|l| links[*l as usize].is_up())
                .collect();
            if view.release_ok(&up, pressagio_core::quorum::QuorumMutations::default()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    } else {
        let l = Arc::new(link::Link::default());
        let _ = gate.remote.set(l.clone());
        tokio::spawn(link::run(gate.clone(), l, gate.cfg.sequencers.clone()));
        while gate.epoch().0 == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    {
        let gate = gate.clone();
        let addr = gate.cfg.metrics_listen.clone();
        tokio::spawn(async move {
            let g = gate.clone();
            let _ = pressagio_proxy::serve_metrics(addr, move || g.metrics()).await;
        });
    }
    let listener = TcpListener::bind(&gate.cfg.listen).await.expect("bind");
    eprintln!(
        "pressagio-gate: stateless Gate serving on {} (Sequencers {:?})",
        gate.cfg.listen, gate.cfg.sequencers
    );
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        tokio::spawn(session::handle(gate.clone(), control.clone(), sock));
    }
}

/// Runs the link of every lane of the membership's view (addresses: the lane's entry
/// of `PRESSAGIO_SEQUENCER`, else `pressagio.announcer`).
async fn follow_lanes(
    gate: &Arc<Gate>,
    control: &tokio_postgres::Client,
    started: &std::sync::Mutex<Vec<bool>>,
) {
    let Some(m) = gate.membership() else { return };
    let links = gate.lanes.get().expect("quorum");
    let mut table = None;
    for lane in m.gate_view().lanes() {
        let i = lane as usize;
        if started.lock().expect("started")[i] {
            continue;
        }
        let mut addrs = gate.cfg.lanes.get(i).cloned().unwrap_or_default();
        if addrs.is_empty() {
            if table.is_none() {
                table = membership::addrs(control).await.ok();
            }
            addrs = table
                .as_ref()
                .and_then(|t| t.get(&lane))
                .map(|a| {
                    a.split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or_default();
        }
        if addrs.is_empty() {
            eprintln!("pressagio-gate: lane {lane} has no address yet");
            continue;
        }
        started.lock().expect("started")[i] = true;
        eprintln!("pressagio-gate: linking lane {lane} at {addrs:?}");
        tokio::spawn(link::run(gate.clone(), links[i].clone(), addrs));
    }
}

/// The `sequencer` role: stay standby while another Sequencer renews its lease; take over
/// (conditionally: one standby wins) once no renewal was seen for a lease period plus drift.
/// Only liveness depends on this observation: safety comes from the epoch fence and the full
/// lease wait that follow the bump, exactly as for any takeover.
async fn standby_then_bump(c: &tokio_postgres::Client, cfg: &Config) -> Epoch {
    let clock = OsClock;
    let lease = cfg.lease.as_nanos() as u64;
    let quiet = lease + lease * cfg.rho_ppm / 1_000_000 + lease / 4;
    let read = || control::read_epoch(c, cfg.lane);
    let mut seen = read().await.expect("read the epoch row");
    let mut since = clock.read().raw;
    eprintln!(
        "pressagio-gate: Sequencer standby (epoch {} active)",
        seen.0
    );
    loop {
        tokio::time::sleep(cfg.lease / 4).await;
        let now = clock.read().raw;
        let v = match read().await {
            Ok(v) => v,
            Err(e) => {
                eprintln!("pressagio-gate: standby: {e}");
                continue;
            }
        };
        if v != seen {
            seen = v;
            since = now;
            continue;
        }
        if now - since < quiet {
            continue;
        }
        match control::bump_epoch_if(c, cfg.lane, seen.0, seen.1).await {
            Ok(Some(e)) => return e,
            Ok(None) => {
                // Another standby won (or the active one renewed in between).
                seen = read().await.unwrap_or(seen);
                since = clock.read().raw;
            }
            Err(e) => eprintln!("pressagio-gate: standby takeover: {e}"),
        }
    }
}

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// Profiling builds only (features `dhat-heap`, `tokio-console`; see docs/PROFILING.md).
fn profiling() {
    #[cfg(feature = "tokio-console")]
    console_subscriber::init();
    #[cfg(feature = "dhat-heap")]
    {
        let profiler = dhat::Profiler::new_heap();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            // Dropping the profiler writes dhat-heap.json.
            drop(profiler);
            std::process::exit(0);
        });
    }
}

#[tokio::main]
async fn main() {
    profiling();
    let cfg = Config::from_env();
    if cfg.role == Role::Gate {
        return gate_role(cfg).await;
    }
    if cfg.quorum {
        // Quorum mode: an announcer owns one lane; the tripwire compares every commit with the
        // omens of one Sequencer, but a commit is announced to a quorum of lanes only.
        assert!(
            cfg.role == Role::Sequencer && cfg.lane.is_some(),
            "PRESSAGIO_ANNOUNCERS=quorum: an announcer runs as PRESSAGIO_ROLE=sequencer with \
             PRESSAGIO_LANE"
        );
        assert!(
            !cfg.tripwire,
            "PRESSAGIO_ANNOUNCERS=quorum: the tripwire needs a single Sequencer"
        );
    }
    let clock = OsClock;
    let control = Arc::new(connect_retry(&cfg.control_url).await);
    let fence = connect_retry(&cfg.control_url).await;
    let analysis = Arc::new(tokio::sync::Mutex::new(
        connect_retry(&cfg.control_url).await,
    ));

    // Take over: commit the new epoch, fence every older one, then wait until the
    // previous Sequencer's lease has surely lapsed and its last `closed` has passed.
    if let Some(lane) = cfg.lane {
        // A lane added by a membership change gets its epoch row here.
        fence
            .execute(
                "INSERT INTO pressagio.lane_epoch (lane) VALUES ($1) ON CONFLICT DO NOTHING",
                &[&(lane as i32)],
            )
            .await
            .expect("lane epoch row");
    }
    let epoch = if cfg.role == Role::Sequencer {
        standby_then_bump(&fence, &cfg).await
    } else {
        control::bump_epoch(&fence, cfg.lane)
            .await
            .expect("bump epoch")
    };
    let t_bump = clock.read().raw;
    control::fence_older(&fence, cfg.lane, epoch)
        .await
        .expect("fence older epochs");
    let lease = cfg.lease.as_nanos() as u64;
    // The largest lead any class may have had (auto-tuning may raise it up to `lead_max`).
    let lead_bound = cfg.class_leads.iter().copied().max().unwrap_or(0).max(
        if cfg.auto_lead || cfg.lead_floor == config::LeadFloor::Raise {
            cfg.lead_max
        } else {
            0
        },
    );
    let lease_wait = lease + lease * cfg.rho_ppm / 1_000_000 + (lead_bound + 1) * cfg.tau;
    eprintln!(
        "pressagio-gate: epoch {} fenced; waiting {} ms for the previous sequencer lease",
        epoch.0,
        lease_wait / 1_000_000
    );
    sleep_until(&clock, t_bump + lease_wait).await;

    let seq = Sequencer::new(
        SequencerConfig {
            tau: cfg.tau,
            class_lead: cfg.class_leads.clone(),
            t_exc: cfg.t_exc,
            block_ahead: cfg.block_ahead,
        },
        epoch,
        0,
    );
    let gate = Gate::new(cfg.clone(), seq);
    if cfg.quorum {
        // The configuration this incarnation announces, read before its first heartbeat
        // (`k = 0`).
        let n = membership::startup_notice(&control)
            .await
            .expect("read the lane membership");
        eprintln!(
            "pressagio-gate: lane {:?} announces configuration {} {:?}",
            cfg.lane,
            n.version,
            n.members.iter().map(|m| m.lane).collect::<Vec<_>>()
        );
        gate.set_notice(n);
    }
    let t = clock.read().raw;
    match control::renew(&control, cfg.lane, epoch).await {
        Ok(true) => gate.set_lease(t + lease),
        other => panic!("cannot take the lease: {other:?}"),
    }

    // Lease renewal.
    let changing = Arc::new(AtomicBool::new(false));
    {
        let gate = gate.clone();
        let control = control.clone();
        let changing = changing.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(gate.cfg.lease / 4).await;
                if changing.load(Ordering::Acquire) {
                    continue;
                }
                let t = gate.clock.read().raw;
                match control::renew(&control, gate.cfg.lane, gate.epoch()).await {
                    Ok(true) => {
                        gate.set_lease(t + lease);
                        gate.counters.inc("lease_renewals");
                    }
                    Ok(false) if !changing.load(Ordering::Acquire) => {
                        gate.expire_lease();
                        eprintln!("pressagio-gate: deposed (epoch moved on); exiting");
                        std::process::exit(3);
                    }
                    _ => gate.counters.inc("lease_failures"),
                }
            }
        });
    }

    // Heartbeats and releases on a dedicated OS thread: tokio timers have 1 ms
    // resolution, `h` and `τ` are sub-millisecond.
    {
        let gate = gate.clone();
        std::thread::Builder::new()
            .name("pressagio-heartbeat".into())
            .spawn(move || heartbeat_loop(gate))
            .expect("heartbeat thread");
    }

    // Forced epoch change: before ticks overflow the touch slots, or when the tripwire asks.
    {
        let gate = gate.clone();
        let changing = changing.clone();
        let control = control.clone();
        let fence = Arc::new(tokio::sync::Mutex::new(fence));
        tokio::spawn(async move {
            loop {
                let requested = tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => false,
                    _ = gate.epoch_request.notified() => true,
                };
                if changing.load(Ordering::Acquire) || !(requested || gate.must_change_epoch()) {
                    continue;
                }
                changing.store(true, Ordering::Release);
                let f = fence.lock().await;
                let r = async {
                    let e = control::bump_epoch(&f, gate.cfg.lane).await?;
                    control::fence_older(&f, gate.cfg.lane, e).await?;
                    Ok::<Epoch, tokio_postgres::Error>(e)
                }
                .await;
                match r {
                    Ok(e) => {
                        gate.begin_epoch(e);
                        let t = gate.clock.read().raw;
                        if let Ok(true) = control::renew(&control, gate.cfg.lane, e).await {
                            gate.set_lease(t + lease);
                        }
                        eprintln!("pressagio-gate: forced epoch change to {}", e.0);
                    }
                    Err(err) => eprintln!("pressagio-gate: epoch change failed: {err}"),
                }
                changing.store(false, Ordering::Release);
            }
        });
    }

    // Classes of the tracked tables (`pressagio.tracked.lead_class`), reloaded when the
    // catalog counter moves and every 2 s. Installing a different map bumps the catalog under
    // the Sequencer lock, so the map is constant per catalog value. A load counts for the
    // catalog read before its query: a tracking change resolved while the query runs moves
    // the catalog past it, and the next poll loads again.
    {
        let gate = gate.clone();
        let c = connect_retry(&gate.cfg.control_url).await;
        tokio::spawn(async move {
            let mut seen = None;
            let mut polls = 0u32;
            loop {
                let cat = gate.catalog();
                polls += 1;
                if seen != Some(cat) || polls.is_multiple_of(10) {
                    match control::tracked_classes(&c).await {
                        Ok(m) => {
                            gate.set_classes(m);
                            seen = Some(cat);
                            gate.class_map_loaded_at(cat);
                        }
                        Err(e) => eprintln!("pressagio-gate: loading table classes: {e}"),
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
    }
    if gate.cfg.tripwire {
        let gate = gate.clone();
        let c = connect_retry(&gate.cfg.control_url).await;
        tripwire::start(&c, &gate.cfg.tripwire_slot)
            .await
            .expect("tripwire: create/advance the logical slot (wal_level = logical?)");
        tokio::spawn(async move { tripwire_loop(gate, c).await });
    }
    if gate.cfg.auto_lead || gate.cfg.lead_floor != config::LeadFloor::Off {
        let gate = gate.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                gate.tune_lead();
            }
        });
    }
    {
        let gate = gate.clone();
        let addr = gate.cfg.metrics_listen.clone();
        tokio::spawn(async move {
            let g = gate.clone();
            let _ = pressagio_proxy::serve_metrics(addr, move || g.metrics()).await;
        });
    }
    {
        let listener = TcpListener::bind(&gate.cfg.stream_listen)
            .await
            .expect("bind stream");
        tokio::spawn(stream::serve(
            gate.clone(),
            analysis,
            control.clone(),
            listener,
        ));
    }
    if gate.cfg.role == Role::Sequencer {
        eprintln!(
            "pressagio-gate: Sequencer active, epoch {} (stream {}, id {:016x}), tau {} us, leads {:?}",
            epoch.0,
            gate.cfg.stream_listen,
            gate.stream_id,
            gate.cfg.tau / 1000,
            gate.cfg.class_leads
        );
        std::future::pending::<()>().await;
    }
    let listener = TcpListener::bind(&gate.cfg.listen).await.expect("bind");
    eprintln!(
        "pressagio-gate: epoch {} serving on {} (stream {}), tau {} us, leads {:?}{}",
        epoch.0,
        gate.cfg.listen,
        gate.cfg.stream_listen,
        gate.cfg.tau / 1000,
        gate.cfg.class_leads,
        if gate.cfg.auto_lead { " (auto)" } else { "" }
    );
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        tokio::spawn(session::handle(gate.clone(), control.clone(), sock));
    }
}
