//! `pressagio announcers`: the lane membership of a quorum of announcers.
//!
//! `replace OLD NEW=ADDRS` drives a membership change (joint quorum) with the coordinator of
//! `pressagio-core` ([`Coordinator`]), step by step:
//!
//! 1. commit the joint view (phase `joint`: Gates release against `V−1` and `V`), then fence
//!    every Gate session still on an older view (the session locks of older membership
//!    `seq`s: a grace period, then terminate and take each exclusively);
//! 2. drain: every lane of `V−1 ∩ V` resolves the omens pending in it now (`DRAIN`);
//! 3. commit phase `cfg`, then register `CFG(V)` (footprint `{ALL}`, followed by the lane's
//!    `Config` frame) at every lane of `V`, resolving each as soon as it is released;
//! 4. once `CFG(V)` was released at a majority of `V−1`, commit phase `stable` (`V` alone).
//!
//! Every step is printed (`step ...`) with its duration. A change interrupted at any point is
//! continued with `resume` (`joint`: fence and drain again; `cfg`: register again).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use pressagio_core::clock::{Clock, OsClock};

use bytes::BytesMut;
use pressagio_core::fence::{MEMBERSHIP_NAMESPACE, membership_lock_key};
use pressagio_core::quorum::{
    ConfigNotice, CoordAction, CoordEvent, Coordinator, LaneId, LaneMember, MAX_LANES, Membership,
    Phase,
};
use pressagio_core::types::Tick;
use pressagio_gate::membership::{self, load, members};
use pressagio_proto::{Msg, PROTOCOL_VERSION};
use pressagio_proxy::stream::{encoded, read_msg};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_postgres::{Client, NoTls};

/// A stopwatch on the protocol clock (step durations only).
#[derive(Clone, Copy)]
struct Since(u64);

impl Since {
    fn now() -> Since {
        Since(OsClock.read().raw)
    }
    fn ms(self) -> u64 {
        OsClock.read().raw.saturating_sub(self.0) / 1_000_000
    }
    fn elapsed(self) -> Duration {
        Duration::from_nanos(OsClock.read().raw.saturating_sub(self.0))
    }
}

pub const USAGE: &str = "usage: pressagio announcers show --url URL
       pressagio announcers init N --url URL
       pressagio announcers replace OLD NEW=HOST:PORT[,HOST:PORT...] --url URL [--sequencers S] [--grace-ms 2000]
       pressagio announcers resume --url URL [--sequencers S] [--grace-ms 2000]

Membership change: replace the lanes of a quorum of announcers while it runs. --url is a superuser
connection to the primary (the coordinator fences Gate sessions). --sequencers lists the
announcer addresses of the lanes as for the Gates' PRESSAGIO_SEQUENCER (lanes separated by ';',
each a comma list; default: $PRESSAGIO_SEQUENCER); a lane beyond it is reached at the address
recorded for it (pressagio.announcer, written by `replace` for NEW). NEW's announcer should be
running (PRESSAGIO_LANE=NEW) before the change starts.";

#[derive(Debug)]
pub struct Options {
    pub cmd: String,
    pub url: String,
    pub sequencers: Vec<Vec<String>>,
    pub grace: Duration,
    pub n: usize,
    pub old: LaneId,
    pub new: LaneId,
    pub new_addrs: String,
}

fn lanes_of(spec: &str) -> Vec<Vec<String>> {
    spec.split(';')
        .map(|l| {
            l.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|l| !l.is_empty())
        .collect()
}

impl Options {
    pub fn parse(args: &[String]) -> Result<Options, String> {
        let mut o = Options {
            cmd: args.first().cloned().ok_or("missing subcommand")?,
            url: String::new(),
            sequencers: lanes_of(&std::env::var("PRESSAGIO_SEQUENCER").unwrap_or_default()),
            grace: Duration::from_millis(2000),
            n: 0,
            old: 0,
            new: 0,
            new_addrs: String::new(),
        };
        let mut pos = Vec::new();
        let mut i = 1;
        while i < args.len() {
            let a = &args[i];
            let mut val = || {
                i += 1;
                args.get(i).cloned().ok_or(format!("{a} needs a value"))
            };
            match a.as_str() {
                "--url" => o.url = val()?,
                "--sequencers" => o.sequencers = lanes_of(&val()?),
                "--grace-ms" => {
                    o.grace = Duration::from_millis(val()?.parse().map_err(|e| format!("{e}"))?)
                }
                _ if a.starts_with("--") => return Err(format!("unknown option {a}")),
                _ => pos.push(a.clone()),
            }
            i += 1;
        }
        if o.url.is_empty() {
            return Err("--url is required".into());
        }
        let lane = |s: &str| -> Result<LaneId, String> {
            let l: LaneId = s.parse().map_err(|_| format!("bad lane {s:?}"))?;
            if l as usize >= MAX_LANES {
                return Err(format!("lane {l} out of range (0..{MAX_LANES})"));
            }
            Ok(l)
        };
        match (o.cmd.as_str(), pos.as_slice()) {
            ("show" | "resume", []) => {}
            ("init", [n]) => o.n = n.parse().map_err(|_| format!("bad lane count {n:?}"))?,
            ("replace", [old, new]) => {
                o.old = lane(old)?;
                let (l, addrs) = new
                    .split_once('=')
                    .ok_or("NEW must be LANE=HOST:PORT[,HOST:PORT...]")?;
                o.new = lane(l)?;
                o.new_addrs = addrs.to_string();
                if lanes_of(addrs).is_empty() {
                    return Err("NEW needs an address".into());
                }
            }
            _ => return Err(format!("bad arguments for {:?}", o.cmd)),
        }
        Ok(o)
    }
}

pub async fn run(o: &Options) -> Result<(), String> {
    let (c, conn) = tokio_postgres::connect(&o.url, NoTls)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    tokio::spawn(conn);
    match o.cmd.as_str() {
        "show" => show(&c).await,
        "init" => init(&c, o.n).await,
        "replace" | "resume" => change(&c, o).await,
        _ => Err(USAGE.into()),
    }
}

fn ints(v: &[LaneId]) -> Vec<i32> {
    v.iter().map(|l| *l as i32).collect()
}

async fn addrs_table(c: &Client) -> Result<HashMap<LaneId, String>, String> {
    membership::addrs(c)
        .await
        .map_err(|e| format!("pressagio.announcer: {e}"))
}

async fn show(c: &Client) -> Result<(), String> {
    let m = load(c).await?;
    println!(
        "membership seq {} phase {} version {} lanes {:?}",
        m.seq,
        m.phase.as_str(),
        m.config.version,
        m.config.members
    );
    if let Some(p) = &m.previous {
        println!("previous version {} lanes {:?}", p.version, p.members);
    }
    println!("gate view {:?}", m.gate_view());
    for (l, a) in addrs_table(c).await? {
        println!("lane {l} announcer {a}");
    }
    for r in c
        .query(
            "SELECT lane, current FROM pressagio.lane_epoch ORDER BY lane",
            &[],
        )
        .await
        .map_err(|e| e.to_string())?
    {
        println!("lane {} epoch {}", r.get::<_, i32>(0), r.get::<_, i64>(1));
    }
    Ok(())
}

async fn init(c: &Client, n: usize) -> Result<(), String> {
    if !(3..=MAX_LANES).contains(&n) || n.is_multiple_of(2) {
        return Err("an odd number of lanes, 3 to 15".into());
    }
    let m = load(c).await?;
    if m.config.version != 1 || m.phase != Phase::Stable {
        return Err(format!(
            "the membership already changed (version {}): init sets configuration 1 only",
            m.config.version
        ));
    }
    let lanes: Vec<i32> = (0..n as i32).collect();
    c.execute(
        "UPDATE pressagio.lane_config SET members = $1 WHERE version = 1",
        &[&lanes],
    )
    .await
    .map_err(|e| e.to_string())?;
    c.execute(
        "INSERT INTO pressagio.lane_epoch (lane) SELECT unnest($1::int[]) ON CONFLICT DO NOTHING",
        &[&lanes],
    )
    .await
    .map_err(|e| e.to_string())?;
    println!("configuration 1 = lanes {lanes:?}");
    Ok(())
}

/// Commit `m` (it follows the row's current `seq` by one), with its configuration.
async fn commit(c: &mut Client, m: &Membership) -> Result<(), String> {
    let t = c.transaction().await.map_err(|e| e.to_string())?;
    for cfg in [Some(&m.config), m.previous.as_ref()].into_iter().flatten() {
        t.execute(
            "INSERT INTO pressagio.lane_config (version, members) VALUES ($1, $2) \
             ON CONFLICT DO NOTHING",
            &[&(cfg.version as i64), &ints(&cfg.members)],
        )
        .await
        .map_err(|e| e.to_string())?;
        let stored: Vec<i32> = t
            .query_one(
                "SELECT members FROM pressagio.lane_config WHERE version = $1",
                &[&(cfg.version as i64)],
            )
            .await
            .map_err(|e| e.to_string())?
            .get(0);
        let mut a = members(&stored);
        let mut b = cfg.members.clone();
        a.sort_unstable();
        b.sort_unstable();
        if a != b {
            return Err(format!(
                "configuration {} is recorded as {a:?}, not {b:?}",
                cfg.version
            ));
        }
    }
    let n = t
        .execute(
            "UPDATE pressagio.lane_membership SET seq = $1, version = $2, phase = $3 \
             WHERE seq = $4",
            &[
                &(m.seq as i64),
                &(m.config.version as i64),
                &m.phase.as_str(),
                &(m.seq as i64 - 1),
            ],
        )
        .await
        .map_err(|e| e.to_string())?;
    if n != 1 {
        return Err("the membership changed under the coordinator".into());
    }
    t.commit().await.map_err(|e| e.to_string())
}

/// Step 1: no Gate session is left on a view older than `seq` — a grace period for the
/// sessions to move on (they set up again at their next statement), then terminate the holders
/// of every older membership lock and take each exclusively (as the epoch fence).
async fn fence_views_before(c: &Client, seq: u64, grace: Duration) -> Result<(u64, u64), String> {
    let start = Since::now();
    let held = || async {
        c.query(
            "SELECT DISTINCT l.objid::int8 FROM pg_locks l WHERE l.locktype = 'advisory' \
             AND l.objsubid = 1 AND l.classid::int8 = $1 AND l.objid::int8 < $2",
            &[&MEMBERSHIP_NAMESPACE, &(seq as i64)],
        )
        .await
        .map(|rows| {
            rows.iter()
                .map(|r| r.get::<_, i64>(0))
                .collect::<Vec<i64>>()
        })
        .map_err(|e| e.to_string())
    };
    let mut keys = held().await?;
    while !keys.is_empty() && start.elapsed() < grace {
        tokio::time::sleep(Duration::from_millis(20)).await;
        keys = held().await?;
    }
    let mut terminated = 0;
    for objid in keys {
        let key = membership_lock_key(objid as u64);
        terminated += c
            .query(
                "SELECT pg_terminate_backend(l.pid) FROM pg_locks l \
                 WHERE l.locktype = 'advisory' AND l.pid <> pg_backend_pid() \
                   AND ((l.classid::int8 << 32) | l.objid::int8) = $1 AND l.objsubid = 1",
                &[&key],
            )
            .await
            .map_err(|e| e.to_string())?
            .len() as u64;
        c.execute("SELECT pg_advisory_lock($1)", &[&key])
            .await
            .map_err(|e| e.to_string())?;
        c.execute("SELECT pg_advisory_unlock($1)", &[&key])
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok((start.ms(), terminated))
}

/// A Gate link to one lane's announcer (the coordinator's own: owner backend 0).
struct Link {
    r: tokio::net::tcp::OwnedReadHalf,
    w: tokio::net::tcp::OwnedWriteHalf,
    buf: BytesMut,
}

impl Link {
    async fn open(addrs: &[String]) -> std::io::Result<Link> {
        let mut last = std::io::Error::other("no address");
        for a in addrs {
            match tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(a)).await {
                Ok(Ok(s)) => {
                    s.set_nodelay(true)?;
                    let (r, w) = s.into_split();
                    let mut l = Link {
                        r,
                        w,
                        buf: BytesMut::new(),
                    };
                    l.send(&Msg::GateHello {
                        version: PROTOCOL_VERSION,
                    })
                    .await?;
                    match tokio::time::timeout(Duration::from_secs(2), l.recv()).await {
                        Ok(Ok(Msg::GateWelcome { .. })) => return Ok(l),
                        // A standby does not welcome: try the next address.
                        _ => last = std::io::Error::other(format!("{a}: no GATE_WELCOME")),
                    }
                }
                Ok(Err(e)) => last = e,
                Err(_) => last = std::io::Error::other(format!("{a}: connect timeout")),
            }
        }
        Err(last)
    }

    async fn send(&mut self, m: &Msg) -> std::io::Result<()> {
        self.w.write_all(&encoded(m)).await
    }

    async fn recv(&mut self) -> std::io::Result<Msg> {
        read_msg(&mut self.r, &mut self.buf).await
    }
}

/// Drain one lane, until it answers (a lane that is down is waited for: its next incarnation
/// ends every omen of the old epoch).
async fn drain(addrs: Vec<String>) {
    loop {
        let r = async {
            let mut l = Link::open(&addrs).await?;
            l.send(&Msg::Drain { req: 1 }).await?;
            loop {
                if let Msg::Drained { req: 1 } = l.recv().await? {
                    return Ok::<(), std::io::Error>(());
                }
            }
        }
        .await;
        if r.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Step 3 at one lane: register `CFG(V)`; once released, resolve it (it commits nothing).
async fn cfg(
    lane: LaneId,
    addrs: Vec<String>,
    notice: ConfigNotice,
    ev: mpsc::UnboundedSender<CoordEvent>,
) {
    loop {
        let mut registered = false;
        let r = async {
            let mut l = Link::open(&addrs).await?;
            l.send(&Msg::RegisterConfig {
                req: 1,
                notice: notice.clone(),
            })
            .await?;
            let (epoch, id) = loop {
                match l.recv().await? {
                    Msg::Registered { req: 1, result } => {
                        break result.map_err(std::io::Error::other)?;
                    }
                    _ => continue,
                }
            };
            registered = true;
            let _ = ev.send(CoordEvent::CfgRegistered(lane));
            loop {
                match l.recv().await? {
                    Msg::Release { epoch: e, id: i } if e == epoch && i == id => break,
                    Msg::GateEpoch { epoch: e } if e != epoch => {
                        return Err(std::io::Error::other("the lane changed epoch"));
                    }
                    _ => continue,
                }
            }
            l.send(&Msg::Resolve {
                epoch,
                id,
                all: false,
            })
            .await?;
            let _ = ev.send(CoordEvent::CfgReleased(lane));
            // Keep the link until the Resolve is written out.
            l.w.flush().await?;
            Ok::<(), std::io::Error>(())
        }
        .await;
        match r {
            Ok(()) => return,
            Err(e) => {
                if registered {
                    let _ = ev.send(CoordEvent::CfgLost(lane));
                }
                eprintln!("pressagio announcers: CFG at lane {lane}: {e}; again");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn change(c: &Client, o: &Options) -> Result<(), String> {
    // A second connection for the commits (transactions need `&mut`).
    let (mut tx_client, conn) = tokio_postgres::connect(&o.url, NoTls)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    tokio::spawn(conn);
    // One coordinator at a time.
    let me = membership_lock_key(0xFFFF_FFFF);
    let got: bool = c
        .query_one("SELECT pg_try_advisory_lock($1)", &[&me])
        .await
        .map_err(|e| e.to_string())?
        .get(0);
    if !got {
        return Err("another coordinator is running".into());
    }
    let current = load(c).await?;
    let started = Since::now();
    let mut coord = if o.cmd == "replace" {
        c.execute(
            "INSERT INTO pressagio.announcer (lane, addrs) VALUES ($1, $2) \
             ON CONFLICT (lane) DO UPDATE SET addrs = EXCLUDED.addrs",
            &[&(o.new as i32), &o.new_addrs],
        )
        .await
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO pressagio.lane_epoch (lane) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&(o.new as i32)],
        )
        .await
        .map_err(|e| e.to_string())?;
        Coordinator::replace(&current, o.old, o.new).map_err(|e| format!("{e:?}"))?
    } else {
        match Coordinator::resume(&current) {
            Some(k) => k,
            None => {
                println!(
                    "membership is stable (seq {}): nothing to resume",
                    current.seq
                );
                return Ok(());
            }
        }
    };
    let table = addrs_table(c).await?;
    let addrs_of = |l: LaneId| -> Vec<String> {
        match (o.sequencers.get(l as usize), table.get(&l)) {
            (_, Some(a)) if l == o.new && !o.new_addrs.is_empty() => lanes_of(a).concat(),
            (Some(a), _) => a.clone(),
            (None, Some(a)) => lanes_of(a).concat(),
            (None, None) => vec![],
        }
    };
    let target = coord.membership().clone();
    let notice = ConfigNotice {
        version: target.config.version,
        members: target
            .config
            .members
            .iter()
            .map(|l| LaneMember {
                lane: *l,
                addrs: addrs_of(*l).join(","),
            })
            .collect(),
        previous: target
            .previous
            .as_ref()
            .map(|p| p.members.clone())
            .unwrap_or_default(),
        k: Tick(0),
    };
    for l in &target.config.members {
        if addrs_of(*l).is_empty() {
            return Err(format!("no address for lane {l} (--sequencers)"));
        }
    }
    println!(
        "change: version {} lanes {:?} -> version {} lanes {:?} (from seq {} phase {})",
        target.previous.as_ref().map_or(0, |p| p.version),
        target
            .previous
            .as_ref()
            .map(|p| p.members.clone())
            .unwrap_or_default(),
        target.config.version,
        target.config.members,
        current.seq,
        current.phase.as_str()
    );
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<CoordEvent>();
    let mut running: HashSet<(u8, LaneId)> = HashSet::new();
    let mut step_start = Since::now();
    let mut cfg_tasks = Vec::new();
    while !coord.is_done() {
        let actions = coord.actions();
        let mut inline = None;
        for a in actions {
            match a {
                CoordAction::Commit(m) => {
                    inline = Some(CoordAction::Commit(m));
                    break;
                }
                CoordAction::FenceViewsBefore(s) => {
                    inline = Some(CoordAction::FenceViewsBefore(s));
                    break;
                }
                CoordAction::Drain(l) => {
                    if running.insert((0, l)) {
                        let (tx, addrs) = (ev_tx.clone(), addrs_of(l));
                        tokio::spawn(async move {
                            drain(addrs).await;
                            let _ = tx.send(CoordEvent::Drained(l));
                        });
                    }
                }
                CoordAction::RegisterCfg(l) => {
                    if running.insert((1, l)) {
                        cfg_tasks.push(tokio::spawn(cfg(
                            l,
                            addrs_of(l),
                            notice.clone(),
                            ev_tx.clone(),
                        )));
                    }
                }
                // Followed by the task that registered it.
                CoordAction::AwaitCfgRelease(_) => {}
            }
        }
        match inline {
            Some(CoordAction::Commit(m)) => {
                commit(&mut tx_client, &m).await?;
                println!(
                    "step commit seq={} phase={} version={} lanes={:?} ({} ms)",
                    m.seq,
                    m.phase.as_str(),
                    m.config.version,
                    m.config.members,
                    step_start.ms()
                );
                step_start = Since::now();
                coord.on(CoordEvent::Committed);
            }
            Some(CoordAction::FenceViewsBefore(s)) => {
                let (ms, n) = fence_views_before(c, s, o.grace).await?;
                println!("step fence views before seq={s} (waited {ms} ms, terminated {n})");
                step_start = Since::now();
                coord.on(CoordEvent::Fenced);
            }
            _ => {
                let Some(ev) = ev_rx.recv().await else {
                    return Err("coordinator tasks gone".into());
                };
                match ev {
                    CoordEvent::Drained(l) => {
                        println!("step drain lane={l} ({} ms)", step_start.ms())
                    }
                    CoordEvent::CfgRegistered(l) => println!(
                        "step register CFG({}) lane={l} ({} ms)",
                        notice.version,
                        step_start.ms()
                    ),
                    CoordEvent::CfgReleased(l) => {
                        println!("step CFG released lane={l} ({} ms)", step_start.ms())
                    }
                    CoordEvent::CfgLost(l) => println!("step CFG lost lane={l}"),
                    _ => {}
                }
                coord.on(ev);
            }
        }
    }
    // The registrations not released yet are resolved by their task, or by the announcer
    // when this link goes away.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        for t in cfg_tasks {
            let _ = t.await;
        }
    })
    .await;
    println!("done in {} ms", started.ms());
    Ok(())
}
