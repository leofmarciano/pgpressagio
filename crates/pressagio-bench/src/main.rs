//! `pressagio-bench`: open-loop load generator with an online history checker, and a
//! differential tester (Edge vs direct).
//!
//! Every key of table `kv` holds a version counter that only writers increment (`ver = ver + 1
//! RETURNING ver`). The checker is online and needs O(keys) memory, so runs of 1e8+ reads are
//! possible:
//!
//! * before a read is sent it loads `acked[k]`, the largest version whose write was
//!   acknowledged before the read started; the read must return at least that (no stale read);
//! * after the reply it loads `started[k]`, the number of writes to `k` begun so far; the read
//!   must return at most that (no value from the future).
//!
//! Open loop: one dispatcher thread emits operations at their *intended* start instants
//! (constant arrival rate, high-resolution sleep + spin) into a bounded queue; connection tasks
//! take them from the queue. Latency is measured from the intended start (no coordinated
//! omission); an operation that finds the queue full is counted as dropped (like k6's
//! `dropped_iterations`) and a run with drops is not a valid latency point.
//!
//! ```text
//! pressagio-bench setup --url URL --keys N [--no-track] [--payload BYTES]
//! pressagio-bench run --read-url URL[|URL...] [--write-url URL[|URL...]] --rate OPS
//!       --duration S [--warmup S] [--conns N] [--keys N] [--write-ratio F]
//!       [--dist uniform|zipf:S] [--max-reads N] [--simple] [--redis URL --ttl-ms MS [--redis-ttl-only]]
//!       [--op-timeout-ms MS] [--metrics HOST:PORT[,HOST:PORT]] [--label L] [--out FILE]
//! pressagio-bench diff --edge URL --direct URL [--steps N] [--seed N] [--metrics HOST:PORT]
//! pressagio-bench chaos [--max-reads N] [--duration S] [--out DIR] [--bin-dir DIR]
//!       [--pg-hostport HOST:PORT] [--pg-url URL] [--conns N] [--drop-ppm N] [--gap-min S]
//!       [--gap-span S] [--seed N]   (one Gate, two Edges and a fault injector; see chaos.rs)
//! pressagio-bench hit --url URL [--conns N] [--duration S] [--keys N] [--pid PID]   (closed loop)
//! pressagio-bench fake-pg --listen HOST:PORT   (the floor `hit` is compared against)
//! pressagio-bench fanout --mode direct|pods ...   (many simulated Edges; see fanout.rs)
//! ```

mod chaos;
mod closed;
mod fanout;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;
use pressagio_core::clock::{Clock, OsClock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls, Statement};

fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
}

fn now() -> u64 {
    OsClock.read().raw
}

#[derive(Clone, Debug)]
struct Args(Vec<String>);

impl Args {
    fn get(&self, name: &str) -> Option<String> {
        let i = self.0.iter().position(|a| a == name)?;
        self.0.get(i + 1).cloned()
    }
    fn has(&self, name: &str) -> bool {
        self.0.iter().any(|a| a == name)
    }
    fn str(&self, name: &str, default: &str) -> String {
        self.get(name).unwrap_or_else(|| default.to_string())
    }
    fn num<T: std::str::FromStr>(&self, name: &str, default: T) -> T {
        self.get(name)
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }
}

/// xorshift64*: deterministic per worker, no dependency.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

/// Key distribution: uniform or Zipf(s) over 1..=keys (inverse CDF by binary search).
enum Dist {
    Uniform(u64),
    Zipf(Vec<f64>),
}

impl Dist {
    fn parse(spec: &str, keys: u64) -> Dist {
        match spec.strip_prefix("zipf:") {
            Some(s) => {
                let s: f64 = s.parse().expect("zipf exponent");
                let mut cdf = Vec::with_capacity(keys as usize);
                let mut acc = 0.0;
                for i in 1..=keys {
                    acc += 1.0 / (i as f64).powf(s);
                    cdf.push(acc);
                }
                for c in &mut cdf {
                    *c /= acc;
                }
                Dist::Zipf(cdf)
            }
            None => Dist::Uniform(keys),
        }
    }
    fn sample(&self, r: &mut Rng) -> u64 {
        match self {
            Dist::Uniform(n) => r.next() % n + 1,
            Dist::Zipf(cdf) => {
                let u = r.unit();
                (cdf.partition_point(|c| *c < u) as u64 + 1).min(cdf.len() as u64)
            }
        }
    }
}

struct Shared {
    acked: Vec<AtomicU64>,
    started: Vec<AtomicU64>,
    stale: AtomicU64,
    future: AtomicU64,
    checked: AtomicU64,
    reads_total: AtomicU64,
    ops_done: AtomicU64,
    dropped: AtomicU64,
    stop: AtomicBool,
    first_stale: std::sync::Mutex<Option<String>>,
    /// Write stalls, reported for quorum membership changes: the protocol-clock time of the
    /// last acknowledged write, the longest gap between two consecutive acknowledgements (any
    /// connection), and every gap above [`STALL_NS`] with the UNIX time (ms) it ended.
    last_write_ack: AtomicU64,
    max_write_gap: AtomicU64,
    write_stalls: std::sync::Mutex<Vec<(u64, u64)>>,
}

/// A gap between write acknowledgements longer than this is listed (`write_stalls`).
const STALL_NS: u64 = 100_000_000;

impl Shared {
    fn write_acked(&self) {
        let t = now();
        let prev = self.last_write_ack.swap(t, Ordering::AcqRel);
        if prev == 0 || t <= prev {
            return;
        }
        let gap = t - prev;
        self.max_write_gap.fetch_max(gap, Ordering::Relaxed);
        if gap > STALL_NS {
            let unix_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let mut v = self.write_stalls.lock().expect("stalls");
            if v.len() < 10_000 {
                v.push((unix_ms, gap / 1_000_000));
            }
        }
    }
}

struct Report {
    reads: Histogram<u64>,
    writes: Histogram<u64>,
    errors: u64,
    read_errors: u64,
    write_errors: u64,
    timeouts: u64,
}

impl Report {
    fn new() -> Report {
        Report {
            reads: Histogram::new_with_bounds(1_000, 120_000_000_000, 3).expect("hist"),
            writes: Histogram::new_with_bounds(1_000, 120_000_000_000, 3).expect("hist"),
            errors: 0,
            read_errors: 0,
            write_errors: 0,
            timeouts: 0,
        }
    }
    fn merge(&mut self, o: &Report) {
        self.reads.add(&o.reads).expect("merge");
        self.writes.add(&o.writes).expect("merge");
        self.errors += o.errors;
        self.read_errors += o.read_errors;
        self.write_errors += o.write_errors;
        self.timeouts += o.timeouts;
    }
}

#[derive(Clone)]
struct RunCfg {
    read_urls: Vec<String>,
    write_urls: Vec<String>,
    redis: Option<String>,
    /// Delete the cached key after each acknowledged write (invalidation in the app).
    redis_invalidate: bool,
    ttl_ms: u64,
    simple: bool,
    rate: f64,
    duration: Duration,
    warmup: Duration,
    conns: usize,
    keys: u64,
    write_ratio: f64,
    dist: String,
    max_reads: u64,
    op_timeout: Duration,
}

async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    let (client, conn) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

struct Conn {
    client: Client,
    read: Option<Statement>,
    write: Option<Statement>,
}

const READ_SQL: &str = "SELECT ver FROM kv WHERE id = $1";
const WRITE_SQL: &str = "UPDATE kv SET ver = ver + 1 WHERE id = $1 RETURNING ver";

impl Conn {
    async fn open(url: &str, simple: bool) -> Result<Conn, tokio_postgres::Error> {
        let client = connect(url).await?;
        let (read, write) = if simple {
            (None, None)
        } else {
            (
                Some(client.prepare(READ_SQL).await?),
                Some(client.prepare(WRITE_SQL).await?),
            )
        };
        Ok(Conn {
            client,
            read,
            write,
        })
    }

    async fn read(&self, k: u64) -> Result<Option<i64>, tokio_postgres::Error> {
        match &self.read {
            Some(st) => Ok(self
                .client
                .query_opt(st, &[&(k as i32)])
                .await?
                .map(|r| r.get(0))),
            None => simple_ver(&self.client, &format!("SELECT ver FROM kv WHERE id = {k}")).await,
        }
    }

    async fn write(&self, k: u64) -> Result<Option<i64>, tokio_postgres::Error> {
        match &self.write {
            Some(st) => Ok(self
                .client
                .query_opt(st, &[&(k as i32)])
                .await?
                .map(|r| r.get(0))),
            None => {
                simple_ver(
                    &self.client,
                    &format!("UPDATE kv SET ver = ver + 1 WHERE id = {k} RETURNING ver"),
                )
                .await
            }
        }
    }
}

async fn simple_ver(c: &Client, sql: &str) -> Result<Option<i64>, tokio_postgres::Error> {
    for m in c.simple_query(sql).await? {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            return Ok(r.get(0).and_then(|v| v.parse().ok()));
        }
    }
    Ok(None)
}

#[derive(Default)]
struct Clients {
    read: Option<Conn>,
    write: Option<Conn>,
    redis: Option<redis::aio::MultiplexedConnection>,
}

enum OpError {
    Read,
    Write,
}

async fn read_op(
    cfg: &RunCfg,
    sh: &Shared,
    c: &mut Clients,
    url: &str,
    k: u64,
) -> Result<(), OpError> {
    let lo = sh.acked[k as usize].load(Ordering::SeqCst);
    let ver = if let Some(redis_url) = &cfg.redis {
        if c.redis.is_none() {
            let cl = redis::Client::open(redis_url.as_str()).map_err(|_| OpError::Read)?;
            c.redis = Some(
                cl.get_multiplexed_async_connection()
                    .await
                    .map_err(|_| OpError::Read)?,
            );
        }
        let r = c.redis.as_mut().expect("redis");
        let key = format!("kv:{k}");
        let cached: Option<i64> = redis::cmd("GET")
            .arg(&key)
            .query_async(r)
            .await
            .map_err(|_| OpError::Read)?;
        match cached {
            Some(v) => Some(v),
            None => {
                let v = pg_read(cfg, c, url, k).await?;
                if let Some(v) = v {
                    let r = c.redis.as_mut().expect("redis");
                    let _: Result<(), _> = redis::cmd("SET")
                        .arg(&key)
                        .arg(v)
                        .arg("PX")
                        .arg(cfg.ttl_ms)
                        .query_async(r)
                        .await;
                }
                v
            }
        }
    } else {
        pg_read(cfg, c, url, k).await?
    };
    let hi = sh.started[k as usize].load(Ordering::SeqCst);
    let Some(v) = ver else {
        return Err(OpError::Read);
    };
    let v = v as u64;
    sh.checked.fetch_add(1, Ordering::Relaxed);
    if v < lo && sh.stale.fetch_add(1, Ordering::Relaxed) == 0 {
        *sh.first_stale.lock().expect("lock") = Some(format!(
            "key {k}: read version {v} via {}, but {lo} was acknowledged before the read started",
            redact(url)
        ));
    }
    if v > hi {
        sh.future.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

async fn pg_read(cfg: &RunCfg, c: &mut Clients, url: &str, k: u64) -> Result<Option<i64>, OpError> {
    if c.read.is_none() {
        c.read = Some(
            Conn::open(url, cfg.simple)
                .await
                .map_err(|_| OpError::Read)?,
        );
    }
    match c.read.as_ref().expect("conn").read(k).await {
        Ok(v) => Ok(v),
        Err(e) => {
            if std::env::var_os("PRESSAGIO_BENCH_DEBUG").is_some() {
                eprintln!("read error: {e:?}");
            }
            c.read = None;
            Err(OpError::Read)
        }
    }
}

async fn write_op(
    cfg: &RunCfg,
    sh: &Shared,
    c: &mut Clients,
    url: &str,
    k: u64,
) -> Result<(), OpError> {
    if c.write.is_none() {
        c.write = Some(
            Conn::open(url, cfg.simple)
                .await
                .map_err(|_| OpError::Write)?,
        );
    }
    sh.started[k as usize].fetch_add(1, Ordering::SeqCst);
    match c.write.as_ref().expect("conn").write(k).await {
        Ok(Some(v)) => {
            if cfg.redis.is_some()
                && cfg.redis_invalidate
                && let Some(r) = c.redis.as_mut()
            {
                let _: Result<(), _> = redis::cmd("DEL")
                    .arg(format!("kv:{k}"))
                    .query_async(r)
                    .await;
            }
            sh.acked[k as usize].fetch_max(v as u64, Ordering::SeqCst);
            sh.write_acked();
            Ok(())
        }
        Ok(None) => Err(OpError::Write),
        Err(e) => {
            if std::env::var_os("PRESSAGIO_BENCH_DEBUG").is_some() {
                eprintln!("write error: {e:?}");
            }
            c.write = None;
            Err(OpError::Write)
        }
    }
}

/// Open-loop dispatcher: a dedicated OS thread that releases one ticket (the intended start)
/// per arrival. `std::thread::sleep` to 200 µs before the instant, then spin.
fn dispatcher(
    rate: f64,
    t0: u64,
    end: u64,
    tx: async_channel::Sender<u64>,
    sh: Arc<Shared>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let interval = 1e9 / rate;
        let mut i: u64 = 0;
        loop {
            let intended = t0 + (i as f64 * interval) as u64;
            if intended >= end || sh.stop.load(Ordering::Relaxed) {
                break;
            }
            let n = now();
            if intended > n + 300_000 {
                std::thread::sleep(Duration::from_nanos(intended - n - 200_000));
            }
            while now() < intended {
                std::hint::spin_loop();
            }
            match tx.try_send(intended) {
                Ok(()) => {}
                Err(async_channel::TrySendError::Full(_)) => {
                    sh.dropped.fetch_add(1, Ordering::Relaxed);
                }
                Err(async_channel::TrySendError::Closed(_)) => break,
            }
            i += 1;
        }
        tx.close();
    })
}

async fn worker(
    cfg: Arc<RunCfg>,
    sh: Arc<Shared>,
    id: usize,
    warm_end: u64,
    end: u64,
    tickets: Option<async_channel::Receiver<u64>>,
) -> Report {
    let mut rep = Report::new();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ ((id as u64 + 1) * 0x1000_0000_01b3));
    let dist = Dist::parse(&cfg.dist, cfg.keys);
    let mut clients = Clients::default();
    let read_url = cfg.read_urls[id % cfg.read_urls.len()].clone();
    let write_url = cfg.write_urls[id % cfg.write_urls.len()].clone();
    loop {
        if sh.stop.load(Ordering::Relaxed) {
            break;
        }
        let intended = match &tickets {
            Some(rx) => match rx.recv().await {
                Ok(t) => t,
                Err(_) => break,
            },
            None => {
                let n = now();
                if n >= end {
                    break;
                }
                n
            }
        };
        let k = dist.sample(&mut rng);
        let is_write = rng.unit() < cfg.write_ratio;
        let op = async {
            if is_write {
                write_op(&cfg, &sh, &mut clients, &write_url, k).await
            } else {
                read_op(&cfg, &sh, &mut clients, &read_url, k).await
            }
        };
        let r = match tokio::time::timeout(cfg.op_timeout, op).await {
            Ok(r) => r.map_err(Some),
            Err(_) => Err(None),
        };
        if matches!(r, Err(None)) {
            // The connection may be wedged (SIGSTOP of a proxy): drop it.
            if is_write {
                clients.write = None;
            } else {
                clients.read = None;
            }
        }
        let done = now();
        let failed = r.is_err();
        sh.ops_done.fetch_add(1, Ordering::Relaxed);
        if intended >= warm_end {
            match r {
                Ok(()) => {
                    let lat = done.saturating_sub(intended).max(1_000);
                    let h = if is_write {
                        &mut rep.writes
                    } else {
                        &mut rep.reads
                    };
                    h.saturating_record(lat);
                }
                Err(e) => {
                    rep.errors += 1;
                    match e {
                        None => rep.timeouts += 1,
                        Some(OpError::Read) => rep.read_errors += 1,
                        Some(OpError::Write) => rep.write_errors += 1,
                    }
                }
            }
            if !is_write {
                let total = sh.reads_total.fetch_add(1, Ordering::Relaxed) + 1;
                if cfg.max_reads > 0 && total >= cfg.max_reads {
                    sh.stop.store(true, Ordering::Relaxed);
                }
            }
        }
        if failed {
            // Do not spin against a dead endpoint (chaos runs).
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    rep
}

fn pct(h: &Histogram<u64>) -> serde_json::Value {
    let us = |v: u64| (v as f64 / 1000.0 * 10.0).round() / 10.0;
    serde_json::json!({
        "count": h.len(),
        "p50_us": us(h.value_at_quantile(0.50)),
        "p90_us": us(h.value_at_quantile(0.90)),
        "p99_us": us(h.value_at_quantile(0.99)),
        "p999_us": us(h.value_at_quantile(0.999)),
        "max_us": us(h.max()),
        "mean_us": us(h.mean() as u64),
    })
}

/// `GET /metrics` of a Gate or Edge, as `name -> value`.
async fn scrape(addr: &str) -> std::collections::BTreeMap<String, f64> {
    let mut out = std::collections::BTreeMap::new();
    let Ok(Ok(mut s)) =
        tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr)).await
    else {
        return out;
    };
    let _ = s
        .write_all(b"GET /metrics HTTP/1.0\r\nhost: x\r\n\r\n")
        .await;
    let mut body = String::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), s.read_to_string(&mut body)).await;
    for line in body.lines() {
        let mut it = line.split_whitespace();
        if let (Some(k), Some(v)) = (it.next(), it.next())
            && let Ok(v) = v.parse::<f64>()
        {
            out.insert(k.to_string(), v);
        }
    }
    out
}

async fn scrape_all(addrs: &[String]) -> std::collections::BTreeMap<String, f64> {
    let mut total = std::collections::BTreeMap::new();
    for a in addrs {
        for (k, v) in scrape(a).await {
            *total.entry(k).or_insert(0.0) += v;
        }
    }
    total
}

fn split_urls(s: &str) -> Vec<String> {
    s.split('|')
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(str::to_string)
        .collect()
}

/// A connection string with its password replaced, for messages and result files.
fn redact(url: &str) -> String {
    let mut out: Vec<String> = Vec::new();
    for part in url.split(' ') {
        match part.split_once('=') {
            Some((k, _)) if k.eq_ignore_ascii_case("password") => out.push(format!("{k}=REDACTED")),
            _ => out.push(part.to_string()),
        }
    }
    let s = out.join(" ");
    // URL form: scheme://user:password@host
    match (s.find("://"), s.find('@')) {
        (Some(i), Some(at)) if at > i => match s[i + 3..at].split_once(':') {
            Some((user, _)) => format!("{}{user}:REDACTED{}", &s[..i + 3], &s[at..]),
            None => s,
        },
        _ => s,
    }
}

/// `run`: the open-loop checker; exits non-zero on any stale or future read.
async fn run(a: Args) {
    let out = checker(&a).await;
    let s = serde_json::to_string_pretty(&out).expect("json");
    match a.get("--out") {
        Some(p) => std::fs::write(&p, &s).expect("write --out"),
        None => println!("{s}"),
    }
    if out["stale_reads"].as_u64().unwrap_or(0) > 0 || out["future_reads"].as_u64().unwrap_or(0) > 0
    {
        std::process::exit(1);
    }
}

/// One checker run as configured by `a` (the `run` options); returns the result document.
async fn checker(a: &Args) -> serde_json::Value {
    let read = a.get("--read-url").expect("--read-url");
    let read_urls = split_urls(&read);
    let cfg = Arc::new(RunCfg {
        write_urls: split_urls(&a.get("--write-url").unwrap_or_else(|| read.clone())),
        read_urls,
        redis: a.get("--redis"),
        redis_invalidate: !a.has("--redis-ttl-only"),
        ttl_ms: a.num("--ttl-ms", 1000),
        simple: a.has("--simple"),
        rate: a.num("--rate", 1000.0),
        duration: Duration::from_secs_f64(a.num("--duration", 10.0)),
        warmup: Duration::from_secs_f64(a.num("--warmup", 2.0)),
        conns: a.num("--conns", 16),
        keys: a.num("--keys", 10_000),
        write_ratio: a.num("--write-ratio", 0.01),
        dist: a.str("--dist", "zipf:0.99"),
        max_reads: a.num("--max-reads", 0),
        op_timeout: Duration::from_millis(a.num("--op-timeout-ms", 10_000)),
    });
    let metrics: Vec<String> = a
        .get("--metrics")
        .map(|m| m.split(',').map(str::to_string).collect())
        .unwrap_or_default();
    // The checker's state starts from the database's current versions (rows may have been
    // written by an earlier run): read them through the first write URL.
    let admin = connect(&cfg.write_urls[0])
        .await
        .expect("connect write url");
    let rows = admin
        .query("SELECT id, ver FROM kv", &[])
        .await
        .expect("read versions");
    let n = cfg.keys as usize + 1;
    let sh = Arc::new(Shared {
        acked: (0..n).map(|_| AtomicU64::new(0)).collect(),
        started: (0..n).map(|_| AtomicU64::new(0)).collect(),
        stale: AtomicU64::new(0),
        future: AtomicU64::new(0),
        checked: AtomicU64::new(0),
        reads_total: AtomicU64::new(0),
        ops_done: AtomicU64::new(0),
        dropped: AtomicU64::new(0),
        stop: AtomicBool::new(false),
        first_stale: std::sync::Mutex::new(None),
        last_write_ack: AtomicU64::new(0),
        max_write_gap: AtomicU64::new(0),
        write_stalls: std::sync::Mutex::new(Vec::new()),
    });
    for r in rows {
        let id: i32 = r.get(0);
        let ver: i64 = r.get(1);
        if (id as usize) < n {
            sh.acked[id as usize].store(ver as u64, Ordering::SeqCst);
            sh.started[id as usize].store(ver as u64, Ordering::SeqCst);
        }
    }
    drop(admin);
    if let Some(r) = &cfg.redis {
        let cl = redis::Client::open(r.as_str()).expect("redis url");
        let mut c = cl.get_multiplexed_async_connection().await.expect("redis");
        let _: () = redis::cmd("FLUSHALL")
            .query_async(&mut c)
            .await
            .expect("flush");
    }
    let m0 = scrape_all(&metrics).await;
    let t0 = now() + 200_000_000;
    let warm_end = t0 + cfg.warmup.as_nanos() as u64;
    let end = warm_end + cfg.duration.as_nanos() as u64;
    let (tickets, disp) = if cfg.rate > 0.0 {
        let (tx, rx) = async_channel::bounded::<u64>(cfg.conns * 64);
        (
            Some(rx),
            Some(dispatcher(cfg.rate, t0, end, tx, sh.clone())),
        )
    } else {
        (None, None)
    };
    let mut tasks = Vec::new();
    for id in 0..cfg.conns {
        tasks.push(tokio::spawn(worker(
            cfg.clone(),
            sh.clone(),
            id,
            warm_end,
            end,
            tickets.clone(),
        )));
    }
    drop(tickets);
    // Progress on stderr every 10 s.
    let progress = {
        let sh = sh.clone();
        tokio::spawn(async move {
            let mut last = 0;
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let done = sh.ops_done.load(Ordering::Relaxed);
                eprintln!(
                    "pressagio-bench: {} ops/s, reads checked {} stale {} future {} dropped {}",
                    (done - last) / 10,
                    sh.checked.load(Ordering::Relaxed),
                    sh.stale.load(Ordering::Relaxed),
                    sh.future.load(Ordering::Relaxed),
                    sh.dropped.load(Ordering::Relaxed),
                );
                last = done;
            }
        })
    };
    let mut rep = Report::new();
    for t in tasks {
        rep.merge(&t.await.expect("worker"));
    }
    sh.stop.store(true, Ordering::Relaxed);
    if let Some(d) = disp {
        let _ = d.join();
    }
    progress.abort();
    let elapsed = (now().saturating_sub(warm_end)).min(end - warm_end) as f64 / 1e9;
    let m1 = scrape_all(&metrics).await;
    let delta: serde_json::Map<String, serde_json::Value> = m1
        .iter()
        .filter(|(k, _)| {
            [
                "hits",
                "miss",
                "fills",
                "forwarded",
                "resyncs",
                "not_cacheable",
                "waits",
                "commit_",
                "release",
                "refresh",
                "lead_",
            ]
            .iter()
            .any(|w| k.contains(w))
        })
        .map(|(k, v)| {
            (
                k.clone(),
                serde_json::json!(v - m0.get(k).copied().unwrap_or(0.0)),
            )
        })
        .collect();
    let ok = rep.reads.len() + rep.writes.len();
    let out = serde_json::json!({
        "label": a.str("--label", ""),
        "target_rate": cfg.rate,
        "conns": cfg.conns,
        "keys": cfg.keys,
        "dist": cfg.dist,
        "write_ratio": cfg.write_ratio,
        "mode": if cfg.redis.is_some() && cfg.redis_invalidate { "redis-cache-aside+invalidate" } else if cfg.redis.is_some() { "redis-cache-aside-ttl" } else if cfg.simple { "simple" } else { "prepared" },
        "ttl_ms": cfg.redis.as_ref().map(|_| cfg.ttl_ms),
        "seconds": (elapsed * 100.0).round() / 100.0,
        "achieved_ops": (ok as f64 / elapsed.max(1e-9)).round(),
        "reads": pct(&rep.reads),
        "writes": pct(&rep.writes),
        "errors": rep.errors,
        "read_errors": rep.read_errors,
        "write_errors": rep.write_errors,
        "timeouts": rep.timeouts,
        "dropped": sh.dropped.load(Ordering::Relaxed),
        "checked_reads": sh.checked.load(Ordering::Relaxed),
        "stale_reads": sh.stale.load(Ordering::Relaxed),
        "future_reads": sh.future.load(Ordering::Relaxed),
        "first_stale": *sh.first_stale.lock().expect("lock"),
        "max_write_gap_ms": sh.max_write_gap.load(Ordering::Relaxed) / 1_000_000,
        "write_stalls": sh
            .write_stalls
            .lock()
            .expect("stalls")
            .iter()
            .map(|(at, ms)| serde_json::json!({"end_unix_ms": at, "gap_ms": ms}))
            .collect::<Vec<_>>(),
        "proxy_metrics_delta": delta,
    });
    eprintln!(
        "pressagio-bench: {} ops/s, read p50 {} us p99 {} us, write p50 {} us, checked {} stale {} future {} dropped {}",
        out["achieved_ops"],
        out["reads"]["p50_us"],
        out["reads"]["p99_us"],
        out["writes"]["p50_us"],
        out["checked_reads"],
        out["stale_reads"],
        out["future_reads"],
        out["dropped"]
    );
    out
}

async fn setup(a: Args) {
    let url = a.get("--url").expect("--url");
    let keys: i64 = a.num("--keys", 10_000);
    let payload: i32 = a.num("--payload", 100);
    let c = connect(&url).await.expect("connect");
    c.batch_execute(
        "CREATE TABLE IF NOT EXISTS kv (id int PRIMARY KEY, ver bigint NOT NULL, \
         tenant_id int NOT NULL, payload text NOT NULL)",
    )
    .await
    .expect("create kv");
    if !a.has("--no-track") {
        let tracked = c
            .query_opt(
                "SELECT 1 FROM pressagio.tracked WHERE root = 'kv'::regclass",
                &[],
            )
            .await
            .ok()
            .flatten()
            .is_some();
        if !tracked {
            c.execute("SELECT pressagio.track('kv', '{tenant_id}')", &[])
                .await
                .expect("track kv");
        }
    }
    c.execute(
        "INSERT INTO kv SELECT g, 0, g % 100, repeat('x', $2) FROM generate_series(1, $1::int8) g \
         ON CONFLICT (id) DO NOTHING",
        &[&keys, &payload],
    )
    .await
    .expect("fill kv");
    c.execute("DELETE FROM kv WHERE id > $1::int8", &[&keys])
        .await
        .expect("trim kv");
    c.batch_execute("ANALYZE kv").await.expect("analyze");
    eprintln!("pressagio-bench: kv ready with {keys} keys");
}

/// Raw bytes of one column, whatever its type (binary format in the extended protocol).
struct Raw(Option<Vec<u8>>);

impl<'a> postgres_types::FromSql<'a> for Raw {
    fn from_sql(
        _: &postgres_types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(Some(raw.to_vec())))
    }
    fn from_sql_null(
        _: &postgres_types::Type,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(None))
    }
    fn accepts(_: &postgres_types::Type) -> bool {
        true
    }
}

/// A result rendered for comparison: column names and type OIDs, then every value as raw
/// bytes (extended protocol, binary) or text (simple protocol), then the row count.
type Rendered = Result<Vec<String>, String>;

async fn extended(c: &Client, sql: &str, params: &[i64]) -> Rendered {
    let st = c
        .prepare(sql)
        .await
        .map_err(|e| format!("prepare: {}", code(&e)))?;
    // Bind each value with the width the server inferred for its parameter.
    let owned: Vec<Box<dyn postgres_types::ToSql + Sync>> = params
        .iter()
        .zip(st.params())
        .map(|(p, t)| -> Box<dyn postgres_types::ToSql + Sync> {
            match *t {
                postgres_types::Type::INT4 => Box::new(*p as i32),
                postgres_types::Type::INT2 => Box::new(*p as i16),
                _ => Box::new(*p),
            }
        })
        .collect();
    let ps: Vec<&(dyn postgres_types::ToSql + Sync)> = owned.iter().map(|b| b.as_ref()).collect();
    let rows = c
        .query(&st, &ps)
        .await
        .map_err(|e| format!("query: {}", code(&e)))?;
    let mut out = vec![
        st.columns()
            .iter()
            .map(|c| format!("{}:{}", c.name(), c.type_().oid()))
            .collect::<Vec<_>>()
            .join(","),
    ];
    for r in &rows {
        let mut line = Vec::new();
        for i in 0..r.len() {
            let v: Raw = r.get(i);
            line.push(match v.0 {
                None => "NULL".to_string(),
                Some(b) => b.iter().map(|x| format!("{x:02x}")).collect(),
            });
        }
        out.push(line.join("|"));
    }
    out.push(format!("rows={}", rows.len()));
    Ok(out)
}

async fn simple(c: &Client, sql: &str) -> Rendered {
    let msgs = c
        .simple_query(sql)
        .await
        .map_err(|e| format!("simple: {}", code(&e)))?;
    let mut out = Vec::new();
    for m in msgs {
        match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                let cols: Vec<String> = r.columns().iter().map(|c| c.name().to_string()).collect();
                let vals: Vec<String> = (0..r.len())
                    .map(|i| r.get(i).map_or("NULL".to_string(), |v| format!("{v:?}")))
                    .collect();
                out.push(format!("{}={}", cols.join(","), vals.join("|")));
            }
            tokio_postgres::SimpleQueryMessage::CommandComplete(n) => {
                out.push(format!("complete={n}"))
            }
            tokio_postgres::SimpleQueryMessage::RowDescription(cols) => out.push(format!(
                "desc={}",
                cols.iter().map(|c| c.name()).collect::<Vec<_>>().join(",")
            )),
            _ => out.push("other".into()),
        }
    }
    Ok(out)
}

fn code(e: &tokio_postgres::Error) -> String {
    e.code()
        .map_or_else(|| "io".to_string(), |c| c.code().to_string())
}

/// Differential test: the same statements through the Edge and directly against the database
/// must give identical results (every value byte-compared). Writes go through the Edge so the
/// cache is exercised and invalidated; each read runs twice on the Edge (fill, then hit).
async fn diff(a: Args) {
    let edge_url = a.get("--edge").expect("--edge");
    let direct_url = a.get("--direct").expect("--direct");
    let steps: u64 = a.num("--steps", 20_000);
    let mut rng = Rng(a.num("--seed", 7u64) | 1);
    let metrics: Vec<String> = a
        .get("--metrics")
        .map(|m| m.split(',').map(str::to_string).collect())
        .unwrap_or_default();
    let edge = connect(&edge_url).await.expect("edge");
    let direct = connect(&direct_url).await.expect("direct");
    edge.batch_execute(
        "DROP TABLE IF EXISTS diff_t; \
         CREATE TABLE diff_t (id bigint PRIMARY KEY, tenant_id int NOT NULL, name text, \
           flag bool, u uuid, amount numeric(12,2), created timestamptz, doc jsonb); \
         SELECT pressagio.track('diff_t', '{tenant_id,name}'); \
         INSERT INTO diff_t SELECT g, g % 7, 'n' || (g % 13), g % 2 = 0, \
           md5(g::text)::uuid, g * 1.25, '2026-01-01T00:00:00Z'::timestamptz + g * interval '1 hour', \
           jsonb_build_object('g', g) FROM generate_series(1, 200) g; \
         DROP TABLE IF EXISTS diff_e; \
         CREATE TABLE diff_e (id bigint PRIMARY KEY, t_id bigint NOT NULL, amount int NOT NULL, \
           note text); \
         SELECT pressagio.track('diff_e', '{t_id}', 0, '{amount}'); \
         INSERT INTO diff_e SELECT g, g % 200 + 1, (g * 37) % 1000 - 500, 'e' || (g % 5) \
           FROM generate_series(1, 600) g",
    )
    .await
    .expect("diff setup");
    let m0 = scrape_all(&metrics).await;
    // Parameters: `i` = an id, `t` = a tenant, `a` = an amount bound (ascending pairs).
    let reads: &[(&str, &str)] = &[
        ("SELECT * FROM diff_t WHERE id = $1", "i"),
        ("SELECT id, name, amount FROM diff_t WHERE id = $1", "i"),
        ("SELECT * FROM diff_t WHERE tenant_id = $1 ORDER BY id", "t"),
        (
            "SELECT id, flag, u FROM diff_t WHERE tenant_id = $1 AND id > $2 ORDER BY id LIMIT 5",
            "ti",
        ),
        ("SELECT id FROM diff_t WHERE name = 'n3' ORDER BY id", ""),
        ("SELECT * FROM diff_t ORDER BY id LIMIT 10 OFFSET 3", ""),
        ("SELECT created, doc FROM diff_t WHERE id = $1", "i"),
        ("SELECT count(*) FROM diff_t WHERE tenant_id = $1", "t"),
        (
            "SELECT d.id, e.id FROM diff_t d JOIN diff_t e ON e.id = d.id + 1 WHERE d.id = $1",
            "i",
        ),
        ("SELECT * FROM diff_t WHERE id = $1 FOR UPDATE", "i"),
        // IN lists, aggregates, joins with constant propagation, ranges, OR.
        (
            "SELECT * FROM diff_t WHERE id IN ($1, $2, 7) ORDER BY id",
            "ii",
        ),
        (
            "SELECT tenant_id, count(*), sum(amount), min(name), max(id) FROM diff_t \
             WHERE tenant_id IN ($1, 3) GROUP BY tenant_id ORDER BY tenant_id",
            "t",
        ),
        (
            "SELECT d.id, d.name, e.amount FROM diff_t d JOIN diff_e e ON e.t_id = d.id \
             WHERE d.id = $1 ORDER BY e.id",
            "i",
        ),
        (
            "SELECT e.id, d.tenant_id FROM diff_e e, diff_t d WHERE d.id = e.t_id \
             AND e.t_id IN ($1, 9) ORDER BY e.id",
            "i",
        ),
        (
            "SELECT id, amount FROM diff_e WHERE amount BETWEEN $1 AND $2 ORDER BY id",
            "aa",
        ),
        (
            "SELECT count(*), sum(amount) FROM diff_e WHERE amount > $1 AND amount <= $2",
            "aa",
        ),
        (
            "SELECT * FROM diff_t WHERE (id = $1 OR name = 'n4') AND tenant_id = 2 ORDER BY id",
            "i",
        ),
    ];
    let (mut compared, mut mismatches) = (0u64, 0u64);
    for step in 0..steps {
        if rng.below(4) == 0 {
            let id = rng.below(220) as i64 + 1;
            let w = match rng.below(8) {
                0 => format!(
                    "UPDATE diff_t SET name = 'n{}', amount = amount + 1 WHERE id = {id}",
                    rng.below(13)
                ),
                1 => format!(
                    "UPDATE diff_t SET tenant_id = {} WHERE id = {id}",
                    rng.below(7)
                ),
                2 => format!("DELETE FROM diff_t WHERE id = {id}"),
                3 => format!(
                    "INSERT INTO diff_t VALUES ({id}, {}, 'n{}', true, md5('{id}')::uuid, 1.5, now(), '{{}}') \
                     ON CONFLICT (id) DO UPDATE SET flag = NOT diff_t.flag",
                    rng.below(7),
                    rng.below(13)
                ),
                4 => format!(
                    "BEGIN; UPDATE diff_t SET doc = jsonb_build_object('s', {step}) WHERE tenant_id = {}; COMMIT",
                    rng.below(7)
                ),
                5 => format!(
                    "UPDATE diff_e SET amount = {} WHERE id = {}",
                    rng.below(1000) as i64 - 500,
                    rng.below(620) + 1
                ),
                6 => format!(
                    "UPDATE diff_e SET t_id = {} WHERE id = {}",
                    rng.below(220) + 1,
                    rng.below(620) + 1
                ),
                _ => {
                    let eid = rng.below(620) + 1;
                    format!(
                        "DELETE FROM diff_e WHERE id = {eid}; INSERT INTO diff_e VALUES ({eid}, {}, {}, 'w') \
                         ON CONFLICT (id) DO NOTHING",
                        rng.below(220) + 1,
                        rng.below(1000) as i64 - 500
                    )
                }
            };
            edge.batch_execute(&w).await.expect("write via edge");
        }
        let (sql, kinds) = reads[rng.below(reads.len() as u64) as usize];
        let lo = rng.below(1000) as i64 - 500;
        let mut bounds = [lo, lo + rng.below(120) as i64].into_iter();
        let params: Vec<i64> = kinds
            .chars()
            .map(|k| match k {
                't' => rng.below(7) as i64,
                'a' => bounds.next().expect("two bounds"),
                _ => rng.below(220) as i64 + 1,
            })
            .collect();
        let want = extended(&direct, sql, &params).await;
        for _ in 0..2 {
            let got = extended(&edge, sql, &params).await;
            compared += 1;
            if got != want {
                mismatches += 1;
                if mismatches <= 5 {
                    eprintln!(
                        "MISMATCH (extended) {sql} {params:?}\n  edge:   {got:?}\n  direct: {want:?}"
                    );
                }
            }
        }
        // The same statement with literals, simple protocol.
        let mut lit = sql.to_string();
        for (i, p) in params.iter().enumerate().rev() {
            lit = lit.replace(&format!("${}", i + 1), &p.to_string());
        }
        let want = simple(&direct, &lit).await;
        for _ in 0..2 {
            let got = simple(&edge, &lit).await;
            compared += 1;
            if got != want {
                mismatches += 1;
                if mismatches <= 5 {
                    eprintln!("MISMATCH (simple) {lit}\n  edge:   {got:?}\n  direct: {want:?}");
                }
            }
        }
    }
    let m1 = scrape_all(&metrics).await;
    let d = |k: &str| m1.get(k).copied().unwrap_or(0.0) - m0.get(k).copied().unwrap_or(0.0);
    let out = serde_json::json!({
        "steps": steps,
        "compared": compared,
        "mismatches": mismatches,
        "edge_hits": d("pressagio_edge_hits"),
        "edge_fills": d("pressagio_edge_fills"),
        "edge_miss_touched": d("pressagio_edge_miss_touched"),
        "edge_not_cacheable": d("pressagio_edge_not_cacheable"),
    });
    println!("{}", serde_json::to_string_pretty(&out).expect("json"));
    if mismatches > 0 {
        std::process::exit(1);
    }
}

#[tokio::main]
async fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = argv.first().cloned() else {
        eprintln!(
            "usage: pressagio-bench setup|run|diff|chaos|hit|fake-pg|fanout [options]  (see the crate docs)"
        );
        std::process::exit(2);
    };
    let a = Args(argv);
    match cmd.as_str() {
        "setup" => setup(a).await,
        "run" => run(a).await,
        "diff" => diff(a).await,
        "fanout" => fanout::fanout(a).await,
        "chaos" => chaos::chaos(a).await,
        "hit" => closed::hit(a).await,
        "fake-pg" => closed::fake_pg(a).await,
        _ => {
            eprintln!("unknown command {cmd}");
            std::process::exit(2);
        }
    }
}
