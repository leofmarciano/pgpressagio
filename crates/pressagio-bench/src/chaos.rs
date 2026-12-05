//! `chaos`: the online checker against one Gate and two Edges while a fault injector breaks
//! them.
//!
//! ```text
//! pressagio-bench chaos [--max-reads N] [--duration S] [--out DIR] [--bin-dir DIR]
//!       [--pg-hostport HOST:PORT] [--pg-url URL] [--conns N] [--drop-ppm N]
//!       [--gap-min S] [--gap-span S] [--seed N]
//! ```
//!
//! Starts `pressagio-gate` (SQL on 127.0.0.1:6543, stream on :7432, metrics on :9187) and two
//! `pressagio-edge` processes (:6432 and :6433, metrics :9188 and :9189) from `--bin-dir`
//! (default: the directory of this executable), against the PostgreSQL at `--pg-hostport` /
//! `--pg-url` with `sql/install.sql` applied. Then it runs the checker of `run` in closed loop
//! (`--conns` connections, 1 000 keys, Zipf 1.1, 5 % writes): reads through both Edges, writes
//! through both Edges and the Gate, so read-your-writes across Edges is checked too.
//!
//! Every `--gap-min`..`--gap-min + --gap-span` seconds one fault, chosen at random:
//! SIGSTOP/SIGCONT of the Gate or of an Edge (0.05–3 s); `kill -9` and restart of the Gate (a new
//! epoch) or of an Edge (it joins the stream mid-commit); `kill -9` of both Edges; DDL through the
//! Gate; DDL inside a transaction that writes. With `--drop-ppm N > 0` both Edges also drop
//! stream frames at random, which they must turn into a reset; that needs binaries built with
//! `--features chaos` (production builds refuse to start with the variable set).
//!
//! The run ends after `--max-reads` reads (attempted reads: failed ones are not checked) or
//! `--duration` seconds. Output in `--out`: `checker.json` (the `run` result), `events.log`
//! (every fault), `edge-totals.txt` (Edge counters summed across restarts, sampled every second,
//! so lower bounds) and the logs of the three processes. Exit code 1 on any stale or future
//! read.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rustix::process::{Pid, Signal, kill_process};

use crate::{Args, Rng, checker, connect, scrape, setup};

const GATE_SQL: &str = "127.0.0.1:6543";
const GATE_STREAM: &str = "127.0.0.1:7432";
const GATE_METRICS: &str = "127.0.0.1:9187";
/// (name, SQL port, metrics address) of the two Edges.
const EDGES: [(&str, u16, &str); 2] =
    [("a", 6432, "127.0.0.1:9188"), ("b", 6433, "127.0.0.1:9189")];

struct Cfg {
    bin: PathBuf,
    out: PathBuf,
    pg_hostport: String,
    pg_url: String,
    drop_ppm: u64,
}

impl Cfg {
    fn log(&self, name: &str) -> File {
        File::options()
            .create(true)
            .append(true)
            .open(self.out.join(name))
            .expect("open log file")
    }

    fn start_gate(&self) -> Child {
        let log = self.log("gate.log");
        Command::new(self.bin.join("pressagio-gate"))
            .env("PRESSAGIO_UPSTREAM", &self.pg_hostport)
            .env("PRESSAGIO_CONTROL_URL", &self.pg_url)
            .env("PRESSAGIO_GATE_LISTEN", GATE_SQL)
            .env("PRESSAGIO_STREAM_LISTEN", GATE_STREAM)
            .env("PRESSAGIO_GATE_METRICS", GATE_METRICS)
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("log"))
            .stderr(log)
            .spawn()
            .expect("start pressagio-gate")
    }

    fn start_edge(&self, i: usize) -> Child {
        let (name, port, metrics) = EDGES[i];
        let log = self.log(&format!("edge-{name}.log"));
        let mut c = Command::new(self.bin.join("pressagio-edge"));
        c.env("PRESSAGIO_EDGE_LISTEN", format!("127.0.0.1:{port}"))
            .env("PRESSAGIO_EDGE_METRICS", metrics)
            .env("PRESSAGIO_GATE", GATE_SQL)
            .env("PRESSAGIO_STREAM", GATE_STREAM)
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("log"))
            .stderr(log);
        if self.drop_ppm > 0 {
            c.env("PRESSAGIO_CHAOS_DROP_PPM", self.drop_ppm.to_string());
        }
        c.spawn().expect("start pressagio-edge")
    }
}

fn url(pass: &str, port: u16) -> String {
    format!("host=127.0.0.1 port={port} user=postgres password={pass} dbname=bench")
}

fn signal(c: &Child, s: Signal) {
    let _ = kill_process(Pid::from_child(c), s);
}

fn kill(c: &mut Child) {
    let _ = c.kill();
    let _ = c.wait();
}

struct Events(File);

impl Events {
    fn log(&mut self, msg: &str) {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let line = format!(
            "{:02}:{:02}:{:02} {msg}",
            secs / 3600 % 24,
            secs / 60 % 60,
            secs % 60
        );
        eprintln!("{line}");
        let _ = writeln!(self.0, "{line}");
    }
}

async fn wait_for_line(path: &Path, needle: &str, timeout: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if std::fs::read_to_string(path).is_ok_and(|s| s.contains(needle)) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Runs `sql` through the Gate, giving up after 20 s.
async fn through_gate(gate_url: &str, sql: &str) -> String {
    let run = async {
        let c = connect(gate_url).await.map_err(|e| e.to_string())?;
        c.batch_execute(sql).await.map_err(|e| e.to_string())
    };
    match tokio::time::timeout(Duration::from_secs(20), run).await {
        Ok(Ok(())) => "ok".into(),
        Ok(Err(e)) => format!("error: {e}"),
        Err(_) => "timed out".into(),
    }
}

/// Edge counters summed across restarts: a counter that goes down was reset by a restart.
#[derive(Default)]
struct Totals {
    last: BTreeMap<(usize, String), f64>,
    total: BTreeMap<String, f64>,
}

impl Totals {
    fn sample(&mut self, edge: usize, metrics: BTreeMap<String, f64>) {
        for (k, v) in metrics {
            let Some(name) = k.strip_prefix("pressagio_edge_") else {
                continue;
            };
            let tracked = matches!(
                name,
                "hits"
                    | "fills"
                    | "not_cacheable"
                    | "forwarded"
                    | "resyncs"
                    | "chaos_dropped_frames"
            ) || name.starts_with("miss_");
            if !tracked {
                continue;
            }
            let last = self.last.entry((edge, k.clone())).or_insert(0.0);
            if v < *last {
                *last = 0.0;
            }
            *self.total.entry(k).or_insert(0.0) += v - *last;
            *last = v;
        }
    }

    fn render(&self) -> String {
        self.total
            .iter()
            .map(|(k, v)| format!("{k} {v}\n"))
            .collect()
    }
}

pub(crate) async fn chaos(a: Args) {
    let pass = std::env::var("PGPASSWORD").unwrap_or_else(|_| "pressagio".into());
    let bin = a.get("--bin-dir").map(PathBuf::from).unwrap_or_else(|| {
        std::env::current_exe()
            .expect("current executable")
            .parent()
            .expect("executable directory")
            .to_path_buf()
    });
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let out = PathBuf::from(a.str("--out", &format!("target/chaos-{stamp}")));
    std::fs::create_dir_all(&out).expect("create --out");
    let cfg = Cfg {
        bin,
        out: out.clone(),
        pg_hostport: a.str("--pg-hostport", "127.0.0.1:55432"),
        pg_url: a.str("--pg-url", &url(&pass, 55432)),
        drop_ppm: a.num("--drop-ppm", 30),
    };
    let max_reads: u64 = a.num("--max-reads", 100_000_000);
    let gap_min: f64 = a.num("--gap-min", 2.0);
    let gap_span: f64 = a.num("--gap-span", 6.0);
    let mut rng = Rng(a.num("--seed", stamp) | 1);
    let mut events = Events(cfg.log("events.log"));
    let gate_url = url(&pass, 6543);
    let edge_urls = [url(&pass, EDGES[0].1), url(&pass, EDGES[1].1)];

    let mut gate = cfg.start_gate();
    if !wait_for_line(&out.join("gate.log"), "serving", Duration::from_secs(10)).await {
        kill(&mut gate);
        eprintln!(
            "pressagio-gate did not start (is another one running, or the database down?): see {}",
            out.join("gate.log").display()
        );
        std::process::exit(2);
    }
    let mut edges = [cfg.start_edge(0), cfg.start_edge(1)];
    tokio::time::sleep(Duration::from_millis(500)).await;
    setup(Args(
        ["setup", "--url", &gate_url, "--keys", "1000"]
            .map(String::from)
            .to_vec(),
    ))
    .await;

    let run_args = Args(
        [
            "run",
            "--read-url",
            &format!("{}|{}", edge_urls[0], edge_urls[1]),
            "--write-url",
            &format!("{}|{}|{}", edge_urls[1], edge_urls[0], gate_url),
            "--rate",
            "0",
            "--conns",
            &a.str("--conns", "48"),
            "--keys",
            "1000",
            "--dist",
            "zipf:1.1",
            "--write-ratio",
            "0.05",
            "--duration",
            &a.str("--duration", "86400"),
            "--warmup",
            "0",
            "--max-reads",
            &max_reads.to_string(),
            "--op-timeout-ms",
            "5000",
            "--metrics",
            &format!("{},{},{GATE_METRICS}", EDGES[0].2, EDGES[1].2),
            "--label",
            "local chaos",
        ]
        .map(String::from)
        .to_vec(),
    );
    events.log(&format!(
        "checker started: max reads {max_reads}, frame drop {} ppm",
        cfg.drop_ppm
    ));
    let done = Arc::new(AtomicBool::new(false));
    let bench = {
        let done = done.clone();
        tokio::spawn(async move {
            let out = checker(&run_args).await;
            done.store(true, Ordering::SeqCst);
            out
        })
    };
    let totals = Arc::new(std::sync::Mutex::new(Totals::default()));
    let sampler = {
        let totals = totals.clone();
        let done = done.clone();
        tokio::spawn(async move {
            while !done.load(Ordering::SeqCst) {
                for (i, (_, _, addr)) in EDGES.iter().enumerate() {
                    let m = scrape(addr).await;
                    totals.lock().expect("totals").sample(i, m);
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    };

    let mut faults: BTreeMap<&str, u64> = BTreeMap::new();
    let mut n = 0u64;
    loop {
        let gap = gap_min + gap_span * rng.unit();
        let deadline = tokio::time::Instant::now() + Duration::from_secs_f64(gap);
        while tokio::time::Instant::now() < deadline && !done.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if done.load(Ordering::SeqCst) {
            break;
        }
        n += 1;
        let pause = Duration::from_secs_f64(0.05 + 2.95 * rng.unit());
        let e = rng.below(2) as usize;
        let name = EDGES[e].0;
        let kind = match rng.below(9) {
            0 => {
                events.log(&format!("[{n}] SIGSTOP gate {:.2}s", pause.as_secs_f64()));
                signal(&gate, Signal::STOP);
                tokio::time::sleep(pause).await;
                signal(&gate, Signal::CONT);
                "SIGSTOP of the Gate"
            }
            1 | 2 => {
                events.log(&format!(
                    "[{n}] SIGSTOP edge-{name} {:.2}s",
                    pause.as_secs_f64()
                ));
                signal(&edges[e], Signal::STOP);
                tokio::time::sleep(pause).await;
                signal(&edges[e], Signal::CONT);
                "SIGSTOP of an Edge"
            }
            3 => {
                events.log(&format!("[{n}] kill -9 gate; restart"));
                kill(&mut gate);
                tokio::time::sleep(Duration::from_millis(200)).await;
                gate = cfg.start_gate();
                "kill -9 and restart of the Gate"
            }
            4 | 5 => {
                events.log(&format!("[{n}] kill -9 edge-{name}; restart"));
                kill(&mut edges[e]);
                tokio::time::sleep(Duration::from_millis(100)).await;
                edges[e] = cfg.start_edge(e);
                "kill -9 and restart of an Edge"
            }
            6 => {
                let r = through_gate(
                    &gate_url,
                    &format!("ALTER TABLE kv ALTER COLUMN payload SET DEFAULT 'd{n}'"),
                )
                .await;
                events.log(&format!("[{n}] DDL through the gate: {r}"));
                "DDL through the Gate"
            }
            7 => {
                let r = through_gate(
                    &gate_url,
                    &format!(
                        "BEGIN; UPDATE kv SET ver = ver WHERE id = 1; \
                         COMMENT ON TABLE kv IS 'chaos {n}'; COMMIT"
                    ),
                )
                .await;
                events.log(&format!("[{n}] DDL in a transaction with writes: {r}"));
                "DDL inside a write transaction"
            }
            _ => {
                events.log(&format!("[{n}] kill -9 + restart of both edges"));
                kill(&mut edges[0]);
                kill(&mut edges[1]);
                tokio::time::sleep(Duration::from_millis(100)).await;
                edges = [cfg.start_edge(0), cfg.start_edge(1)];
                "kill -9 of both Edges"
            }
        };
        *faults.entry(kind).or_insert(0) += 1;
    }

    let result = bench.await.expect("checker task");
    let _ = sampler.await;
    for c in [&gate, &edges[0], &edges[1]] {
        signal(c, Signal::CONT);
    }
    kill(&mut gate);
    kill(&mut edges[0]);
    kill(&mut edges[1]);
    std::fs::write(
        out.join("checker.json"),
        serde_json::to_string_pretty(&result).expect("json"),
    )
    .expect("write checker.json");
    let totals = totals.lock().expect("totals").render();
    std::fs::write(out.join("edge-totals.txt"), &totals).expect("write edge-totals.txt");
    for k in [
        "checked_reads",
        "stale_reads",
        "future_reads",
        "errors",
        "timeouts",
    ] {
        events.log(&format!("{k} {}", result[k]));
    }
    events.log(&format!("faults: {n}"));
    for (k, v) in &faults {
        events.log(&format!("  {v} {k}"));
    }
    events.log("Edge counters, summed across restarts (lower bounds):");
    for line in totals.lines() {
        events.log(&format!("  {line}"));
    }
    events.log(&format!("output in {}", out.display()));
    let bad = result["stale_reads"].as_u64().unwrap_or(0) > 0
        || result["future_reads"].as_u64().unwrap_or(0) > 0;
    std::process::exit(i32::from(bad));
}
