//! Scale benchmark: many simulated Edges in one process.
//!
//! * `--mode direct`: `--edges N` stream subscriptions to the Gate, each with its own Edge
//!   core (frame application, clock pings, reset on gaps) and a max-sketch touch table,
//!   pinging every `--ping-ms`. Reports the delivery delay of heartbeats (`local clock at
//!   application − g`, same machine clock as the Gate) and the CPU per Edge.
//! * `--mode pods`: `--edges N` pods reading node agents' shared memory (`--shm`, one path or
//!   several comma separated: pods are spread over the agents), each running the serve check
//!   on one entry `--reads` times a second. Reports the visibility delay and the CPU per pod.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;
use pressagio_core::clock::{Clock, OsClock};
use pressagio_core::edge::{Edge, EdgeConfig, ServeDecision};
use pressagio_core::frame::Frame;
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::MaxSketch;
use pressagio_core::types::Tick;
use pressagio_proto::{Msg, PROTOCOL_VERSION, decode_msg, encode_msg};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::Args;

fn cpu_ns() -> u64 {
    use rustix::time::{ClockId, clock_gettime};
    let t = clock_gettime(ClockId::ProcessCPUTime);
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

struct EdgeResult {
    delays: Histogram<u64>,
    frames: u64,
    resyncs: u64,
}

async fn one_edge(stream: String, ping: Duration, measure_from: u64, until: u64) -> EdgeResult {
    let mut out = EdgeResult {
        delays: Histogram::new_with_bounds(1_000, 10_000_000_000, 3).expect("histogram"),
        frames: 0,
        resyncs: 0,
    };
    'conn: while OsClock.read().raw < until {
        let Ok(sock) = tokio::net::TcpStream::connect(&stream).await else {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        };
        let _ = sock.set_nodelay(true);
        let (mut r, mut w) = sock.into_split();
        let mut b = Vec::new();
        encode_msg(
            &Msg::Hello {
                version: PROTOCOL_VERSION,
            },
            &mut b,
        );
        if w.write_all(&b).await.is_err() {
            continue;
        }
        let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        let mut chunk = vec![0u8; 64 * 1024];
        let mut core: Option<Edge<MaxSketch>> = None;
        let mut tick = tokio::time::interval(ping);
        loop {
            // Decode everything buffered (one drain per read, not per message).
            let mut at = 0;
            loop {
                let (m, n) = match decode_msg(&buf[at..]) {
                    Ok(Some(x)) => x,
                    Ok(None) => break,
                    Err(_) => continue 'conn,
                };
                at += n;
                let now = OsClock.read();
                match m {
                    Msg::Welcome {
                        epoch,
                        next_seq,
                        tau,
                        ..
                    } => {
                        // Benchmark shortcut: Gate and Edges share this machine's clock, so the
                        // sketch base can come from it (the agent uses the first omen).
                        let base = Tick::of(now.raw, tau).0.saturating_sub(1 << 24);
                        let mut e = Edge::new(
                            EdgeConfig {
                                tau,
                                time: TimeConfig::default(),
                            },
                            MaxSketch::new(1 << 14, 2, Tick(base)),
                        );
                        e.subscribe(next_seq, epoch);
                        core = Some(e);
                    }
                    Msg::Frame(f) => {
                        let Some(c) = core.as_mut() else {
                            continue 'conn;
                        };
                        out.frames += 1;
                        if c.on_frame(&f, now).is_err() {
                            out.resyncs += 1;
                            continue 'conn;
                        }
                        if let Frame::Heartbeat { g, .. } = f
                            && now.raw >= measure_from
                        {
                            let _ = out.delays.record(now.raw.saturating_sub(g).max(1_000));
                        }
                    }
                    Msg::Pong { nonce, g } => {
                        if let Some(c) = core.as_mut() {
                            c.time_mut().on_pong(nonce, g);
                        }
                    }
                    _ => continue 'conn,
                }
            }
            buf.drain(..at);
            if OsClock.read().raw >= until {
                return out;
            }
            tokio::select! {
                           n = r.read(&mut chunk) => match n {
                               Ok(0) | Err(_) => continue 'conn,
                               Ok(n) => buf.extend_from_slice(&chunk[..n]),
                           },
                           _ = tick.tick() => {
                               if let Some(c) = core.as_mut() {
                                   let nonce = c.time_mut().start_ping(OsClock.read());
                                   let mut b = Vec::new();
            encode_msg(&Msg::Ping { nonce }, &mut b);
                                   if w.write_all(&b).await.is_err() {
                                       continue 'conn;
                                   }
                               }
                           }
                       }
        }
    }
    out
}

pub async fn fanout(a: Args) {
    let mode = a.str("--mode", "direct");
    let n: usize = a.num("--edges", 1000);
    let secs: u64 = a.num("--secs", 20);
    let warmup: u64 = a.num("--warmup", 3);
    match mode.as_str() {
        "direct" => {
            let stream = a.str("--stream", "127.0.0.1:7432");
            let ping = Duration::from_millis(a.num("--ping-ms", 5));
            let t0 = OsClock.read().raw;
            let measure_from = t0 + warmup * 1_000_000_000;
            let until = measure_from + secs * 1_000_000_000;
            let mut tasks = Vec::with_capacity(n);
            for _ in 0..n {
                tasks.push(tokio::spawn(one_edge(
                    stream.clone(),
                    ping,
                    measure_from,
                    until,
                )));
            }
            tokio::time::sleep(Duration::from_secs(warmup)).await;
            let cpu0 = cpu_ns();
            let wall_start = OsClock.read().raw;
            let mut delays =
                Histogram::<u64>::new_with_bounds(1_000, 10_000_000_000, 3).expect("h");
            let (mut frames, mut resyncs) = (0, 0);
            for t in tasks {
                let r = t.await.expect("edge task");
                delays.add(&r.delays).expect("merge");
                frames += r.frames;
                resyncs += r.resyncs;
            }
            let cpu = cpu_ns() - cpu0;
            let wall = OsClock.read().raw - wall_start;
            let q = |p: f64| delays.value_at_quantile(p) as f64 / 1e6;
            let out = serde_json::json!({
                "mode": "direct",
                "edges": n,
                "secs": secs,
                "heartbeats_measured": delays.len(),
                "frames_per_edge_per_s": frames as f64 / n as f64 / (secs + warmup) as f64,
                "resyncs": resyncs,
                "delay_ms": {"p50": q(0.5), "p99": q(0.99), "p99.9": q(0.999), "p99.99": q(0.9999), "max": delays.max() as f64 / 1e6},
                "cpu_per_edge_pct": cpu as f64 / wall as f64 / n as f64 * 100.0,
                "process_cpu_cores": cpu as f64 / wall as f64,
            });
            println!("{}", serde_json::to_string_pretty(&out).expect("json"));
        }
        "pods" => {
            // `--shm` may list several agents' segments (comma separated): pod `i` reads
            // agent `i mod k` (many nodes in one measuring process).
            let readers: Vec<pressagio_shm::Reader> = a
                .str("--shm", "/dev/shm/pressagio-agent")
                .split(',')
                .map(|p| {
                    pressagio_shm::Reader::open(std::path::Path::new(p.trim()))
                        .expect("open the agent's shared memory")
                })
                .collect();
            let reads: u64 = a.num("--reads", 100);
            let hits = Arc::new(AtomicU64::new(0));
            let delays = Arc::new(std::sync::Mutex::new(
                Histogram::<u64>::new_with_bounds(1_000, 10_000_000_000, 3).expect("h"),
            ));
            let measure_from = OsClock.read().raw + warmup * 1_000_000_000;
            let checks = Arc::new(AtomicU64::new(0));
            let until = OsClock.read().raw + (warmup + secs) * 1_000_000_000;
            let mut tasks = Vec::new();
            for i in 0..n {
                let (r, hits, checks) = (
                    readers[i % readers.len()].clone(),
                    hits.clone(),
                    checks.clone(),
                );
                let delays = delays.clone();
                tasks.push(tokio::spawn(async move {
                    // Visibility delay: `now − g` when this pod first sees a new heartbeat.
                    let mut local =
                        Histogram::<u64>::new_with_bounds(1_000, 10_000_000_000, 3).expect("h");
                    let mut seen_g = 0;
                    let x = Token::pk(999_999, &i.to_string());
                    let mut entry = None;
                    let mut tick =
                        tokio::time::interval(Duration::from_nanos(1_000_000_000 / reads.max(1)));
                    while OsClock.read().raw < until {
                        tick.tick().await;
                        let g = r.last_g();
                        if g != seen_g {
                            seen_g = g;
                            let now = OsClock.read().raw;
                            if now >= measure_from {
                                let _ = local.record(now.saturating_sub(g).max(1_000));
                            }
                        }
                        if entry.is_none() {
                            entry = r.begin_fill().and_then(|t| {
                                r.complete_fill(t, vec![x], pressagio_core::ClassSet::EMPTY)
                            });
                            continue;
                        }
                        let e = entry.as_ref().expect("entry");
                        checks.fetch_add(1, Ordering::Relaxed);
                        match r.check(e, OsClock.read()) {
                            ServeDecision::Hit { .. } => {
                                hits.fetch_add(1, Ordering::Relaxed);
                            }
                            ServeDecision::Wait { .. } => {}
                            ServeDecision::Miss(_) => entry = None,
                        }
                    }
                    delays.lock().expect("h").add(&local).expect("merge");
                }));
            }
            tokio::time::sleep(Duration::from_secs(warmup)).await;
            let (cpu0, wall_start, c0) =
                (cpu_ns(), OsClock.read().raw, checks.load(Ordering::Relaxed));
            for t in tasks {
                t.await.expect("pod task");
            }
            let cpu = cpu_ns() - cpu0;
            let wall = OsClock.read().raw - wall_start;
            let c = checks.load(Ordering::Relaxed) - c0;
            let d = delays.lock().expect("h");
            let q = |p: f64| d.value_at_quantile(p) as f64 / 1e6;
            let out = serde_json::json!({
                "mode": "pods",
                "reads_per_pod_per_s": reads,
                "heartbeats_seen": d.len(),
                "visibility_delay_ms": {"p50": q(0.5), "p99": q(0.99), "p99.9": q(0.999), "p99.99": q(0.9999), "max": d.max() as f64 / 1e6},
                "pods": n,
                "agents": readers.len(),
                "secs": secs,
                "checks_per_s": c as f64 / (wall as f64 / 1e9),
                "hit_ratio": hits.load(Ordering::Relaxed) as f64 / checks.load(Ordering::Relaxed).max(1) as f64,
                "cpu_per_pod_pct": cpu as f64 / wall as f64 / n as f64 * 100.0,
                "process_cpu_cores": cpu as f64 / wall as f64,
            });
            println!("{}", serde_json::to_string_pretty(&out).expect("json"));
        }
        other => {
            eprintln!("fanout: unknown mode {other}");
            std::process::exit(2);
        }
    }
}
