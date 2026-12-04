//! Closed-loop latency and throughput (`hit`), and the floor it is compared against
//! (`fake-pg`).
//!
//! ```text
//! pressagio-bench hit --url URL [--conns N] [--duration S] [--warmup S] [--keys N] [--simple]
//!       [--pid PID[,PID...]] [--label L] [--out FILE]
//! pressagio-bench fake-pg --listen HOST:PORT
//! ```
//!
//! `hit`: every connection reads `SELECT ver FROM kv WHERE id = $1` over keys `1..=N` in a loop,
//! one request at a time (closed loop: latency is the full client round trip, nothing queues).
//! With a small key set every read after the warm-up is a cache hit at an Edge. `--pid` adds the
//! CPU time the given processes spent during the measured window, hence operations per CPU
//! second (per core).
//!
//! `fake-pg`: a PostgreSQL "server" that does no work: it accepts any startup without
//! authentication and answers every message of the `hit` read with canned bytes, on one tokio
//! task per connection with the same framing code as the proxies. The `hit` latency against it is
//! the floor of this machine (client library, loopback TCP, tokio wake-ups): no proxy that
//! answers over a socket can be faster.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use hdrhistogram::Histogram;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{Args, connect, now};

const READ_SQL: &str = "SELECT ver FROM kv WHERE id = $1";

/// CPU seconds (user + system) a process has used so far, from `ps` (10 ms resolution).
fn cpu_seconds(pid: u32) -> Option<f64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    let s = String::from_utf8(out.stdout).ok()?;
    // [[dd-]hh:]mm:ss.cc
    let s = s.trim();
    let (days, rest) = match s.split_once('-') {
        Some((d, r)) => (d.parse::<f64>().ok()?, r),
        None => (0.0, s),
    };
    let mut secs = 0.0;
    for part in rest.split(':') {
        secs = secs * 60.0 + part.parse::<f64>().ok()?;
    }
    Some(days * 86_400.0 + secs)
}

pub async fn hit(a: Args) {
    let url = a.get("--url").expect("--url");
    let conns: usize = a.num("--conns", 1);
    let duration = Duration::from_secs_f64(a.num("--duration", 10.0));
    let warmup = Duration::from_secs_f64(a.num("--warmup", 2.0));
    let keys: i32 = a.num("--keys", 100);
    let simple = a.has("--simple");
    let pids: Vec<u32> = a
        .get("--pid")
        .map(|s| s.split(',').filter_map(|p| p.trim().parse().ok()).collect())
        .unwrap_or_default();

    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for c in 0..conns {
        let url = url.clone();
        let (measuring, stop) = (measuring.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            let client = connect(&url).await.expect("connect");
            let st = client.prepare(READ_SQL).await.expect("prepare");
            let mut h = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("hist");
            let mut n = 0u64;
            let mut k = (c as i32 * 7919) % keys;
            while !stop.load(Ordering::Relaxed) {
                k = k % keys + 1;
                let t = now();
                if simple {
                    let sql = format!("SELECT ver FROM kv WHERE id = {k}");
                    client.simple_query(&sql).await.expect("read");
                } else {
                    client.query_opt(&st, &[&k]).await.expect("read");
                }
                if measuring.load(Ordering::Relaxed) {
                    let _ = h.record(now().saturating_sub(t).max(1));
                    n += 1;
                }
            }
            (h, n)
        }));
    }
    tokio::time::sleep(warmup).await;
    let cpu0: Vec<Option<f64>> = pids.iter().map(|p| cpu_seconds(*p)).collect();
    let t0 = now();
    measuring.store(true, Ordering::Relaxed);
    tokio::time::sleep(duration).await;
    measuring.store(false, Ordering::Relaxed);
    let elapsed = now().saturating_sub(t0) as f64 / 1e9;
    let cpu1: Vec<Option<f64>> = pids.iter().map(|p| cpu_seconds(*p)).collect();
    stop.store(true, Ordering::Relaxed);
    let mut h = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).expect("hist");
    let mut ops = 0u64;
    for t in tasks {
        let (th, n) = t.await.expect("task");
        h.add(&th).expect("merge");
        ops += n;
    }
    let cpu: Option<f64> = cpu0
        .iter()
        .zip(&cpu1)
        .map(|(a, b)| Some(b.as_ref()? - a.as_ref()?))
        .sum();
    let us = |q: f64| h.value_at_quantile(q) as f64 / 1e3;
    let out = serde_json::json!({
        "label": a.str("--label", ""),
        "conns": conns,
        "simple": simple,
        "ops": ops,
        "seconds": elapsed,
        "ops_per_s": ops as f64 / elapsed,
        "p50_us": us(0.5),
        "p90_us": us(0.9),
        "p99_us": us(0.99),
        "p999_us": us(0.999),
        "max_us": h.max() as f64 / 1e3,
        "mean_us": h.mean() / 1e3,
        "cpu_s": cpu,
        "ops_per_cpu_s": cpu.filter(|c| *c > 0.0).map(|c| ops as f64 / c),
    });
    let s = serde_json::to_string_pretty(&out).expect("json");
    match a.get("--out") {
        Some(p) => std::fs::write(&p, &s).expect("write --out"),
        None => println!("{s}"),
    }
}

/// `int4` parameter, one `int8` column named `ver`.
fn canned() -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    fn msg(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(body);
    }
    let mut row_desc = Vec::new();
    row_desc.extend_from_slice(&1i16.to_be_bytes());
    row_desc.extend_from_slice(b"ver\0");
    row_desc.extend_from_slice(&0i32.to_be_bytes()); // table oid
    row_desc.extend_from_slice(&0i16.to_be_bytes()); // column
    row_desc.extend_from_slice(&20i32.to_be_bytes()); // int8
    row_desc.extend_from_slice(&8i16.to_be_bytes());
    row_desc.extend_from_slice(&(-1i32).to_be_bytes());
    row_desc.extend_from_slice(&0i16.to_be_bytes()); // text
    let mut t = Vec::new();
    msg(&mut t, b'T', &row_desc);
    let mut param_desc = Vec::new();
    param_desc.extend_from_slice(&1i16.to_be_bytes());
    param_desc.extend_from_slice(&23i32.to_be_bytes());
    let mut describe_s = Vec::new();
    msg(&mut describe_s, b't', &param_desc);
    describe_s.extend_from_slice(&t);
    let mut row = Vec::new();
    // tokio-postgres asks for binary results: an int8 in binary.
    let mut d = Vec::new();
    d.extend_from_slice(&1i16.to_be_bytes());
    d.extend_from_slice(&8i32.to_be_bytes());
    d.extend_from_slice(&1i64.to_be_bytes());
    msg(&mut row, b'D', &d);
    msg(&mut row, b'C', b"SELECT 1\0");
    (describe_s, t, row)
}

pub async fn fake_pg(a: Args) {
    let listen = a.str("--listen", "127.0.0.1:6499");
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .expect("bind --listen");
    eprintln!("fake-pg: serving on {listen}");
    let canned = Arc::new(canned());
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        let canned = canned.clone();
        tokio::spawn(async move {
            let _ = sock.set_nodelay(true);
            let _ = serve(sock, &canned).await;
        });
    }
}

async fn serve(
    mut sock: tokio::net::TcpStream,
    (describe_s, row_desc, row): &(Vec<u8>, Vec<u8>, Vec<u8>),
) -> std::io::Result<()> {
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let framer = pressagio_pgwire::Framer::default();
    let mut out = BytesMut::with_capacity(16 * 1024);
    // Startup (answer SSLRequest with 'N').
    loop {
        match framer.startup(&mut buf).map_err(crate::io_err)? {
            Some(pressagio_pgwire::StartupPacket::SslRequest)
            | Some(pressagio_pgwire::StartupPacket::GssEncRequest) => {
                sock.write_all(b"N").await?;
            }
            Some(_) => break,
            None => {
                if sock.read_buf(&mut buf).await? == 0 {
                    return Ok(());
                }
            }
        }
    }
    let ready = [b'Z', 0, 0, 0, 5, b'I'];
    out.put_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
    out.put_slice(&ready);
    sock.write_all_buf(&mut out).await?;
    loop {
        while let Some(m) = framer.message(&mut buf).map_err(crate::io_err)? {
            match m.tag {
                b'P' => out.put_slice(&[b'1', 0, 0, 0, 4]),
                b'B' => out.put_slice(&[b'2', 0, 0, 0, 4]),
                b'D' if m.body.first() == Some(&b'S') => out.put_slice(describe_s),
                b'D' => out.put_slice(row_desc),
                b'E' => out.put_slice(row),
                b'C' => out.put_slice(&[b'3', 0, 0, 0, 4]),
                b'S' => out.put_slice(&ready),
                b'Q' => {
                    out.put_slice(row_desc);
                    out.put_slice(row);
                    out.put_slice(&ready);
                }
                b'X' => return Ok(()),
                _ => {}
            }
        }
        if !out.is_empty() {
            sock.write_all_buf(&mut out).await?;
        }
        if sock.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}
