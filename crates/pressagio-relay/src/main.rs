//! `pressagio-relay`: one Relay per zone between the Sequencer and the node agents.
//!
//! * Frames are forwarded as the bytes received, in order, with their sequence numbers: every
//!   hop carries the same stream. A Relay checks that its upstream is gapless; on a gap,
//!   an upstream change (another `stream_id`) or the loss of its upstream it **cuts** every
//!   subscriber (they resubscribe and reset) — it never splices two positions together.
//! * `WELCOME` to a subscriber is taken atomically with its place in the stream: the epoch,
//!   the next sequence number and the stream id of the frame it will receive first.
//! * Pings: a Relay answers with **its own upper bound** `U_R` of the
//!   Sequencer's clock at the reception of the ping (from its own pings upstream), never with
//!   a `g` it forwarded (a lower bound). It answers only while that bound is valid, and only
//!   for the stream its upstream carries now; cutting the subscribers on an upstream change
//!   makes every pong a subscriber receives belong to the stream of its `WELCOME`.
//! * `ANALYZE` and slack reports go upstream; `ANALYZE` replies are routed back.
//! * Regional Relay: the Relay applies the stream to an Edge core of its own (marks, touch
//!   table, gap and clock checks), so it can
//!   - bound the Sequencer clock from heartbeat wall stamps and a bounded wall clock
//!     (`PRESSAGIO_RELAY_TIME_SOURCE=wall|both` with `PRESSAGIO_WALL_CLOCK`): its pongs then
//!     carry an error of `ε ≈ e_seq + e_relay` instead of the WAN round trip, and the Edges of
//!     its region ping it as usual;
//!   - serve "validate since `c`" to the Edges of its region on
//!     `PRESSAGIO_RELAY_CERTIFY_LISTEN` — the nearest certifier, never the Sequencer. It
//!     certifies with the core's serve rule ([`pressagio_core::edge::certify`]) at a reading taken
//!     after the request arrived, exactly as an Edge certifier does.
//!
//! Configuration: `PRESSAGIO_RELAY_UPSTREAM` (comma separated: Sequencers or parent Relays,
//! tried in turn), `PRESSAGIO_RELAY_LISTEN`, `PRESSAGIO_RELAY_METRICS`,
//! `PRESSAGIO_RELAY_PING_US` (upstream ping period), `PRESSAGIO_RELAY_WINDOW` (frames a
//! subscriber may lag before it is cut), `PRESSAGIO_RELAY_TIME_SOURCE` (`ping`, `wall`,
//! `both`), `PRESSAGIO_RELAY_CERTIFY_LISTEN`, `PRESSAGIO_RELAY_CERTIFY_WAIT_MS`,
//! `PRESSAGIO_RHO_PPM`, `PRESSAGIO_P_MAX_MS`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use pressagio_core::clock::{Clock, OsClock};
use pressagio_core::edge::{Edge, EdgeConfig, Entry};
use pressagio_core::frame::Frame;
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::touch::ExactTouch;
use pressagio_core::types::Epoch;
use pressagio_proto::ValidateItem;
use pressagio_proto::{Msg, PROTOCOL_VERSION, decode_msg, encode_msg};
use pressagio_proxy::certify::{Certifier, certify_waiting};
use pressagio_proxy::stream::{encoded, read_msg};
use pressagio_proxy::{Counters, env, io_err};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};

const COUNTERS: &[&str] = &[
    "upstream_connects",
    "upstream_losses",
    "cuts",
    "gaps",
    "frames",
    "frame_bytes",
    "egress_bytes",
    "subscribers_total",
    "subscribers_refused",
    "subscribers_lagged",
    "pings_answered",
    "pings_unanswered",
    "analyze_forwarded",
    "slack_forwarded",
    "resyncs",
    "wall_fenced",
    "certify_requests",
    "certify_ok",
    "certify_fail",
];

/// Where the relayed stream is now. Changed only under the lock, together with the sends, so
/// a subscriber's `WELCOME` and its first frame agree.
struct Position {
    live: bool,
    stream_id: u64,
    epoch: Epoch,
    next_seq: u64,
    tau: u64,
    gate_id: u32,
    /// The configuration the upstream lane announced before `next_seq` (its
    /// `LANE_CONFIG`, then its `Config` frames), sent to a new subscriber after `WELCOME`.
    notice: Option<pressagio_core::quorum::ConfigNotice>,
    tx: broadcast::Sender<Bytes>,
}

/// A forwarded `ANALYZE`: the subscriber's writer and its own request id.
type AnalysisRoute = (mpsc::UnboundedSender<Vec<u8>>, u64);

struct Relay {
    pos: Mutex<Position>,
    /// The Relay's own view of the stream: marks, touch table and time bound.
    core: Mutex<Edge<ExactTouch>>,
    /// Ping anchors are installed (time source `ping` or `both`).
    pings: bool,
    wall: Option<pressagio_proxy::wall::WallSource>,
    /// Woken at every applied heartbeat (certifications waiting for `closed`).
    heartbeat: tokio::sync::Notify,
    certify_wait: Duration,
    clock: OsClock,
    counters: Counters,
    window: usize,
    /// Messages for the current upstream (pings, ANALYZE, slack).
    up: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    /// Forwarded ANALYZE: relay id → (subscriber, its id).
    analyses: Mutex<HashMap<u64, AnalysisRoute>>,
    next_analysis: AtomicU64,
    subscribers: AtomicU64,
}

impl Relay {
    /// Cut every subscriber: a fresh channel (the old receivers end) and no position.
    fn cut(&self, pos: &mut Position) {
        pos.live = false;
        pos.tx = broadcast::channel(self.window).0;
        {
            let mut c = self.core.lock().expect("core");
            c.reset();
            c.time_mut().clear();
        }
        self.counters.inc("cuts");
    }

    fn send_up(&self, m: &Msg) -> bool {
        let mut b = Vec::new();
        encode_msg(m, &mut b);
        self.up
            .lock()
            .expect("up")
            .as_ref()
            .is_some_and(|tx| tx.send(b).is_ok())
    }
}

async fn upstream_loop(relay: Arc<Relay>, addrs: Vec<String>, ping: Duration) {
    let mut i = 0;
    loop {
        let addr = &addrs[i % addrs.len()];
        i += 1;
        let r = upstream_once(&relay, addr, ping).await;
        *relay.up.lock().expect("up") = None;
        {
            let mut pos = relay.pos.lock().expect("pos");
            if pos.live {
                relay.cut(&mut pos);
            }
        }
        relay.counters.inc("upstream_losses");
        if pressagio_proxy::env::debug() {
            eprintln!("pressagio-relay: upstream {addr} ended: {r:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn upstream_once(relay: &Arc<Relay>, addr: &str, ping: Duration) -> std::io::Result<()> {
    let sock = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(addr))
        .await
        .map_err(|_| io_err("connect timeout"))??;
    sock.set_nodelay(true)?;
    let (mut r, mut w) = sock.into_split();
    let hello = encoded(&Msg::Hello {
        version: PROTOCOL_VERSION,
    });
    w.write_all(&hello).await?;
    let mut buf = bytes::BytesMut::with_capacity(256 * 1024);
    let Msg::Welcome {
        epoch,
        next_seq,
        tau,
        gate_id,
        stream_id,
    } = tokio::time::timeout(Duration::from_secs(2), read_msg(&mut r, &mut buf))
        .await
        .map_err(|_| io_err("welcome timeout"))??
    else {
        return Err(io_err("expected WELCOME"));
    };
    relay.counters.inc("upstream_connects");
    {
        let mut pos = relay.pos.lock().expect("pos");
        // A new upstream connection never continues the old position: frames were lost in
        // between (or it is another stream). Subscribers of the old position are cut.
        if pos.live {
            relay.cut(&mut pos);
        }
        {
            let mut c = relay.core.lock().expect("core");
            c.time_mut().clear();
            c.set_tau(tau);
            c.subscribe(next_seq, epoch);
        }
        pos.live = true;
        pos.notice = None;
        pos.stream_id = stream_id;
        pos.epoch = epoch;
        pos.next_seq = next_seq;
        pos.tau = tau;
        pos.gate_id = gate_id;
    }
    eprintln!(
        "pressagio-relay: following {addr} (stream {stream_id:016x}, epoch {}, seq {next_seq})",
        epoch.0
    );
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    *relay.up.lock().expect("up") = Some(tx.clone());
    let writer = tokio::spawn(async move {
        while let Some(b) = rx.recv().await {
            if w.write_all(&b).await.is_err() {
                return;
            }
        }
    });
    let r2 = relay.clone();
    let pinger = tokio::spawn(async move {
        if !r2.pings {
            return; // Wall clock only: it bounds the Sequencer clock.
        }
        loop {
            let nonce = r2
                .core
                .lock()
                .expect("core")
                .time_mut()
                .start_ping(r2.clock.read());
            let b = encoded(&Msg::Ping { nonce });
            if tx.send(b).is_err() {
                return;
            }
            tokio::time::sleep(ping).await;
        }
    });
    let res = async {
        loop {
            loop {
                let (m, n) = match decode_msg(&buf) {
                    Ok(Some(x)) => x,
                    Ok(None) => break,
                    Err(e) => return Err(io_err(format!("{e:?}"))),
                };
                // The bytes as received: every hop forwards identical frames.
                let raw = buf.split_to(n).freeze();
                match m {
                    Msg::Frame(f) => {
                        let mut pos = relay.pos.lock().expect("pos");
                        if f.seq() != pos.next_seq {
                            relay.counters.inc("gaps");
                            return Err(io_err("gap in the upstream stream"));
                        }
                        if let Frame::NewEpoch { epoch, .. } = f {
                            pos.epoch = epoch;
                            // Every omen of the old epoch is over, `CFG` included.
                            if let Some(n) = pos.notice.as_mut() {
                                n.k = pressagio_core::types::Tick(0);
                            }
                        }
                        if let Frame::Config { notice, .. } = &f {
                            pos.notice = Some(notice.clone());
                        }
                        pos.next_seq += 1;
                        let _ = pos.tx.send(raw);
                        // The Relay's own view, under the position lock so a cut
                        // cannot interleave.
                        let now = relay.clock.read();
                        let is_hb = matches!(f, Frame::Heartbeat { .. });
                        let applied = {
                            let mut c = relay.core.lock().expect("core");
                            let r = c.on_frame(&f, now);
                            if r.is_ok()
                                && is_hb
                                && let Some(w) = &relay.wall
                                && c.refresh_wall(&relay.clock, &*w.clock, &w.cfg).is_err()
                            {
                                relay.counters.inc("wall_fenced");
                            }
                            r
                        };
                        if let Err(e) = applied {
                            relay.counters.inc("resyncs");
                            return Err(io_err(format!("resync: {e:?}")));
                        }
                        drop(pos);
                        if is_hb {
                            relay.heartbeat.notify_waiters();
                        }
                        relay.counters.inc("frames");
                        relay.counters.add("frame_bytes", n as u64);
                    }
                    Msg::Pong { nonce, g } => {
                        let received = relay.clock.read();
                        if relay.pings {
                            relay
                                .core
                                .lock()
                                .expect("core")
                                .time_mut()
                                .on_pong_at(nonce, g, received);
                        }
                    }
                    // Lane configuration: forwarded in stream order to the subscribers already
                    // there, kept for the later ones.
                    Msg::LaneConfig { notice } => {
                        let mut pos = relay.pos.lock().expect("pos");
                        let _ = pos.tx.send(raw);
                        pos.notice = Some(notice);
                    }
                    Msg::AnalyzeReply { id, result } => {
                        let to = relay.analyses.lock().expect("analyses").remove(&id);
                        if let Some((tx, orig)) = to {
                            let b = encoded(&Msg::AnalyzeReply { id: orig, result });
                            let _ = tx.send(b);
                        }
                    }
                    _ => return Err(io_err("unexpected upstream message")),
                }
            }
            if buf.capacity() - buf.len() < 64 * 1024 {
                buf.reserve(256 * 1024);
            }
            if r.read_buf(&mut buf).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
        }
    }
    .await;
    pinger.abort();
    writer.abort();
    res
}

async fn subscriber(relay: Arc<Relay>, sock: TcpStream) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let (mut r, mut w) = sock.into_split();
    let mut buf = bytes::BytesMut::new();
    match read_msg(&mut r, &mut buf).await? {
        Msg::Hello { version } if version == PROTOCOL_VERSION => {}
        // Control connections (node-agent pods: ANALYZE, slack) are served like a stream
        // connection without frames.
        Msg::HelloControl { version } if version == PROTOCOL_VERSION => {
            return serve(relay, r, w, buf, None).await;
        }
        _ => return Err(io_err("bad hello")),
    }
    let welcome = {
        let pos = relay.pos.lock().expect("pos");
        if !pos.live {
            relay.counters.inc("subscribers_refused");
            return Err(io_err("no upstream"));
        }
        (
            Msg::Welcome {
                epoch: pos.epoch,
                next_seq: pos.next_seq,
                tau: pos.tau,
                gate_id: pos.gate_id,
                stream_id: pos.stream_id,
            },
            pos.tx.subscribe(),
            pos.notice.clone(),
        )
    };
    let mut b = encoded(&welcome.0);
    if let Some(notice) = welcome.2 {
        encode_msg(&Msg::LaneConfig { notice }, &mut b);
    }
    w.write_all(&b).await?;
    relay.counters.inc("subscribers_total");
    relay.subscribers.fetch_add(1, Ordering::Relaxed);
    let res = serve(relay.clone(), r, w, buf, Some(welcome.1)).await;
    relay.subscribers.fetch_sub(1, Ordering::Relaxed);
    res
}

async fn serve(
    relay: Arc<Relay>,
    mut r: tokio::net::tcp::OwnedReadHalf,
    mut w: tokio::net::tcp::OwnedWriteHalf,
    mut buf: bytes::BytesMut,
    mut frames: Option<broadcast::Receiver<Bytes>>,
) -> std::io::Result<()> {
    let (tx, mut replies) = mpsc::unbounded_channel::<Vec<u8>>();
    let r2 = relay.clone();
    let reader = tokio::spawn(async move {
        loop {
            let Ok(m) = read_msg(&mut r, &mut buf).await else {
                return;
            };
            match m {
                Msg::Ping { nonce } => {
                    // Our own upper bound at the reception of the ping, never a forwarded `g`.
                    let now = r2.clock.read();
                    let u = r2.core.lock().expect("core").time().upper(now);
                    match u {
                        Ok(g) => {
                            let b = encoded(&Msg::Pong { nonce, g });
                            r2.counters.inc("pings_answered");
                            if tx.send(b).is_err() {
                                return;
                            }
                        }
                        Err(_) => r2.counters.inc("pings_unanswered"),
                    }
                }
                Msg::Slack { .. } => {
                    r2.counters.inc("slack_forwarded");
                    r2.send_up(&m);
                }
                Msg::Analyze {
                    id,
                    sql,
                    param_types,
                    search_path,
                } => {
                    let rid = r2.next_analysis.fetch_add(1, Ordering::Relaxed);
                    r2.analyses
                        .lock()
                        .expect("analyses")
                        .insert(rid, (tx.clone(), id));
                    r2.counters.inc("analyze_forwarded");
                    r2.send_up(&Msg::Analyze {
                        id: rid,
                        sql,
                        param_types,
                        search_path,
                    });
                }
                _ => return,
            }
        }
    });
    let res = async {
        let mut batch = Vec::with_capacity(64 * 1024);
        loop {
            let Some(f) = frames.as_mut() else {
                match replies.recv().await {
                    Some(b) => w.write_all(&b).await?,
                    None => return Ok(()),
                }
                continue;
            };
            tokio::select! {
                x = f.recv() => match x {
                    Ok(bytes) => {
                        batch.extend_from_slice(&bytes);
                        while batch.len() < 256 * 1024 {
                            match f.try_recv() {
                                Ok(b) => batch.extend_from_slice(&b),
                                Err(broadcast::error::TryRecvError::Empty) => break,
                                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                                    relay.counters.inc("subscribers_lagged");
                                    return Err(io_err("subscriber lagged"));
                                }
                                Err(_) => return Err(io_err("cut")),
                            }
                        }
                        w.write_all(&batch).await?;
                        relay.counters.add("egress_bytes", batch.len() as u64);
                        batch.clear();
                    }
                    // A subscriber that falls behind is cut, never waited for (writes must not
                    // depend on Edges); a cut (upstream change) ends every subscription.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        relay.counters.inc("subscribers_lagged");
                        return Err(io_err("subscriber lagged"));
                    }
                    Err(_) => return Err(io_err("cut")),
                },
                m = replies.recv() => match m {
                    Some(b) => w.write_all(&b).await?,
                    None => return Ok(()),
                },
            }
        }
    }
    .await;
    reader.abort();
    res
}

impl Certifier for Relay {
    fn counters(&self) -> &Counters {
        &self.counters
    }

    /// Certify at a reading taken now (after the request arrived), waiting up to
    /// `certify_wait` for `closed`. A Relay follows one lane: certificates of a quorum of
    /// announcers are not its to certify (fail closed).
    async fn certify(self: Arc<Self>, epoch: Epoch, items: Vec<ValidateItem>) -> bool {
        if items.iter().any(|it| !it.lanes.is_empty()) {
            return false;
        }
        if items.is_empty() {
            return true;
        }
        let entries: Vec<Entry> = items.iter().map(|it| it.entry(epoch)).collect();
        let t0 = self.clock.read();
        certify_waiting(&self.heartbeat, self.certify_wait, None, || {
            self.core.lock().expect("core").certify(&entries, t0)
        })
        .await
    }
}

#[tokio::main]
async fn main() {
    let upstream = env::list(&env::string("PRESSAGIO_RELAY_UPSTREAM", "127.0.0.1:7432"));
    let listen = env::string("PRESSAGIO_RELAY_LISTEN", "0.0.0.0:7442");
    let metrics = env::string("PRESSAGIO_RELAY_METRICS", "0.0.0.0:9190");
    let ping = Duration::from_micros(env::strict("PRESSAGIO_RELAY_PING_US", 5000));
    let window: usize = env::strict("PRESSAGIO_RELAY_WINDOW", 65536);
    let num = |name: &str, d: u64| -> u64 { env::strict(name, d) };
    let time = TimeConfig {
        rho_num: num("PRESSAGIO_RHO_PPM", 500),
        rho_den: 1_000_000,
        p_max: num("PRESSAGIO_P_MAX_MS", 50) * 1_000_000,
        boot_jump_max: 5_000_000,
    };
    let wall = pressagio_proxy::wall::from_env();
    let source = env::string("PRESSAGIO_RELAY_TIME_SOURCE", "ping");
    let pings = match source.as_str() {
        "ping" | "both" => true,
        "wall" => false,
        other => panic!("PRESSAGIO_RELAY_TIME_SOURCE: unknown source {other}"),
    };
    assert!(
        wall.is_some() || source == "ping",
        "PRESSAGIO_RELAY_TIME_SOURCE=wall|both needs PRESSAGIO_WALL_CLOCK"
    );
    let relay = Arc::new(Relay {
        core: Mutex::new(Edge::new(
            EdgeConfig {
                tau: 1_000_000,
                time,
            },
            ExactTouch::new(),
        )),
        pings,
        wall,
        heartbeat: tokio::sync::Notify::new(),
        certify_wait: Duration::from_millis(num("PRESSAGIO_RELAY_CERTIFY_WAIT_MS", 50)),
        pos: Mutex::new(Position {
            live: false,
            stream_id: 0,
            epoch: Epoch(0),
            next_seq: 0,
            tau: 0,
            gate_id: 0,
            notice: None,
            tx: broadcast::channel(window).0,
        }),
        clock: OsClock,
        counters: Counters::new(COUNTERS),
        window,
        up: Mutex::new(None),
        analyses: Mutex::new(HashMap::new()),
        next_analysis: AtomicU64::new(1),
        subscribers: AtomicU64::new(0),
    });
    tokio::spawn(upstream_loop(relay.clone(), upstream.clone(), ping));
    if let Ok(addr) = std::env::var("PRESSAGIO_RELAY_CERTIFY_LISTEN") {
        tokio::spawn(pressagio_proxy::certify::serve(
            relay.clone(),
            addr,
            "pressagio-relay",
        ));
    }
    {
        let r = relay.clone();
        tokio::spawn(async move {
            let r2 = r.clone();
            let _ = pressagio_proxy::serve_metrics(metrics, move || {
                let mut s = r2.counters.render("pressagio_relay");
                s.push_str(&format!(
                    "pressagio_relay_subscribers {}\n",
                    r2.subscribers.load(Ordering::Relaxed)
                ));
                let pos = r2.pos.lock().expect("pos");
                s.push_str(&format!(
                    "pressagio_relay_live {}\npressagio_relay_next_seq {}\n",
                    pos.live as u8, pos.next_seq
                ));
                s
            })
            .await;
        });
    }
    let listener = TcpListener::bind(&listen).await.expect("bind");
    eprintln!("pressagio-relay: serving on {listen} (upstream {upstream:?})");
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        let r = relay.clone();
        tokio::spawn(async move {
            if let Err(e) = subscriber(r, sock).await
                && pressagio_proxy::env::debug()
            {
                eprintln!("pressagio-relay: subscriber ended: {e}");
            }
        });
    }
}
