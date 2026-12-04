//! The Sequencer stream: frames, pings, `ANALYZE`, and the links of stateless Gates.

use std::sync::Arc;

use bytes::BytesMut;
use pressagio_proto::{Msg, PROTOCOL_VERSION, encode_msg};
use pressagio_proxy::io_err;
use pressagio_proxy::stream::{encoded, read_msg};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, mpsc};
use tokio_postgres::Client;

use crate::state::Gate;

pub async fn serve(
    gate: Arc<Gate>,
    analysis: Arc<Mutex<Client>>,
    control: Arc<Client>,
    listener: TcpListener,
) {
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        let gate = gate.clone();
        let analysis = analysis.clone();
        let control = control.clone();
        tokio::spawn(async move {
            if let Err(e) = conn(gate, analysis, control, sock).await
                && pressagio_proxy::env::debug()
            {
                eprintln!("pressagio-gate: stream connection ended: {e}");
            }
        });
    }
}

async fn conn(
    gate: Arc<Gate>,
    analysis: Arc<Mutex<Client>>,
    control: Arc<Client>,
    sock: TcpStream,
) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let (mut r, mut w) = sock.into_split();
    let mut buf = BytesMut::new();
    let control_only = match read_msg(&mut r, &mut buf).await? {
        Msg::Hello { version } if version == PROTOCOL_VERSION => false,
        Msg::HelloControl { version } if version == PROTOCOL_VERSION => true,
        // A stateless Gate registering with this Sequencer.
        Msg::GateHello { version } if version == PROTOCOL_VERSION => {
            return crate::link::serve_gate(gate, control, r, w, buf).await;
        }
        _ => return Err(io_err("bad hello")),
    };
    let mut frames = if control_only {
        None
    } else {
        let (epoch, next_seq, frames, notice) = gate.subscribe();
        let mut out = encoded(&Msg::Welcome {
            epoch,
            next_seq,
            tau: gate.cfg.tau,
            gate_id: gate.cfg.gate_id,
            stream_id: gate.stream_id,
        });
        // Quorum mode: the lane configuration announced before `next_seq` (a later one comes as a
        // `Config` frame in the stream).
        if let Some(notice) = notice {
            encode_msg(&Msg::LaneConfig { notice }, &mut out);
        }
        w.write_all(&out).await?;
        Some(frames)
    };
    let (tx, mut replies) = mpsc::unbounded_channel::<Vec<u8>>();
    let g2 = gate.clone();
    let reader = tokio::spawn(async move {
        loop {
            let m = match read_msg(&mut r, &mut buf).await {
                Ok(m) => m,
                Err(_) => return,
            };
            match m {
                Msg::Ping { nonce } => {
                    // Only while holding the lease. `g` is read after the ping arrived.
                    if let Some(g) = g2.pong_g()
                        && tx.send(encoded(&Msg::Pong { nonce, g })).is_err()
                    {
                        return;
                    }
                }
                Msg::Slack {
                    class,
                    eps_ns,
                    counts,
                } => g2.add_slack(class, eps_ns, &counts),
                Msg::Analyze {
                    id,
                    sql,
                    search_path,
                    ..
                } => {
                    let tx = tx.clone();
                    let g3 = g2.clone();
                    let analysis = analysis.clone();
                    tokio::spawn(async move {
                        g3.counters.inc("analyze");
                        let c = analysis.lock().await;
                        // The catalog is read before the analysis: a DDL resolved meanwhile
                        // makes the result stale, never the reverse (as fills read
                        // `applied_through` before the query). The class map is read with it:
                        // it is constant per catalog.
                        let (catalog, classes) = g3.catalog_and_classes();
                        let result = crate::control::analyze(&c, &sql, &search_path, catalog)
                            .await
                            .map(|mut rels| {
                                for r in &mut rels {
                                    r.class = classes
                                        .get(&pressagio_core::token::Token::table(r.root_id))
                                        .map_or(0, |c| c.0);
                                }
                                rels
                            });
                        drop(c);
                        let _ = tx.send(encoded(&Msg::AnalyzeReply { id, result }));
                    });
                }
                _ => return,
            }
        }
    });
    let res = async {
        let mut batch = Vec::with_capacity(64 * 1024);
        loop {
            let Some(frames) = frames.as_mut() else {
                match replies.recv().await {
                    Some(b) => w.write_all(&b).await?,
                    None => return Ok(()),
                }
                continue;
            };
            tokio::select! {
                f = frames.recv() => match f {
                    Ok(bytes) => {
                        batch.extend_from_slice(&bytes);
                        // Coalesce what is already queued.
                        while batch.len() < 256 * 1024 {
                            match frames.try_recv() {
                                Ok(b) => batch.extend_from_slice(&b),
                                Err(broadcast::error::TryRecvError::Empty) => break,
                                Err(_) => return Err(io_err("subscriber lagged")),
                            }
                        }
                        w.write_all(&batch).await?;
                        batch.clear();
                    }
                    // A subscriber that falls behind is cut off, never waited for: writers do
                    // not depend on Edges.
                    Err(_) => return Err(io_err("subscriber lagged")),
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
