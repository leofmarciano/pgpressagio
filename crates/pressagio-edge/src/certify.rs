//! "Validate since `c`": the certifier service and its client.
//!
//! The certifier is an Edge (standalone or node agent) close to the Gate: it holds the stream
//! and a touch table, never runs a query, and answers whether every entry of a draft request is
//! still current at its own clock reading taken after the request arrived (the serve rule run
//! at the certifier, entries treated as imported: `c >= floor`). It is never the Sequencer.
//! A far Edge sends the certificates `(T, c, classes, catalog)` of the drafts it served and
//! releases the request's effects only on `ok` (one round trip).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pressagio_core::clock::Clock;
use pressagio_core::edge::Entry;
use pressagio_core::token::Token;
use pressagio_core::types::Epoch;
use pressagio_proto::{Msg, ValidateItem};
use pressagio_proxy::Counters;
use pressagio_proxy::certify::{Certifier as CertifierService, certify_waiting};
use pressagio_proxy::stream::{encoded, read_msg};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::state::EdgeState;

/// Certify `entries` at a reading taken now (after the request arrived), waiting up to
/// `wait` for `closed` to reach the target.
pub async fn certify_now(st: &Arc<EdgeState>, entries: &[Entry], wait: Duration) -> bool {
    if entries.is_empty() {
        return true;
    }
    let t0 = st.clock.read();
    certify_waiting(&st.heartbeat, wait, Some(&st.waiting), || {
        st.certify_at(entries, t0)
    })
    .await
}

impl CertifierService for EdgeState {
    fn counters(&self) -> &Counters {
        &self.counters
    }

    async fn certify(self: Arc<Self>, epoch: Epoch, items: Vec<ValidateItem>) -> bool {
        let entries: Vec<Entry> = items.iter().map(|it| it.entry(epoch)).collect();
        certify_now(&self, &entries, self.cfg.certify_wait).await
    }
}

pub async fn serve(st: Arc<EdgeState>, addr: String) {
    pressagio_proxy::certify::serve(st, addr, "pressagio-edge").await
}

type Pending = Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<bool>>>>;

/// Client of a remote certifier: one multiplexed connection, reopened on failure.
pub struct Certifier {
    addr: String,
    next: AtomicU64,
    conn: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    pending: Pending,
}

impl Certifier {
    pub fn new(addr: String) -> Certifier {
        Certifier {
            addr,
            next: AtomicU64::new(1),
            conn: Mutex::new(None),
            pending: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    async fn sender(&self) -> std::io::Result<mpsc::UnboundedSender<Vec<u8>>> {
        let mut g = self.conn.lock().await;
        if let Some(tx) = g.as_ref()
            && !tx.is_closed()
        {
            return Ok(tx.clone());
        }
        let sock = TcpStream::connect(&self.addr).await?;
        sock.set_nodelay(true)?;
        let (mut r, mut w) = sock.into_split();
        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let pending = self.pending.clone();
        tokio::spawn(async move {
            let writer = async {
                while let Some(b) = rx.recv().await {
                    if w.write_all(&b).await.is_err() {
                        return;
                    }
                }
            };
            let reader = async {
                let mut buf = bytes::BytesMut::new();
                while let Ok(Msg::ValidateReply { id, ok }) = read_msg(&mut r, &mut buf).await {
                    if let Some(s) = pending.lock().expect("pending").remove(&id) {
                        let _ = s.send(ok);
                    }
                }
            };
            tokio::select! {
                _ = writer => {}
                _ = reader => {}
            }
            // Fail closed: every pending verification fails.
            pending.lock().expect("pending").clear();
        });
        *g = Some(tx.clone());
        Ok(tx)
    }

    /// `Some(reply)` of the certifier, `None` when it could not be reached or did not reply
    /// in time (transport failure).
    pub async fn try_validate(
        &self,
        epoch: Epoch,
        entries: &[Entry],
        timeout: Duration,
    ) -> Option<bool> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (s, r) = oneshot::channel();
        self.pending.lock().expect("pending").insert(id, s);
        let b = encoded(&Msg::Validate {
            id,
            epoch,
            items: entries.iter().map(ValidateItem::of).collect(),
        });
        let sent = match self.sender().await {
            Ok(tx) => tx.send(b).is_ok(),
            Err(_) => false,
        };
        if !sent {
            *self.conn.lock().await = None;
            self.pending.lock().expect("pending").remove(&id);
            return None;
        }
        let reply = match tokio::time::timeout(timeout, r).await {
            Ok(Ok(ok)) => Some(ok),
            _ => None,
        };
        self.pending.lock().expect("pending").remove(&id);
        reply
    }
}

/// Several certifiers (`PRESSAGIO_CERTIFIER=a,b,...`), nearest first ("validate since `c`" is
/// served by the nearest certifier — an Edge or a regional Relay — never by the Sequencer).
/// The order is the round trip of an empty `Validate`, measured every second.
/// A request goes to the nearest certifier; on a transport failure to the next one. A reply
/// of `false` is final (fail closed); any certifier's `true` is a valid certificate (the draft
/// guarantee holds at whichever certifier answered).
pub struct Certifiers {
    list: Vec<Certifier>,
    /// Indices into `list`, nearest first.
    order: std::sync::Mutex<Vec<usize>>,
}

impl Certifiers {
    pub fn new(spec: &str) -> Arc<Certifiers> {
        let list: Vec<Certifier> = spec
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(|a| Certifier::new(a.to_string()))
            .collect();
        assert!(!list.is_empty(), "PRESSAGIO_CERTIFIER: no address");
        let order = (0..list.len()).collect();
        Arc::new(Certifiers {
            list,
            order: std::sync::Mutex::new(order),
        })
    }

    /// Measure every certifier's round trip and reorder (unreachable ones last).
    pub async fn probe(&self) -> Vec<(String, Option<Duration>)> {
        let mut rtts = Vec::with_capacity(self.list.len());
        for c in &self.list {
            let t0 = tokio::time::Instant::now();
            let r = c
                .try_validate(Epoch(0), &[], Duration::from_millis(500))
                .await;
            rtts.push(r.map(|_| t0.elapsed()));
        }
        let mut idx: Vec<usize> = (0..self.list.len()).collect();
        idx.sort_by_key(|i| rtts[*i].unwrap_or(Duration::MAX));
        *self.order.lock().expect("order") = idx;
        self.list
            .iter()
            .zip(rtts)
            .map(|(c, r)| (c.addr.clone(), r))
            .collect()
    }

    /// Probe now and every second, in the background.
    pub fn spawn_prober(self: &Arc<Self>) {
        if self.list.len() < 2 {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                let r = me.probe().await;
                if pressagio_proxy::env::debug() {
                    eprintln!("pressagio-edge: certifier round trips {r:?}");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    /// Validate at the nearest reachable certifier; `false` when none answers `true`.
    pub async fn validate(&self, epoch: Epoch, entries: &[Entry], timeout: Duration) -> bool {
        let order = self.order.lock().expect("order").clone();
        for i in order {
            if let Some(ok) = self.list[i].try_validate(epoch, entries, timeout).await {
                return ok;
            }
        }
        false
    }
}

/// Tokens of an entry as the backpack stores them.
pub fn token_words(t: &[Token]) -> Vec<u64> {
    t.iter().map(|x| x.0).collect()
}

/// Inverse of [`token_words`].
pub fn tokens_of(w: &[u64]) -> Vec<Token> {
    w.iter().map(|x| Token(*x)).collect()
}
