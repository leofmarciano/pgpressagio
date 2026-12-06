//! The link between a stateless Gate and a remote Sequencer.
//!
//! Gate side ([`Link`]): registrations go to the Sequencer and wait for its reply, releases
//! come back as `RELEASE` messages, resolutions go out as `RESOLVE`. The link fails closed:
//! when it drops, every registration in flight and every wait for a release fails (the
//! `COMMIT` is not forwarded), and the Sequencer resolves this link's omens itself once their
//! backends are gone (it terminates them first).
//!
//! Sequencer side ([`serve_gate`]): one task per link, called from the stream listener when a
//! connection opens with `GATE_HELLO`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use pressagio_core::sequencer::SeqError;
use pressagio_core::token::Token;
use pressagio_core::types::{BackendId, Epoch, Owner, RegId};
use pressagio_proto::{Msg, PROTOCOL_VERSION, encode_msg};
use pressagio_proxy::io_err;
use pressagio_proxy::stream::{encoded, read_msg};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

use crate::state::{Gate, Reg, ReleaseError};

type Reply = Result<(Epoch, RegId), String>;

/// Bytes queued for the Sequencer beyond which the link is closed: a Sequencer that stopped
/// reading without closing must not make the Gate buffer without bound. Closing hands this
/// link's omens to the Sequencer's cleanup, as any drop does.
const MAX_QUEUED: usize = 16 << 20;

/// Gate side of the link.
#[derive(Default)]
pub struct Link {
    out: std::sync::Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    reqs: std::sync::Mutex<HashMap<u64, oneshot::Sender<Reply>>>,
    waiters: std::sync::Mutex<HashMap<(u64, u64), oneshot::Sender<()>>>,
    /// Registrations handed to a session and not resolved yet, `(epoch, id)` → released.
    /// Guarded with `waiters` by this lock: a `RELEASE` of anything else is dropped.
    released: std::sync::Mutex<HashMap<(u64, u64), bool>>,
    next_req: AtomicU64,
    /// Bytes handed to the writer and not yet written to the socket.
    queued: Arc<AtomicUsize>,
    /// Closes the link (more than [`MAX_QUEUED`] bytes queued).
    congested: tokio::sync::Notify,
    /// Owner id the Sequencer gave this link (0 while unlinked).
    pub gate_id: AtomicU32,
    /// The linked Sequencer's epoch (0 while unlinked).
    pub epoch: AtomicU64,
    /// The lane this link serves in quorum mode (`None`: the single Sequencer, whose epoch is the
    /// Gate's).
    pub lane: Option<usize>,
}

impl Link {
    pub fn for_lane(lane: usize) -> Link {
        Link {
            lane: Some(lane),
            ..Link::default()
        }
    }

    pub fn is_up(&self) -> bool {
        self.out.lock().expect("link out").is_some()
    }

    fn set_epoch(&self, gate: &Gate, e: Epoch) {
        self.epoch.store(e.0, Ordering::Release);
        if self.lane.is_none() {
            gate.set_remote_epoch(e);
        }
    }

    fn send(&self, m: &Msg) -> bool {
        let mut b = Vec::new();
        encode_msg(m, &mut b);
        let mut out = self.out.lock().expect("link out");
        if out.is_none() {
            return false;
        }
        let n = b.len();
        if self.queued.fetch_add(n, Ordering::AcqRel) + n > MAX_QUEUED {
            self.queued.fetch_sub(n, Ordering::AcqRel);
            // Fail closed: nothing more goes out, and the link is closed.
            *out = None;
            self.congested.notify_one();
            return false;
        }
        let sent = out.as_ref().is_some_and(|tx| tx.send(b).is_ok());
        if !sent {
            self.queued.fetch_sub(n, Ordering::AcqRel);
        }
        sent
    }

    /// Registers the omen at the Sequencer and waits for its reply; fails closed when the link
    /// is down or the reply times out.
    pub async fn register(
        &self,
        footprint: Vec<Token>,
        backend: BackendId,
        xid: Option<u64>,
        timeout: Duration,
    ) -> Result<Reg, SeqError> {
        let all = footprint.contains(&Token::all());
        let req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.reqs.lock().expect("link reqs").insert(req, tx);
        let sent = self.send(&Msg::Register {
            req,
            backend,
            xid: xid.unwrap_or(0),
            footprint,
        });
        if !sent {
            self.reqs.lock().expect("link reqs").remove(&req);
            return Err(SeqError::LeaseExpired);
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok((epoch, id)))) => Ok(Reg { id, all, epoch }),
            _ => {
                self.reqs.lock().expect("link reqs").remove(&req);
                Err(SeqError::LeaseExpired)
            }
        }
    }

    /// Waits for the Sequencer's `RELEASE` of `r`.
    pub async fn await_release(&self, r: Reg, timeout: Duration) -> Result<(), ReleaseError> {
        let key = (r.epoch.0, r.id.0);
        let rx = {
            let released = self.released.lock().expect("link released");
            if released.get(&key) == Some(&true) {
                return Ok(());
            }
            if self.out.lock().expect("link out").is_none() {
                return Err(ReleaseError::Lost);
            }
            let (tx, rx) = oneshot::channel();
            // Under the `released` lock: a RELEASE cannot slip in between.
            self.waiters.lock().expect("link waiters").insert(key, tx);
            rx
        };
        let res = tokio::time::timeout(timeout, rx).await;
        self.waiters.lock().expect("link waiters").remove(&key);
        match res {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(ReleaseError::Lost),
            Err(_) => Err(ReleaseError::Timeout),
        }
    }

    /// Resolves the omen at the Sequencer. If the link is down the Sequencer resolves it itself
    /// once the backend is gone.
    pub fn resolve(&self, r: Reg) {
        self.released
            .lock()
            .expect("link released")
            .remove(&(r.epoch.0, r.id.0));
        self.send(&Msg::Resolve {
            epoch: r.epoch,
            id: r.id,
            all: r.all,
        });
    }

    /// Tripwire window of a coarse group, opened at the Sequencer.
    pub fn coarse_open(&self, key: u64, lsn: u64) {
        self.send(&Msg::CoarseOpen { key, lsn });
    }

    /// A registration's reply arrived: hand it to its session, or resolve it if the session
    /// stopped waiting (its `COMMIT` is never forwarded, so the omen is resolved at once, as on
    /// abort; as if it were `ALL`: an extra catalog bump is harmless).
    /// Returns whether it was resolved that way.
    fn on_registered(&self, waiting: Option<oneshot::Sender<Reply>>, result: Reply) -> bool {
        let Ok((epoch, id)) = result else {
            if let Some(tx) = waiting {
                let _ = tx.send(result);
            }
            return false;
        };
        if let Some(tx) = waiting {
            self.released
                .lock()
                .expect("link released")
                .insert((epoch.0, id.0), false);
            if tx.send(Ok((epoch, id))).is_ok() {
                return false;
            }
        }
        self.resolve(Reg {
            id,
            all: true,
            epoch,
        });
        true
    }

    /// Fail everything in flight (fail closed).
    fn down(&self) {
        *self.out.lock().expect("link out") = None;
        self.gate_id.store(0, Ordering::Release);
        self.epoch.store(0, Ordering::Release);
        self.reqs.lock().expect("link reqs").clear();
        let _r = self.released.lock().expect("link released");
        self.waiters.lock().expect("link waiters").clear();
        drop(_r);
        self.released.lock().expect("link released").clear();
    }

    fn on_release(&self, epoch: Epoch, id: RegId) {
        let key = (epoch.0, id.0);
        let mut released = self.released.lock().expect("link released");
        if let Some(tx) = self.waiters.lock().expect("link waiters").remove(&key) {
            let _ = tx.send(());
        }
        // Only for a registration still live: one resolved already is never waited for again.
        if let Some(r) = released.get_mut(&key) {
            *r = true;
        }
    }

    /// The epoch changed at the Sequencer: omens of older epochs are gone.
    fn on_epoch(&self, e: Epoch) {
        let mut released = self.released.lock().expect("link released");
        self.waiters
            .lock()
            .expect("link waiters")
            .retain(|(ep, _), _| *ep >= e.0);
        released.retain(|(ep, _), _| *ep >= e.0);
    }
}

/// Keep the Gate linked to whichever configured Sequencer accepts it.
pub async fn run(gate: Arc<Gate>, link: Arc<Link>, addrs: Vec<String>) {
    let mut i = 0usize;
    loop {
        let addr = addrs[i % addrs.len()].clone();
        i += 1;
        let r = once(&gate, &link, &addr).await;
        link.down();
        gate.counters.inc("link_drops");
        if pressagio_proxy::env::debug() {
            eprintln!("pressagio-gate: link to {addr} ended: {r:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn once(gate: &Arc<Gate>, link: &Arc<Link>, addr: &str) -> std::io::Result<()> {
    let sock = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(addr))
        .await
        .map_err(|_| io_err("connect timeout"))??;
    sock.set_nodelay(true)?;
    let (mut r, mut w) = sock.into_split();
    let b = encoded(&Msg::GateHello {
        version: PROTOCOL_VERSION,
    });
    w.write_all(&b).await?;
    let mut buf = bytes::BytesMut::new();
    let Msg::GateWelcome { epoch, gate_id } =
        tokio::time::timeout(Duration::from_secs(2), read_msg(&mut r, &mut buf))
            .await
            .map_err(|_| io_err("welcome timeout"))??
    else {
        return Err(io_err("expected GATE_WELCOME"));
    };
    link.set_epoch(gate, epoch);
    link.gate_id.store(gate_id, Ordering::Release);
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    link.queued.store(0, Ordering::Release);
    *link.out.lock().expect("link out") = Some(tx);
    let queued = link.queued.clone();
    eprintln!(
        "pressagio-gate: linked to the Sequencer at {addr} (epoch {}, owner id {gate_id})",
        epoch.0
    );
    let writer = tokio::spawn(async move {
        let mut batch = Vec::new();
        while let Some(b) = rx.recv().await {
            batch.extend_from_slice(&b);
            while let Ok(b) = rx.try_recv() {
                batch.extend_from_slice(&b);
            }
            if w.write_all(&batch).await.is_err() {
                return;
            }
            queued.fetch_sub(batch.len(), Ordering::AcqRel);
            batch.clear();
        }
    });
    let read = async {
        loop {
            match read_msg(&mut r, &mut buf).await? {
                Msg::Registered { req, result } => {
                    let waiting = link.reqs.lock().expect("link reqs").remove(&req);
                    if link.on_registered(waiting, result) {
                        gate.counters.inc("link_late_registrations");
                    }
                }
                Msg::Release { epoch, id } => link.on_release(epoch, id),
                Msg::GateEpoch { epoch } => {
                    link.set_epoch(gate, epoch);
                    link.on_epoch(epoch);
                }
                _ => return Err(io_err("unexpected message on the Gate link")),
            }
        }
    };
    let res = tokio::select! {
        r = read => r,
        () = link.congested.notified() => {
            gate.counters.inc("link_congested");
            Err(io_err("the Sequencer stopped reading"))
        }
    };
    writer.abort();
    res
}

static NEXT_LINK_ID: AtomicU32 = AtomicU32::new(1000);

/// Omens of one link not resolved yet: `(epoch, id)` → `(backend, all)`.
type Outstanding = HashMap<(u64, u64), (BackendId, bool)>;

/// Sequencer side of one Gate link.
pub async fn serve_gate(
    gate: Arc<Gate>,
    control: Arc<tokio_postgres::Client>,
    mut r: tokio::net::tcp::OwnedReadHalf,
    mut w: tokio::net::tcp::OwnedWriteHalf,
    mut buf: bytes::BytesMut,
) -> std::io::Result<()> {
    let lid = NEXT_LINK_ID.fetch_add(1, Ordering::Relaxed);
    let mut epochs = gate.epoch_watch.subscribe();
    let b = encoded(&Msg::GateWelcome {
        epoch: gate.epoch(),
        gate_id: lid,
    });
    w.write_all(&b).await?;
    gate.counters.inc("gate_links");
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let writer = tokio::spawn(async move {
        let mut batch = Vec::new();
        while let Some(b) = rx.recv().await {
            batch.extend_from_slice(&b);
            while let Ok(b) = rx.try_recv() {
                batch.extend_from_slice(&b);
            }
            if w.write_all(&batch).await.is_err() {
                return;
            }
            batch.clear();
        }
    });
    let outstanding: Arc<std::sync::Mutex<Outstanding>> = Arc::default();
    let res = async {
        loop {
            let m = tokio::select! {
                m = read_msg(&mut r, &mut buf) => m?,
                c = epochs.changed() => {
                    if c.is_err() {
                        return Ok(());
                    }
                    let e = Epoch(*epochs.borrow_and_update());
                    let b = encoded(&Msg::GateEpoch { epoch: e });
                    let _ = tx.send(b);
                    continue;
                }
            };
            match m {
                Msg::Register {
                    req,
                    backend,
                    xid,
                    footprint,
                } => {
                    let owner = Owner { gate: lid, backend };
                    let xid = (xid != 0).then_some(xid);
                    let result = gate.register_local(footprint, owner, xid);
                    let reply = match &result {
                        Ok(reg) => Ok((reg.epoch, reg.id)),
                        Err(e) => Err(format!("{e:?}")),
                    };
                    let b = encoded(&Msg::Registered { req, result: reply });
                    let _ = tx.send(b);
                    if let Ok(reg) = result {
                        outstanding
                            .lock()
                            .expect("outstanding")
                            .insert((reg.epoch.0, reg.id.0), (backend, reg.all));
                        let gate = gate.clone();
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            if gate.await_release_local(reg).await.is_ok() {
                                let b = encoded(&Msg::Release {
                                    epoch: reg.epoch,
                                    id: reg.id,
                                });
                                let _ = tx.send(b);
                            }
                        });
                    }
                }
                // Membership change: `CFG(V)` followed by `Config` (the coordinator's link;
                // nothing commits: it resolves the omen once released).
                Msg::RegisterConfig { req, notice } => {
                    let backend = BackendId::default();
                    let owner = Owner { gate: lid, backend };
                    let result = gate.register_config_local(owner, notice);
                    let reply = match &result {
                        Ok(reg) => Ok((reg.epoch, reg.id)),
                        Err(e) => Err(format!("{e:?}")),
                    };
                    let b = encoded(&Msg::Registered { req, result: reply });
                    let _ = tx.send(b);
                    if let Ok(reg) = result {
                        // `CFG` commits nothing: resolved without a catalog bump, here if the
                        // coordinator goes away first.
                        outstanding
                            .lock()
                            .expect("outstanding")
                            .insert((reg.epoch.0, reg.id.0), (backend, false));
                        let gate = gate.clone();
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            if gate.await_release_local(reg).await.is_ok() {
                                let b = encoded(&Msg::Release {
                                    epoch: reg.epoch,
                                    id: reg.id,
                                });
                                let _ = tx.send(b);
                            }
                        });
                    }
                }
                // Membership change drain: answer once every omen pending now is resolved, or
                // its epoch is over (the lane's epoch fence ended them).
                Msg::Drain { req } => {
                    gate.counters.inc("drains");
                    let (epoch, ids) = gate.pending_snapshot();
                    let gate = gate.clone();
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        while gate.any_pending(epoch, &ids) {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        let b = encoded(&Msg::Drained { req });
                        let _ = tx.send(b);
                    });
                }
                Msg::Resolve { epoch, id, all } => {
                    outstanding
                        .lock()
                        .expect("outstanding")
                        .remove(&(epoch.0, id.0));
                    gate.resolve_local(Reg { id, all, epoch });
                }
                Msg::CoarseOpen { key, lsn } => {
                    if gate.cfg.tripwire {
                        gate.ledger
                            .lock()
                            .expect("ledger lock")
                            .open_coarse(key, lsn, gate.now());
                    }
                }
                _ => return Err(io_err("unexpected message on a Gate link")),
            }
        }
    }
    .await;
    writer.abort();
    // A Gate that went away: resolve each of its omens once its backend is gone (terminated:
    // a `COMMIT` of it may be in flight).
    let left: Vec<_> = outstanding.lock().expect("outstanding").drain().collect();
    if !left.is_empty() {
        gate.counters.add("gate_link_orphans", left.len() as u64);
        tokio::spawn(async move {
            for ((e, id), (backend, all)) in left {
                crate::control::wait_backend_gone(&control, backend).await;
                gate.resolve_local(Reg {
                    id: RegId(id),
                    all,
                    epoch: Epoch(e),
                });
            }
        });
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    fn linked() -> (Link, mpsc::UnboundedReceiver<Vec<u8>>) {
        let link = Link::default();
        let (tx, rx) = mpsc::unbounded_channel();
        *link.out.lock().unwrap() = Some(tx);
        (link, rx)
    }

    fn reply(link: &Link) -> oneshot::Receiver<Reply> {
        let (tx, rx) = oneshot::channel();
        assert!(!link.on_registered(Some(tx), Ok((Epoch(3), RegId(7)))));
        rx
    }

    #[test]
    fn a_release_after_the_resolution_is_dropped() {
        let (link, _out) = linked();
        let _rx = reply(&link);
        link.on_release(Epoch(3), RegId(7));
        assert_eq!(link.released.lock().unwrap().get(&(3, 7)), Some(&true));
        link.resolve(Reg {
            id: RegId(7),
            all: false,
            epoch: Epoch(3),
        });
        // `RELEASE` sent before the Sequencer saw the `RESOLVE`, and one for an unknown omen.
        link.on_release(Epoch(3), RegId(7));
        link.on_release(Epoch(3), RegId(8));
        assert!(link.released.lock().unwrap().is_empty());
    }

    #[test]
    fn a_reply_nobody_waits_for_is_resolved() {
        let (link, mut out) = linked();
        // The session timed out before the reply was taken.
        assert!(link.on_registered(None, Ok((Epoch(3), RegId(7)))));
        assert!(out.try_recv().is_ok(), "RESOLVE sent");
        // The session timed out after the reply was taken, before reading it.
        let (tx, rx) = oneshot::channel();
        drop(rx);
        assert!(link.on_registered(Some(tx), Ok((Epoch(3), RegId(8)))));
        assert!(out.try_recv().is_ok(), "RESOLVE sent");
        assert!(link.released.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_sequencer_that_stops_reading_closes_the_link() {
        let (link, _out) = linked();
        let big = Msg::Register {
            req: 1,
            backend: BackendId {
                pid: 1,
                backend_start: 1,
            },
            xid: 0,
            footprint: vec![Token::table(1); 100_000],
        };
        let mut sent = 0;
        while link.send(&big) {
            sent += 1;
            assert!(sent < 1_000, "never refused");
        }
        assert!(link.queued.load(Ordering::Acquire) <= MAX_QUEUED);
        assert!(!link.is_up());
        tokio::time::timeout(Duration::from_secs(1), link.congested.notified())
            .await
            .expect("the link is told to close");
        assert!(!link.send(&big), "nothing more goes out");
    }
}
