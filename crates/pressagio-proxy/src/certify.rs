//! The "validate since `c`" service, shared by the Edge and the Relay: a far Edge sends the
//! certificates of the drafts it served; the certifier answers whether every one is still
//! current at a clock reading taken after the request arrived.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use pressagio_core::edge::Certify;
use pressagio_core::types::Epoch;
use pressagio_proto::{Msg, ValidateItem};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};

use crate::Counters;
use crate::stream::{encoded, read_msg};

/// A certifier: the process state that answers `Validate` requests.
pub trait Certifier: Send + Sync + 'static {
    fn counters(&self) -> &Counters;
    fn certify(
        self: Arc<Self>,
        epoch: Epoch,
        items: Vec<ValidateItem>,
    ) -> impl Future<Output = bool> + Send;
}

/// Serve `Validate` requests on `addr`, each answered as soon as it is decided (out of order).
/// Counts `certify_requests`, `certify_ok` and `certify_fail`.
pub async fn serve<C: Certifier>(c: Arc<C>, addr: String, who: &str) {
    let listener = TcpListener::bind(&addr).await.expect("bind certifier");
    eprintln!("{who}: certifier on {addr}");
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        let _ = sock.set_nodelay(true);
        let c = c.clone();
        tokio::spawn(async move {
            let (mut r, mut w) = sock.into_split();
            let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
            let writer = tokio::spawn(async move {
                while let Some(b) = rx.recv().await {
                    if w.write_all(&b).await.is_err() {
                        return;
                    }
                }
            });
            let mut buf = BytesMut::new();
            while let Ok(Msg::Validate { id, epoch, items }) = read_msg(&mut r, &mut buf).await {
                c.counters().inc("certify_requests");
                let c = c.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let ok = c.clone().certify(epoch, items).await;
                    c.counters()
                        .inc(if ok { "certify_ok" } else { "certify_fail" });
                    let _ = tx.send(encoded(&Msg::ValidateReply { id, ok }));
                });
            }
            writer.abort();
        });
    }
}

/// Run `check` until it decides, waking on `heartbeat` (where `closed` advances), for at most
/// `wait`; `false` when it is still undecided then. `waiting` counts the reads parked here.
pub async fn certify_waiting(
    heartbeat: &Notify,
    wait: Duration,
    waiting: Option<&AtomicUsize>,
    mut check: impl FnMut() -> Certify,
) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let notified = heartbeat.notified();
        match check() {
            Certify::Ok => return true,
            Certify::Fail => return false,
            Certify::Wait => {
                if let Some(w) = waiting {
                    w.fetch_add(1, Ordering::AcqRel);
                }
                let woken = tokio::time::timeout_at(deadline, notified).await.is_ok();
                if let Some(w) = waiting {
                    w.fetch_sub(1, Ordering::AcqRel);
                }
                if !woken {
                    return false;
                }
            }
        }
    }
}
