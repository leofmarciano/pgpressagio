//! Connection setup shared by the Gate and the Edge: the startup packet, cancel requests,
//! sessions relayed untouched, and the proxies' own one-flight statements.

use std::time::Duration;

use bytes::Bytes;
use pressagio_pgwire::frontend::Frontend;
use pressagio_pgwire::{Message, StartupPacket};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::{MsgReader, MsgWriter, io_err};

pub type Params = Vec<(String, String)>;

/// Read the client's startup packet, refusing TLS and GSS encryption. A cancel request is
/// forwarded to `upstream` and yields `None`.
pub async fn accept_startup<R, W>(
    creader: &mut MsgReader<R>,
    client: &mut MsgWriter<W>,
    upstream: &str,
) -> std::io::Result<Option<(u32, Params)>>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        match creader.startup().await? {
            StartupPacket::SslRequest | StartupPacket::GssEncRequest => {
                client.push_raw(b"N");
                client.flush().await?;
            }
            p @ StartupPacket::Cancel { .. } => {
                forward_cancel(upstream, &p).await;
                return Ok(None);
            }
            StartupPacket::Startup { protocol, params } => return Ok(Some((protocol, params))),
            StartupPacket::Unknown { .. } => return Err(io_err("unknown startup packet")),
        }
    }
}

async fn forward_cancel(upstream: &str, p: &StartupPacket) {
    if let Ok(s) = TcpStream::connect(upstream).await {
        let (mut r, w) = s.into_split();
        let mut w = MsgWriter::new(w);
        w.push_startup(p);
        if w.flush().await.is_ok() {
            // The server closes the socket once the cancel is processed; clients (pgjdbc) wait
            // for that close before their next statement, so pass it on only then.
            let mut sink = [0u8; 64];
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                while matches!(r.read(&mut sink).await, Ok(n) if n > 0) {}
            })
            .await;
        }
    }
}

/// Whether the startup parameters open a replication (walsender) session.
pub fn is_replication(params: &[(String, String)]) -> bool {
    params.iter().any(|(k, v)| {
        k == "replication"
            && !matches!(
                v.to_ascii_lowercase().as_str(),
                "false" | "off" | "no" | "0"
            )
    })
}

/// Connect to `upstream` and send the startup packet.
pub async fn connect_upstream(
    upstream: &str,
    protocol: u32,
    params: Params,
) -> std::io::Result<(MsgReader<OwnedReadHalf>, MsgWriter<OwnedWriteHalf>)> {
    let up = TcpStream::connect(upstream).await?;
    up.set_nodelay(true)?;
    let (ur, uw) = up.into_split();
    let up_r = MsgReader::new(ur);
    let mut up_w = MsgWriter::new(uw);
    up_w.push_startup(&StartupPacket::Startup { protocol, params });
    up_w.flush().await?;
    Ok((up_r, up_w))
}

/// Relay a session message by message, without looking at it.
pub async fn passthrough(
    mut creader: MsgReader<OwnedReadHalf>,
    mut client: MsgWriter<OwnedWriteHalf>,
    mut up_r: MsgReader<OwnedReadHalf>,
    mut up_w: MsgWriter<OwnedWriteHalf>,
) -> std::io::Result<()> {
    let to_server = async move {
        loop {
            let m = creader.message().await?;
            up_w.push(&m);
            up_w.flush().await?;
            if m.tag == b'X' {
                return Ok::<(), std::io::Error>(());
            }
        }
    };
    let to_client = async move {
        loop {
            let m = up_r.message().await?;
            client.push(&m);
            client.flush().await?;
        }
    };
    tokio::select! {
        r = to_server => r,
        r = to_client => r,
    }
}

/// `f` encoded. Only for messages the proxies build themselves, which always encode.
pub fn frontend(f: Frontend) -> Message {
    f.encode().expect("encodable")
}

/// Messages that (re)create a statement of the proxy's own under `statement`, prepared once
/// and then run with [`own_prepared`].
pub fn own_prepare(statement: &str, sql: &str) -> Vec<Message> {
    vec![
        frontend(Frontend::Close {
            kind: b'S',
            name: statement.into(),
        }),
        frontend(Frontend::Parse {
            statement: statement.into(),
            sql: sql.into(),
            param_types: vec![],
        }),
    ]
}

/// One run of a statement prepared with [`own_prepare`], through the proxy's own `portal`.
/// The portal is closed before (a flight that failed half-way inside a transaction leaves it
/// behind until the transaction ends) and after. Four terminal responses.
pub fn own_prepared(portal: &str, statement: &str) -> Vec<Message> {
    let close = || {
        frontend(Frontend::Close {
            kind: b'P',
            name: portal.into(),
        })
    };
    vec![
        close(),
        frontend(Frontend::Bind {
            portal: portal.into(),
            statement: statement.into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        }),
        frontend(Frontend::Execute {
            portal: portal.into(),
            max_rows: 0,
        }),
        close(),
    ]
}

/// One statement of the proxy's own, under the statement and portal `name`: created, run and
/// closed in one flight, so nothing of it stays in `pg_prepared_statements`.
pub fn own_flight(name: &str, sql: &str, params: Vec<Option<Bytes>>) -> Vec<Message> {
    let close = |kind| {
        frontend(Frontend::Close {
            kind,
            name: name.into(),
        })
    };
    vec![
        // Leftovers of a flight that failed half-way.
        close(b'P'),
        close(b'S'),
        frontend(Frontend::Parse {
            statement: name.into(),
            sql: sql.into(),
            param_types: vec![],
        }),
        frontend(Frontend::Bind {
            portal: name.into(),
            statement: name.into(),
            param_formats: vec![],
            params,
            result_formats: vec![],
        }),
        frontend(Frontend::Execute {
            portal: name.into(),
            max_rows: 0,
        }),
        close(b'P'),
        close(b'S'),
    ]
}
