//! Session plumbing shared by the Gate and the Edge.
//!
//! A client's messages are read by a dedicated task (so that a client that pipelines without
//! reading never deadlocks the proxy) and grouped: a simple `Query`, or an extended-protocol
//! sequence up to `Sync` (or `Flush`). The proxies handle one group at a time: they decide,
//! send what they need upstream (possibly with hidden groups of their own before or after the
//! client's), and relay the responses up to `ReadyForQuery` with [`relay`]. Every group sent
//! upstream ends in exactly one `ReadyForQuery`, which is what makes hiding injected groups
//! simple and exact.

pub mod certify;
pub mod env;
pub mod startup;
pub mod stream;
pub mod wall;

pub use startup::{
    accept_startup, connect_upstream, frontend, is_replication, own_flight, own_prepare,
    own_prepared, passthrough,
};

use bytes::{Bytes, BytesMut};
use pressagio_pgwire::backend::Backend;
use pressagio_pgwire::{Framer, Message, StartupPacket, encode_startup};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

pub fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
}

/// Cancel-safe message reader: bytes only enter the buffer when a read completes.
pub struct MsgReader<R> {
    r: R,
    buf: BytesMut,
    framer: Framer,
}

impl<R: AsyncRead + Unpin> MsgReader<R> {
    pub fn new(r: R) -> Self {
        MsgReader {
            r,
            buf: BytesMut::with_capacity(16 * 1024),
            framer: Framer::default(),
        }
    }

    async fn fill(&mut self) -> std::io::Result<()> {
        if self.buf.capacity() - self.buf.len() < 4096 {
            self.buf.reserve(16 * 1024);
        }
        let n = self.r.read_buf(&mut self.buf).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        Ok(())
    }

    pub async fn startup(&mut self) -> std::io::Result<StartupPacket> {
        loop {
            if let Some(p) = self.framer.startup(&mut self.buf).map_err(io_err)? {
                return Ok(p);
            }
            self.fill().await?;
        }
    }

    pub async fn message(&mut self) -> std::io::Result<Message> {
        loop {
            if let Some(m) = self.framer.message(&mut self.buf).map_err(io_err)? {
                return Ok(m);
            }
            self.fill().await?;
        }
    }

    /// A single raw byte (the answer to `SSLRequest`).
    pub async fn byte(&mut self) -> std::io::Result<u8> {
        while self.buf.is_empty() {
            self.fill().await?;
        }
        let b = self.buf[0];
        let _ = self.buf.split_to(1);
        Ok(b)
    }
}

pub struct MsgWriter<W> {
    w: W,
    buf: BytesMut,
}

impl<W: AsyncWrite + Unpin> MsgWriter<W> {
    pub fn new(w: W) -> Self {
        MsgWriter {
            w,
            buf: BytesMut::with_capacity(16 * 1024),
        }
    }
    pub fn push(&mut self, m: &Message) {
        m.encode(&mut self.buf);
    }
    pub fn push_raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }
    pub fn push_startup(&mut self, p: &StartupPacket) {
        encode_startup(p, &mut self.buf);
    }
    pub fn pending(&self) -> usize {
        self.buf.len()
    }
    /// Cancel safe: what was written is removed from the buffer, so a `flush` dropped in a
    /// `select!` resumes where it stopped ([`flush_reading`]).
    pub async fn flush(&mut self) -> std::io::Result<()> {
        if !self.buf.is_empty() {
            self.w.write_all_buf(&mut self.buf).await?;
        }
        self.w.flush().await
    }
}

/// Flush `w` while reading `r` into its buffer (messages are framed later, in order, by
/// [`MsgReader::message`]). PostgreSQL stops reading its input while its output is full, so a
/// proxy that writes a long pipeline (50 000 `Bind`/`Execute` before the `Sync`) without
/// reading the results deadlocks with the server.
pub async fn flush_reading<W, R>(w: &mut MsgWriter<W>, r: &mut MsgReader<R>) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
    R: AsyncRead + Unpin,
{
    loop {
        tokio::select! {
            res = w.flush() => return res,
            res = r.fill() => res?,
        }
    }
}

impl<W: AsyncWrite + Unpin> MsgWriter<W> {
    pub async fn shutdown(&mut self) {
        let _ = self.flush().await;
        let _ = self.w.shutdown().await;
    }
}

/// Spawn the task that reads a client's messages into a channel.
pub fn spawn_reader<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: MsgReader<R>,
) -> mpsc::UnboundedReceiver<Message> {
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok(m) = reader.message().await {
            let end = m.tag == b'X';
            if tx.send(m).is_err() || end {
                break;
            }
        }
    });
    rx
}

/// Signal of a client that went away without `Terminate` (EOF or a read error). A client that
/// sent `Terminate` is not "gone": PostgreSQL itself finishes what is running before it reads
/// the `Terminate`.
#[derive(Clone)]
pub struct ClientGone(tokio::sync::watch::Receiver<bool>);

impl ClientGone {
    /// Completes once the client is gone; never completes otherwise.
    pub async fn wait(&mut self) {
        if self.0.wait_for(|g| *g).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// [`spawn_reader`] that also reports an abrupt end of the client ([`ClientGone`]) right
/// away, even while messages are still queued or nobody reads the channel.
pub fn spawn_reader_watched<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: MsgReader<R>,
) -> (mpsc::UnboundedReceiver<Message>, ClientGone) {
    let (tx, rx) = mpsc::unbounded_channel();
    let (gone_tx, gone_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        loop {
            match reader.message().await {
                Ok(m) => {
                    let end = m.tag == b'X';
                    if tx.send(m).is_err() || end {
                        return;
                    }
                }
                Err(_) => {
                    let _ = gone_tx.send(true);
                    return;
                }
            }
        }
    });
    (rx, ClientGone(gone_rx))
}

/// One unit of client work.
#[derive(Debug, Clone)]
pub enum Group {
    /// A simple `Query`.
    Simple(Message),
    /// Extended protocol up to and including `Sync` (`sync = true`) or `Flush`.
    Extended {
        msgs: Vec<Message>,
        sync: bool,
    },
    /// Any other single message (function call, stray copy data, unknown tags).
    Single(Message),
    Terminate,
}

impl Group {
    pub fn messages(&self) -> &[Message] {
        match self {
            Group::Simple(m) | Group::Single(m) => std::slice::from_ref(m),
            Group::Extended { msgs, .. } => msgs,
            Group::Terminate => &[],
        }
    }
    /// Whether the group ends with the client's `Flush` (rather than a pause, see [`PAUSE`]).
    pub fn ends_with_flush(&self) -> bool {
        matches!(self, Group::Extended { msgs, sync: false } if msgs.last().is_some_and(|m| m.tag == b'H'))
    }
    /// Whether the upstream answers this group with a `ReadyForQuery`.
    pub fn ends_with_ready(&self) -> bool {
        match self {
            Group::Simple(_) => true,
            Group::Extended { sync, .. } => *sync,
            Group::Single(m) => m.tag == b'F',
            Group::Terminate => false,
        }
    }
    pub fn push_to<W: AsyncWrite + Unpin>(&self, w: &mut MsgWriter<W>) {
        match self {
            Group::Simple(m) | Group::Single(m) => w.push(m),
            Group::Extended { msgs, .. } => msgs.iter().for_each(|m| w.push(m)),
            Group::Terminate => {}
        }
    }

    /// Push a pipeline segment and make the server answer it now. PostgreSQL buffers the
    /// responses of extended messages until `Sync`, `Flush` or a full buffer, so a segment cut
    /// by a pause ([`PAUSE`]) needs a `Flush` of our own before anything waits for its
    /// responses (a `Flush` only forces output; the client gets its responses earlier, which
    /// the protocol allows).
    pub fn push_segment_to<W: AsyncWrite + Unpin>(&self, w: &mut MsgWriter<W>) {
        self.push_to(w);
        if matches!(self, Group::Extended { sync: false, .. }) && !self.ends_with_flush() {
            w.push(&Message {
                tag: b'H',
                body: bytes::Bytes::new(),
            });
        }
    }
}

/// How the responses of one upstream group are handled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Pass everything to the client. With `hold_z` the final `ReadyForQuery` is not passed
    /// (the caller sends its own). With `record`, the forwarded bytes (minus `Z`) are kept.
    Forward { hold_z: bool, record: bool },
    /// Pass only notifications and parameter changes; keep the error, if any.
    Hide,
    /// Like `Hide`, but keep the `DataRow` bodies.
    Capture,
    /// Like `Hide` for the client, but keep every byte (minus `Z`) as `Forward` with `record`
    /// would: a fill the Edge makes on its own (refresh-ahead), whose answer no client asked for.
    Record,
}

/// What came back for one upstream group.
#[derive(Debug, Default)]
pub struct Outcome {
    pub status: u8,
    pub error: Option<Message>,
    pub rows: Vec<Bytes>,
    /// Forwarded bytes (only with `record`), without the final `ReadyForQuery`.
    pub recorded: BytesMut,
    /// Row descriptions seen (for the Edge's output-type check).
    pub row_descriptions: Vec<Bytes>,
    /// Anything that makes a result unfit for caching: notices, copy, portal suspension.
    pub uncacheable: bool,
    /// Parameter changes reported by the server.
    pub parameter_status: Vec<(String, String)>,
}

pub fn ready(status: u8) -> Message {
    // Static bodies: no allocation per answered request.
    let body: &'static [u8] = match status {
        b'I' => b"I",
        b'T' => b"T",
        b'E' => b"E",
        _ => return Message::new(b'Z', vec![status]),
    };
    Message::new(b'Z', bytes::Bytes::from_static(body))
}

pub fn error_message(severity: &str, code: &str, text: &str) -> Message {
    Backend::ErrorResponse {
        fields: vec![
            (b'S', severity.to_string()),
            (b'V', severity.to_string()),
            (b'C', code.to_string()),
            (b'M', text.to_string()),
        ],
    }
    .encode()
    .expect("encodable")
}

pub fn command_complete(tag: &str) -> Message {
    Backend::CommandComplete {
        tag: tag.to_string(),
    }
    .encode()
    .expect("encodable")
}

/// Relay the responses of one upstream group, up to its `ReadyForQuery`. During `COPY FROM
/// STDIN` the client's `CopyData`/`CopyDone`/`CopyFail` are pulled from `client_rx` and sent
/// upstream.
pub async fn relay<R, UW, CW>(
    up_r: &mut MsgReader<R>,
    up_w: &mut MsgWriter<UW>,
    client: &mut MsgWriter<CW>,
    client_rx: &mut mpsc::UnboundedReceiver<Message>,
    mode: Mode,
) -> std::io::Result<Outcome>
where
    R: AsyncRead + Unpin,
    UW: AsyncWrite + Unpin,
    CW: AsyncWrite + Unpin,
{
    relay_until(up_r, up_w, client, client_rx, mode, Stop::Ready, false).await
}

/// When [`relay_until`] stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// At the group's `ReadyForQuery`.
    Ready,
    /// After this many terminal responses (see [`expected_terminals`]) or the first
    /// `ErrorResponse`, whichever comes first: the responses of messages sent without `Sync`
    /// (pipeline segments, ended by `Flush`). After an error the server skips every message up
    /// to the next `Sync`, so nothing else is owed.
    Terminals(usize),
}

/// Name and value of a `ParameterStatus`.
pub fn parameter_status(m: &Message) -> Option<(String, String)> {
    match Backend::decode(m) {
        Ok(Backend::ParameterStatus { name, value }) => Some((name, value)),
        _ => None,
    }
}

/// Backend messages that complete the response to one frontend message of the extended
/// protocol: `ParseComplete`, `BindComplete`, `CloseComplete`, `CommandComplete`,
/// `EmptyQueryResponse`, `PortalSuspended`, `NoData` and `RowDescription` (the last two end a
/// `Describe`; a statement `Describe` sends `ParameterDescription` first).
pub fn is_terminal(tag: u8) -> bool {
    matches!(tag, b'1' | b'2' | b'3' | b'C' | b'I' | b's' | b'n' | b'T')
}

/// Terminal responses owed by `msgs` when every message succeeds: one per `Parse`, `Bind`,
/// `Describe`, `Execute` and `Close`; none for `Flush`, `Sync` (which owes a
/// `ReadyForQuery` instead) and the copy messages.
pub fn expected_terminals<'a>(msgs: impl IntoIterator<Item = &'a Message>) -> usize {
    msgs.into_iter()
        .filter(|m| matches!(m.tag, b'P' | b'B' | b'D' | b'E' | b'C'))
        .count()
}

/// A response still owed, or to hide, for messages sent upstream without waiting for them
/// (pipeline segments and the proxies' hidden statements).
#[derive(Debug, Clone, Copy)]
pub enum Owed {
    /// Terminal responses (see [`is_terminal`]).
    Terminals { hide: bool, n: usize },
    /// The `ReadyForQuery` of a `Sync`.
    Ready { hide: bool },
}

/// The responses owed, in the order the upstream sends them.
#[derive(Debug, Default)]
pub struct OwedQueue(std::collections::VecDeque<Owed>);

impl OwedQueue {
    pub fn push(&mut self, o: Owed) {
        self.0.push_back(o);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Account for one upstream message with tag `tag`; `true` when it goes to the client.
    /// Asynchronous messages always do. After an error the server skips everything up to the
    /// next `Sync`, so no terminal response is owed any more.
    pub fn route(&mut self, tag: u8) -> bool {
        match tag {
            b'N' | b'A' | b'S' => true,
            b'E' => {
                while matches!(self.0.front(), Some(Owed::Terminals { .. })) {
                    self.0.pop_front();
                }
                true
            }
            b'Z' => !matches!(self.0.pop_front(), Some(Owed::Ready { hide: true })),
            t => {
                let hide = matches!(
                    self.0.front(),
                    Some(Owed::Terminals { hide: true, .. } | Owed::Ready { hide: true })
                );
                if is_terminal(t)
                    && let Some(Owed::Terminals { n, .. }) = self.0.front_mut()
                {
                    *n -= 1;
                    if *n == 0 {
                        self.0.pop_front();
                    }
                }
                !hide
            }
        }
    }
}

/// How long a client may pause in the middle of a group (after `Parse`/`Bind`/`Execute`
/// without `Sync` or `Flush`) before the proxies treat what arrived as a pipeline segment and
/// forward it. PostgreSQL executes such messages as they arrive and reports an error at once;
/// a client that waits for that (libpq pipeline mode without `Sync`) would otherwise wait
/// forever.
pub const PAUSE: std::time::Duration = std::time::Duration::from_millis(2);

/// Relay responses until `stop`. `extended`: the group being relayed is an extended-protocol
/// group (it matters for `COPY FROM STDIN`, see [`copy_in`]).
#[allow(clippy::too_many_arguments)]
pub async fn relay_until<R, UW, CW>(
    up_r: &mut MsgReader<R>,
    up_w: &mut MsgWriter<UW>,
    client: &mut MsgWriter<CW>,
    client_rx: &mut mpsc::UnboundedReceiver<Message>,
    mode: Mode,
    stop: Stop,
    extended: bool,
) -> std::io::Result<Outcome>
where
    R: AsyncRead + Unpin,
    UW: AsyncWrite + Unpin,
    CW: AsyncWrite + Unpin,
{
    let mut out = Outcome::default();
    let mut owed = match stop {
        Stop::Ready => usize::MAX,
        Stop::Terminals(n) => n,
    };
    if owed == 0 {
        return Ok(out);
    }
    loop {
        let m = match up_r.message().await {
            Ok(m) => m,
            Err(e) => {
                // Deliver what already arrived (typically a FATAL `E` sent just before the
                // server closed the connection).
                if matches!(mode, Mode::Forward { .. }) {
                    let _ = client.flush().await;
                }
                return Err(e);
            }
        };
        match m.tag {
            b'Z' => {
                out.status = m.body.first().copied().unwrap_or(b'I');
                if let Mode::Forward { hold_z: false, .. } = mode {
                    client.push(&m);
                }
                if matches!(mode, Mode::Forward { .. }) {
                    client.flush().await?;
                }
                return Ok(out);
            }
            b'E' => {
                out.error = Some(m.clone());
                out.uncacheable = true;
            }
            b'N' => out.uncacheable = true,
            b's' | b'G' | b'H' | b'W' | b'd' | b'c' => out.uncacheable = true,
            b'S' => {
                // A parameter change or a notification inside a result must not be replayed.
                out.uncacheable = true;
                if let Ok(Backend::ParameterStatus { name, value }) = Backend::decode(&m) {
                    out.parameter_status.push((name, value));
                }
            }
            b'A' => out.uncacheable = true,
            b'T' => out.row_descriptions.push(m.body.clone()),
            _ => {}
        }
        match mode {
            Mode::Forward { record, .. } => {
                client.push(&m);
                if record {
                    m.encode(&mut out.recorded);
                }
                // Asynchronous messages (notice, notification, parameter change) are
                // delivered as they arrive, not held until `ReadyForQuery`.
                if client.pending() > 64 * 1024 || matches!(m.tag, b'N' | b'A' | b'S') {
                    client.flush().await?;
                }
            }
            Mode::Hide | Mode::Capture | Mode::Record => {
                if matches!(m.tag, b'A' | b'S') {
                    client.push(&m);
                    client.flush().await?;
                }
                if mode == Mode::Capture && m.tag == b'D' {
                    out.rows.push(m.body.clone());
                }
                if mode == Mode::Record {
                    m.encode(&mut out.recorded);
                }
            }
        }
        if let Stop::Terminals(_) = stop {
            if m.tag == b'E' {
                if matches!(mode, Mode::Forward { .. }) {
                    client.flush().await?;
                }
                return Ok(out);
            }
            if is_terminal(m.tag) {
                owed -= 1;
                if owed == 0 {
                    if matches!(mode, Mode::Forward { .. }) {
                        client.flush().await?;
                    }
                    return Ok(out);
                }
            }
        }
        if m.tag == b'G' {
            client.flush().await?;
            copy_in(client_rx, up_w, extended && stop == Stop::Ready).await?;
        }
    }
}

/// `COPY FROM STDIN` started (its `CopyInResponse` reached the client): stream the client's
/// messages upstream until `CopyDone` or `CopyFail`.
///
/// `extended`: the `COPY` came from an extended-protocol group that ended with `Sync`. The
/// server ignores `Sync` and `Flush` received during copy-in, so that `Sync` was consumed
/// without a reply. After the copy ends, the server waits for the client's next `Sync`: libpq
/// sends one after `CopyDone`, and pgjdbc after the `CopyFail` it answers an unexpected
/// `CopyInResponse` with. That `Sync` belongs to this group (its `ReadyForQuery` is the
/// group's), so it is forwarded here too. Otherwise the server would wait for it while the
/// proxy waits for the server.
pub async fn copy_in<W>(
    client_rx: &mut mpsc::UnboundedReceiver<Message>,
    up_w: &mut MsgWriter<W>,
    extended: bool,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut ended = false;
    loop {
        let Some(c) = client_rx.recv().await else {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        };
        let last = if ended {
            c.tag == b'S'
        } else {
            ended = matches!(c.tag, b'c' | b'f');
            ended && !extended
        };
        up_w.push(&c);
        if ended || up_w.pending() > 64 * 1024 {
            up_w.flush().await?;
        }
        if last {
            return Ok(());
        }
    }
}

/// Decode the first column of a `DataRow` body as text (`None` = NULL or malformed).
pub fn first_column_text(row: &Bytes) -> Option<String> {
    columns_text(row).into_iter().next().flatten()
}

/// Decode every column of a `DataRow` body as text.
pub fn columns_text(row: &Bytes) -> Vec<Option<String>> {
    let mut r = pressagio_pgwire::Reader::new(row.clone());
    let Ok(n) = r.i16() else {
        return vec![];
    };
    let mut out = Vec::new();
    for _ in 0..n.max(0) {
        let Ok(len) = r.i32() else {
            return out;
        };
        if len < 0 {
            out.push(None);
            continue;
        }
        match r.bytes(len as usize) {
            Ok(b) => out.push(String::from_utf8(b.to_vec()).ok()),
            Err(_) => return out,
        }
    }
    out
}

/// Serve `GET /metrics` (plain text) on `addr`; `render` produces the body.
pub async fn serve_metrics<F>(addr: String, render: F) -> std::io::Result<()>
where
    F: Fn() -> String + Send + Sync + 'static,
{
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let render = std::sync::Arc::new(render);
    loop {
        let (mut sock, _) = listener.accept().await?;
        let render = render.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let body = render();
            let resp = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });
    }
}

/// Named counters rendered as `name value` lines.
///
/// Counted on every request: a name is found through a small open-addressing index (a hash of
/// its length and three of its bytes, then one string comparison), not by scanning the list.
#[derive(Default)]
pub struct Counters {
    names: &'static [&'static str],
    values: Vec<std::sync::atomic::AtomicU64>,
    /// `index[h & mask]` = position in `names` + 1, 0 = empty; linear probing.
    index: Vec<u16>,
}

impl Counters {
    pub fn new(names: &'static [&'static str]) -> Self {
        let size = (names.len() * 4).next_power_of_two().max(8);
        let mut index = vec![0u16; size];
        for (i, n) in names.iter().enumerate() {
            let mut h = Self::hash(n) & (size - 1);
            while index[h] != 0 {
                h = (h + 1) & (size - 1);
            }
            index[h] = u16::try_from(i + 1).expect("fewer than 65535 counters");
        }
        Counters {
            names,
            values: names
                .iter()
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect(),
            index,
        }
    }

    #[inline]
    fn hash(name: &str) -> usize {
        let b = name.as_bytes();
        let (first, mid, last) = match b {
            [] => (0, 0, 0),
            _ => (b[0], b[b.len() / 2], b[b.len() - 1]),
        };
        let h = (b.len() as u32)
            .wrapping_mul(0x9E37_79B9)
            .wrapping_add((first as u32) << 16 | (mid as u32) << 8 | last as u32)
            .wrapping_mul(0x85EB_CA6B);
        (h ^ (h >> 15)) as usize
    }

    #[inline]
    fn position(&self, name: &str) -> Option<usize> {
        let mask = self.index.len().checked_sub(1)?;
        let mut h = Self::hash(name) & mask;
        loop {
            match self.index[h] {
                0 => return None,
                i if self.names[i as usize - 1] == name => return Some(i as usize - 1),
                _ => h = (h + 1) & mask,
            }
        }
    }

    pub fn add(&self, name: &str, v: u64) {
        if let Some(i) = self.position(name) {
            self.values[i].fetch_add(v, std::sync::atomic::Ordering::Relaxed);
        } else {
            debug_assert!(false, "unknown counter {name}");
        }
    }
    pub fn inc(&self, name: &str) {
        self.add(name, 1)
    }
    pub fn get(&self, name: &str) -> u64 {
        self.position(name).map_or(0, |i| {
            self.values[i].load(std::sync::atomic::Ordering::Relaxed)
        })
    }
    pub fn render(&self, prefix: &str) -> String {
        use std::fmt::Write;
        let mut s = String::new();
        for (n, v) in self.names.iter().zip(&self.values) {
            let _ = writeln!(
                s,
                "{prefix}_{n} {}",
                v.load(std::sync::atomic::Ordering::Relaxed)
            );
        }
        s
    }
}

/// Relay authentication between a client and an upstream until the upstream's first
/// `ReadyForQuery`, which is returned (not forwarded). `Ok(None)`: authentication failed and
/// the error was forwarded.
pub async fn relay_auth<CR, CW, UR, UW>(
    creader: &mut MsgReader<CR>,
    client: &mut MsgWriter<CW>,
    up_r: &mut MsgReader<UR>,
    up_w: &mut MsgWriter<UW>,
    params: &mut Vec<(String, String)>,
) -> std::io::Result<Option<Message>>
where
    CR: AsyncRead + Unpin,
    CW: AsyncWrite + Unpin,
    UR: AsyncRead + Unpin,
    UW: AsyncWrite + Unpin,
{
    loop {
        let m = up_r.message().await?;
        match m.tag {
            b'R' => {
                client.push(&m);
                client.flush().await?;
                let code = m
                    .body
                    .get(..4)
                    .map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                    .unwrap_or(-1);
                // Cleartext, MD5, SASL initial and SASL continue expect a client answer.
                if matches!(code, 3 | 5 | 10 | 11) {
                    let r = creader.message().await?;
                    up_w.push(&r);
                    up_w.flush().await?;
                }
            }
            b'E' => {
                client.push(&m);
                client.flush().await?;
                return Ok(None);
            }
            b'S' => {
                if let Ok(Backend::ParameterStatus { name, value }) = Backend::decode(&m) {
                    params.push((name, value));
                }
                client.push(&m);
            }
            b'Z' => return Ok(Some(m)),
            _ => client.push(&m),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(tag: u8) -> Message {
        Message {
            tag,
            body: Bytes::new(),
        }
    }

    #[test]
    fn counters_find_every_name() {
        static NAMES: &[&str] = &[
            "a",
            "hits",
            "miss_cold",
            "miss_context",
            "x_y",
            "hitz",
            "zits",
        ];
        let c = Counters::new(NAMES);
        for (i, n) in NAMES.iter().enumerate() {
            c.add(n, i as u64 + 1);
        }
        for (i, n) in NAMES.iter().enumerate() {
            assert_eq!(c.get(n), i as u64 + 1, "{n}");
        }
        assert_eq!(c.get("nope"), 0);
        assert_eq!(c.get(""), 0);
    }

    /// What `copy_in` sends upstream when the client sends `msgs` (all queued at once).
    async fn copied(msgs: &[u8], extended: bool) -> Vec<u8> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        for &t in msgs {
            tx.send(m(t)).unwrap();
        }
        let mut up = MsgWriter::new(Vec::new());
        copy_in(&mut rx, &mut up, extended).await.unwrap();
        let mut left = Vec::new();
        while let Ok(x) = rx.try_recv() {
            left.push(x.tag);
        }
        up.flush().await.unwrap();
        // Every message here has an empty body: 5 bytes each.
        let sent: Vec<u8> = up.w.chunks(5).map(|c| c[0]).collect();
        assert_eq!(sent.len() + left.len(), msgs.len());
        sent
    }

    #[tokio::test]
    async fn copy_in_forwards_the_sync_of_an_extended_group() {
        // pgjdbc: CopyFail + Sync; the next group stays with the client reader.
        assert_eq!(copied(b"fSQ", true).await, b"fS");
        // libpq in extended mode: data, CopyDone, Sync.
        assert_eq!(copied(b"ddcSQ", true).await, b"ddcS");
        // Simple query: the copy ends the exchange.
        assert_eq!(copied(b"ddcQ", false).await, b"ddc");
    }
}
