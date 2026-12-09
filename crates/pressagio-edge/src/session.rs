//! One client session of the Edge: serving, fills, lazy `BEGIN`, session state and cache keys.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use pressagio_core::ClassSet;
use pressagio_core::clock::Clock;
use pressagio_core::edge::{DraftDecision, MissReason, ServeDecision};
use pressagio_pgwire::Message;
use pressagio_pgwire::frontend::Frontend;
use pressagio_proxy::{
    Group, Mode, MsgReader, MsgWriter, Outcome, Owed, OwedQueue, PAUSE, Stop, accept_startup,
    columns_text, command_complete, connect_upstream, error_message, expected_terminals,
    flush_reading, frontend, is_replication, own_flight, passthrough, ready, relay_auth,
    relay_until, spawn_reader,
};
use pressagio_sql::{CacheableQuery, Class, Param, RESERVED_PREFIX, RelationInfo, TxnKind};
use sha2::{Digest, Sha256};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;

use crate::state::{Cached, EdgeState, Flight};

const PROBE_SQL: &str = "SELECT pg_my_temp_schema()::int8::text, current_setting('search_path'), \
                         current_user::text, current_setting('default_transaction_isolation')";

/// The Edge's own statement and portal: created, run and closed in one flight, so nothing of
/// the Edge's stays in `pg_prepared_statements` (the Gate lets `__prs_e_` names through).
const OWN: &str = "__prs_e_o";

fn own(sql: &str) -> Vec<Message> {
    own_flight(OWN, sql, vec![])
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Probe {
    temp: String,
    search_path: String,
    user: String,
    isolation: String,
}

#[derive(Clone, Debug)]
struct Stmt {
    sql: String,
    types: Vec<u32>,
    on_server: bool,
    /// Last row description seen for it (pgjdbc describes only once).
    row_desc: Option<RowDesc>,
}

/// A statement's row description and where it came from.
#[derive(Clone, Debug)]
struct RowDesc {
    body: Bytes,
    /// `None`: sent by the server for the statement it holds (PostgreSQL never changes the
    /// result type of a prepared statement: it fails the execution instead). `Some(k)`: from
    /// the reply of a cache entry of catalog `k`, i.e. the server's description of the same
    /// text and parameter types under catalog `k`; it describes a fill only under catalog `k`.
    catalog: Option<u64>,
}

/// A cacheable read and everything its key is made of.
struct Candidate {
    query: Arc<CacheableQuery>,
    sql: String,
    params: Vec<(Option<Bytes>, bool, u32)>,
    material: Vec<u8>,
    result_formats: Vec<i16>,
    stmt_name: Option<String>,
    /// The bound statement is parsed in the group itself (its result type is the one the
    /// server gives it now).
    parses_bound: bool,
    has_describe: bool,
}

pub struct Session {
    st: Arc<EdgeState>,
    client: MsgWriter<OwnedWriteHalf>,
    rx: mpsc::UnboundedReceiver<Message>,
    /// The client group being processed is an extended-protocol group (for `COPY FROM STDIN`,
    /// see `pressagio_proxy::copy_in`).
    extended: bool,
    up_r: MsgReader<OwnedReadHalf>,
    up_w: MsgWriter<OwnedWriteHalf>,
    /// Transaction status of the upstream session.
    status: u8,
    /// `BEGIN` answered locally, no real transaction opened yet.
    lazy: bool,
    params: BTreeMap<String, String>,
    baseline: Option<Probe>,
    verified: bool,
    opaque: bool,
    stmts: HashMap<String, Stmt, foldhash::fast::RandomState>,
    portals: HashMap<String, String, foldhash::fast::RandomState>,
    unnamed_stale: bool,
    owed: OwedQueue,
    /// Client messages were sent upstream without `Sync` since the last `ReadyForQuery`:
    /// nothing may be answered locally (the server holds part of the pipeline).
    seg_open: bool,
    /// A refused pipeline: client messages are dropped up to its `Sync`.
    discard_until_sync: bool,
    /// An `ErrorResponse` passed through [`Session::upstream_message`].
    saw_error: bool,
    /// An error arrived and its `ReadyForQuery` not yet: the server skips every message up
    /// to the next `Sync`, so nothing is owed for them.
    skipping: bool,
    /// Draft mode: entries answered since the last verification.
    draft: Option<Draft>,
    /// Session id of the last statement (`/* prs_sid=… */`).
    sid: Option<String>,
    /// Cache keys used since the last seal (backpack statistics).
    used_keys: UsedKeys,
    /// SHA-256 of the session part of the key material (user, search path, every reported
    /// parameter); `None` after any of them changed. Keys hash this digest instead of the
    /// session material itself, which is most of the bytes.
    ctx: Option<[u8; 32]>,
}

/// Draft mode state of a session.
#[derive(Default)]
struct Draft {
    /// Every entry a read was answered from since the last verification (hits, drafts and
    /// fills alike: all are verified at the same instant, so the reads of the request are
    /// equivalent to reads on the primary at that instant).
    items: Vec<pressagio_core::edge::Entry>,
    /// A read whose value cannot be verified was answered: the request must be retried.
    broken: bool,
}

pub async fn handle(st: Arc<EdgeState>, sock: TcpStream) {
    st.counters.inc("sessions");
    if let Err(e) = start(st, sock).await
        && pressagio_proxy::env::debug()
    {
        eprintln!("pressagio-edge: session ended: {e}");
    }
}

async fn start(st: Arc<EdgeState>, sock: TcpStream) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let (cr, cw) = sock.into_split();
    let mut creader = MsgReader::new(cr);
    let mut client = MsgWriter::new(cw);
    let Some((protocol, params)) = accept_startup(&mut creader, &mut client, &st.cfg.gate).await?
    else {
        return Ok(());
    };
    let replication = is_replication(&params);
    let (mut up_r, mut up_w) = connect_upstream(&st.cfg.gate, protocol, params).await?;
    if replication {
        // Nothing to cache; relayed untouched (the Gate does the same).
        st.counters.inc("replication_sessions");
        return passthrough(creader, client, up_r, up_w).await;
    }
    let mut ps = Vec::new();
    let Some(final_ready) =
        relay_auth(&mut creader, &mut client, &mut up_r, &mut up_w, &mut ps).await?
    else {
        return Ok(());
    };
    let rx = spawn_reader(creader);
    let mut s = Session {
        st,
        client,
        rx,
        extended: false,
        up_r,
        up_w,
        status: b'I',
        lazy: false,
        params: ps.into_iter().collect(),
        baseline: None,
        verified: false,
        opaque: false,
        stmts: HashMap::default(),
        portals: HashMap::default(),
        unnamed_stale: false,
        owed: OwedQueue::default(),
        seg_open: false,
        discard_until_sync: false,
        saw_error: false,
        skipping: false,
        draft: None,
        sid: None,
        used_keys: UsedKeys::default(),
        ctx: None,
    };
    // Baseline of the clean session.
    s.probe().await?;
    s.client.push(&final_ready);
    s.client.flush().await?;
    let r = s.run().await;
    // What the upstream sent before it went away still reaches the client.
    let _ = s.client.flush().await;
    r
}

fn row_desc_types(body: &Bytes) -> Option<Vec<u32>> {
    let mut r = pressagio_pgwire::Reader::new(body.clone());
    let n = r.i16().ok()?;
    let mut out = Vec::new();
    for _ in 0..n.max(0) {
        r.cstr().ok()?;
        r.i32().ok()?;
        r.i16().ok()?;
        out.push(r.i32().ok()? as u32);
        r.i16().ok()?;
        r.i32().ok()?;
        r.i16().ok()?;
    }
    Some(out)
}

/// The row type of a row description: per column its name, type and type modifier. This is
/// what PostgreSQL compares when it decides that a prepared statement's result type changed;
/// format codes belong to each `Bind`, and the table and column numbers are not compared.
fn row_type(body: &Bytes) -> Option<Vec<(String, u32, i32)>> {
    let mut r = pressagio_pgwire::Reader::new(body.clone());
    let n = r.i16().ok()?;
    let mut out = Vec::new();
    for _ in 0..n.max(0) {
        let name = r.cstr().ok()?;
        r.i32().ok()?;
        r.i16().ok()?;
        let oid = r.i32().ok()? as u32;
        r.i16().ok()?;
        let typmod = r.i32().ok()?;
        r.i16().ok()?;
        out.push((name, oid, typmod));
    }
    Some(out)
}

/// Cache keys used since the last backpack seal.
type UsedKeys = HashSet<[u8; 32], foldhash::fast::RandomState>;

/// Distinct cache keys a session keeps for its next backpack seal: 16 times the keys the
/// per-session statistics keep (`MAX_KEYS_PER_SID` in `state.rs`). That is 128 KiB of keys, and
/// about twice that as the set allocates them, since its table grows in powers of two.
const MAX_USED_KEYS: usize = 4096;

/// Record `key` for the next backpack seal, the only reader of `used`. Nothing is recorded with
/// the backpack off, and at most `MAX_USED_KEYS` distinct keys with it on: only a seal drains the
/// set, and a client that never asks for one would otherwise grow it for as long as its
/// connection lives.
fn note_used_key(used: &mut UsedKeys, backpack: bool, key: [u8; 32]) {
    if backpack && used.len() < MAX_USED_KEYS {
        used.insert(key);
    }
}

/// Do two row descriptions describe the same row type?
fn same_row_type(a: &Bytes, b: &Bytes) -> bool {
    a == b || row_type(a).is_some_and(|x| row_type(b).is_some_and(|y| x == y))
}

/// The error PostgreSQL raises when a prepared statement is bound (or described) after its
/// result type changed (`RevalidateCachedQuery`). The routine is what pgjdbc looks at to
/// re-prepare and retry; the line is PostgreSQL 18's.
fn result_type_changed() -> Message {
    pressagio_pgwire::backend::Backend::ErrorResponse {
        fields: vec![
            (b'S', "ERROR".into()),
            (b'V', "ERROR".into()),
            (b'C', "0A000".into()),
            (b'M', "cached plan must not change result type".into()),
            (b'F', "plancache.c".into()),
            (b'L', "866".into()),
            (b'R', "RevalidateCachedQuery".into()),
        ],
    }
    .encode()
    .expect("encodable")
}

/// The first message with tag `tag` of a recorded reply (backend messages, framed).
fn reply_message(bytes: &Bytes, tag: u8) -> Option<Message> {
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let t = bytes[at];
        let len = u32::from_be_bytes(bytes[at + 1..at + 5].try_into().ok()?) as usize;
        let end = (at + 1).checked_add(len)?;
        if len < 4 || end > bytes.len() {
            return None;
        }
        if t == tag {
            return Some(Message::new(t, bytes.slice(at + 5..end)));
        }
        at = end;
    }
    None
}

/// The body of the first `RowDescription` of a recorded reply.
fn reply_row_desc(bytes: &Bytes) -> Option<Bytes> {
    reply_message(bytes, b'T').map(|m| m.body)
}

/// What re-creating a statement on the server and describing it found.
enum Recheck {
    /// Created, with the result type the client's statement has: the server's now.
    Same,
    /// Not checked: the server skips the group anyway (an earlier error of the segment, or a
    /// failed transaction, where PostgreSQL fails the statement with its own error first).
    Skipped,
    /// Created with another result type (and the server's `ParameterDescription`): PostgreSQL
    /// fails the client's statement; the copy on the server is closed again.
    Changed(Option<Message>),
    /// The server refused to create it (the statement no longer analyzes): its error, which
    /// PostgreSQL raises when it re-analyzes the client's statement. The server now skips up
    /// to the next `Sync`.
    Failed(Message),
}

/// Output types whose text form depends only on reported parameters.
pub fn output_types_ok(types: &[u32], formats: &[i16]) -> bool {
    types.iter().enumerate().all(|(i, t)| {
        let fmt = match formats {
            [] => 0,
            [f] => *f,
            fs => fs.get(i).copied().unwrap_or(0),
        };
        match t {
            16 | 20 | 21 | 23 | 25 | 1042 | 1043 | 2950 | 1700 | 1082 | 1114 | 1184 | 114
            | 3802 => true,
            700 | 701 | 17 => fmt == 1,
            _ => false,
        }
    })
}

/// What `pressagio-sql` needs of the relations an `ANALYZE` reply describes.
pub fn relation_infos(rels: &[pressagio_proto::Relation]) -> Vec<RelationInfo> {
    rels.iter()
        .map(|rel| RelationInfo {
            root_id: rel.root_id,
            columns: rel
                .columns
                .iter()
                .map(|c| pressagio_sql::ColumnInfo {
                    name: c.name.clone(),
                    type_oid: c.type_oid,
                    is_pk: c.is_pk,
                    tracked: c.tracked,
                    deterministic: c.deterministic,
                    range: c.range,
                })
                .collect(),
        })
        .collect()
}

/// The classes an entry depends on (every table it reads), or `None` when a
/// class is out of range (not cacheable).
pub fn relation_classes(rels: &[pressagio_proto::Relation]) -> Option<ClassSet> {
    let mut classes = ClassSet::EMPTY;
    for r in rels {
        if (r.class as usize) >= pressagio_core::MAX_CLASSES {
            return None;
        }
        classes.insert(pressagio_core::ClassId(r.class));
    }
    Some(classes)
}

/// The cache key: the epoch and catalog it is valid in, then the session/statement material.
pub fn cache_key(material: &[u8], epoch: u64, catalog: u64) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(epoch.to_be_bytes());
    h.update(catalog.to_be_bytes());
    h.update(material);
    h.finalize().into()
}

/// Length-prefixed bytes (key material).
pub fn push_bytes(v: &mut Vec<u8>, b: &[u8]) {
    v.extend_from_slice(&(b.len() as u64).to_be_bytes());
    v.extend_from_slice(b);
}

impl Session {
    fn virt_status(&self) -> u8 {
        if self.lazy { b'T' } else { self.status }
    }

    async fn relay(&mut self, mode: Mode) -> std::io::Result<Outcome> {
        let o = relay_until(
            &mut self.up_r,
            &mut self.up_w,
            &mut self.client,
            &mut self.rx,
            mode,
            Stop::Ready,
            self.extended,
        )
        .await?;
        // Up to a `ReadyForQuery`: the server no longer skips.
        self.skipping = false;
        for (k, v) in &o.parameter_status {
            self.params.insert(k.clone(), v.clone());
            self.ctx = None;
        }
        Ok(o)
    }

    /// Send `msgs` (ending with `Sync`) and relay up to `ReadyForQuery`; nothing owed.
    async fn hidden(&mut self, msgs: &[Message], mode: Mode) -> std::io::Result<Outcome> {
        self.drain().await?;
        for m in msgs {
            self.up_w.push(m);
        }
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        self.relay(mode).await
    }

    /// Queue hidden messages in front of the next client messages; a simple `Query` gets
    /// a `Sync` in between (after an error the server would skip the query until a `Sync`).
    fn push_hidden(&mut self, msgs: &[Message], simple: bool) {
        let n = expected_terminals(msgs);
        for m in msgs {
            self.up_w.push(m);
        }
        if n > 0 && !self.skipping {
            self.owed.push(Owed::Terminals { hide: true, n });
        }
        if simple {
            self.up_w.push(&frontend(Frontend::Sync));
            self.owed.push(Owed::Ready { hide: true });
        }
    }

    /// One upstream message, in the order of [`Self::owed`].
    fn upstream_message(&mut self, m: Message) {
        if self.owed.route(m.tag) {
            self.client.push(&m);
        }
        match m.tag {
            b'S' => {
                if let Some((k, v)) = pressagio_proxy::parameter_status(&m) {
                    self.params.insert(k, v);
                    self.ctx = None;
                }
            }
            b'E' => {
                self.saw_error = true;
                self.skipping = true;
            }
            b'Z' => {
                self.status = m.body.first().copied().unwrap_or(b'I');
                self.seg_open = false;
                self.skipping = false;
            }
            _ => {}
        }
    }

    async fn drain(&mut self) -> std::io::Result<()> {
        if self.owed.is_empty() {
            return Ok(());
        }
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        while !self.owed.is_empty() {
            let m = self.up_r.message().await?;
            self.upstream_message(m);
        }
        self.client.flush().await
    }

    fn run_own(sql: &str) -> Vec<Message> {
        let mut v = own(sql);
        v.push(frontend(Frontend::Sync));
        v
    }

    /// Is the session still the clean session the analysis assumes?
    async fn probe(&mut self) -> std::io::Result<()> {
        self.st.counters.inc("probes");
        let o = self
            .hidden(&Self::run_own(PROBE_SQL), Mode::Capture)
            .await?;
        self.status = o.status;
        let Some(row) = o.rows.first() else {
            self.verified = false;
            return Ok(());
        };
        let c = columns_text(row);
        let p = Probe {
            temp: c.first().cloned().flatten().unwrap_or_default(),
            search_path: c.get(1).cloned().flatten().unwrap_or_default(),
            user: c.get(2).cloned().flatten().unwrap_or_default(),
            isolation: c.get(3).cloned().flatten().unwrap_or_default(),
        };
        match &self.baseline {
            None => {
                self.verified = p.temp == "0" && p.isolation == "read committed";
                if !self.verified {
                    self.opaque = true;
                }
                self.baseline = Some(p);
                self.ctx = None;
            }
            Some(b) => {
                self.verified = *b == p;
                if !self.verified {
                    self.opaque = true;
                    self.st.counters.inc("opaque_sessions");
                }
            }
        }
        Ok(())
    }

    async fn run(&mut self) -> std::io::Result<()> {
        let mut pending: Vec<Message> = Vec::new();
        // Look for a ready refresh once the session becomes idle again (a notification sent
        // while it was busy is not repeated).
        let mut look_for_refresh = false;
        loop {
            if std::mem::take(&mut look_for_refresh)
                && pending.is_empty()
                && self.st.refresh_wanted()
            {
                self.try_refresh().await?;
            }
            tokio::select! {
                biased;
                m = self.rx.recv() => {
                    look_for_refresh = true;
                    let Some(m) = m else { return Ok(()) };
                    let group = match (pending.is_empty(), m.tag) {
                        (true, b'Q') => Some(Group::Simple(m)),
                        (true, b'X') => Some(Group::Terminate),
                        (_, b'P' | b'B' | b'D' | b'E' | b'C') => { pending.push(m); None }
                        (_, b'S') => { pending.push(m); Some(Group::Extended { msgs: std::mem::take(&mut pending), sync: true }) }
                        (_, b'H') => { pending.push(m); Some(Group::Extended { msgs: std::mem::take(&mut pending), sync: false }) }
                        (true, _) => Some(Group::Single(m)),
                        (false, _) => { pending.push(m); Some(Group::Extended { msgs: std::mem::take(&mut pending), sync: false }) }
                    };
                    let Some(group) = group else { continue };
                    if matches!(group, Group::Terminate) {
                        return Ok(());
                    }
                    self.process(group).await?;
                }
                // The client paused in the middle of a group: forward it as a pipeline
                // segment (PostgreSQL would already be executing it).
                // Lazy: a disabled branch still evaluates its expression, and `sleep` reads the
                // clock; an `async` block does nothing until it is polled.
                _ = async { tokio::time::sleep(PAUSE).await }, if !pending.is_empty() => {
                    self.st.counters.inc("paused_segments");
                    let g = Group::Extended { msgs: std::mem::take(&mut pending), sync: false };
                    self.process(g).await?;
                }
                m = self.up_r.message() => {
                    let m = m?;
                    self.upstream_message(m);
                    self.client.flush().await?;
                }
                // Refresh-ahead: refreshes became ready; an idle session of the right context
                // runs one.
                _ = self.st.refresh_notify.notified(), if pending.is_empty() && self.refresh_idle() => {
                    self.try_refresh().await?;
                }
            }
        }
    }

    /// Idle and clean: nothing in flight, outside any transaction, the session state the
    /// probe verified (a refresh is an ordinary fill like a client's).
    fn refresh_idle(&self) -> bool {
        self.st.cfg.refresh_max > 0
            && self.status == b'I'
            && !self.lazy
            && self.verified
            && !self.opaque
            && self.owed.is_empty()
            && !self.seg_open
            && self.draft.is_none()
            && !self.discard_until_sync
            && !self.skipping
    }

    /// How to fill `g` again later (refresh-ahead), or `None` if it cannot be replayed on
    /// another idle session: it parses a named statement (which the replay would leave on
    /// the server), or binds an unnamed statement it does not parse.
    fn replay_of(&mut self, g: &Group) -> Option<Arc<crate::refresh::Replay>> {
        if self.st.cfg.refresh_max == 0 {
            return None;
        }
        let ctx = self.context_digest()?;
        let mut named: Vec<(String, String, Vec<u32>)> = Vec::new();
        let mut result_formats = Vec::new();
        match g {
            Group::Simple(_) => {}
            Group::Extended { msgs, sync: true } => {
                let mut parsed_unnamed = false;
                for m in msgs {
                    let name = match Frontend::decode(m).ok()? {
                        Frontend::Parse { statement, .. } => {
                            if !statement.is_empty() {
                                return None;
                            }
                            parsed_unnamed = true;
                            continue;
                        }
                        Frontend::Bind {
                            statement,
                            result_formats: rf,
                            ..
                        } => {
                            result_formats = rf;
                            statement
                        }
                        Frontend::Describe { kind: b'S', name } => name,
                        _ => continue,
                    };
                    if name.is_empty() {
                        if !parsed_unnamed {
                            return None;
                        }
                    } else if !named.iter().any(|(n, _, _)| *n == name) {
                        let s = self.stmts.get(&name)?;
                        named.push((name, s.sql.clone(), s.types.clone()));
                    }
                }
            }
            _ => return None,
        }
        Some(Arc::new(crate::refresh::Replay {
            ctx,
            group: g.clone(),
            named,
            result_formats,
        }))
    }

    /// Can this session replay `r` exactly as the session that filled it did? Same context
    /// (checked by the caller) and the same named statements, none of which the replay would
    /// have to re-create while the client holds its result type (only a client's group
    /// re-creates those, see `recheck`).
    fn replay_fits(&self, r: &crate::refresh::Replay) -> bool {
        r.named.iter().all(|(n, sql, types)| {
            self.stmts.get(n).is_some_and(|s| {
                s.sql == *sql && s.types == *types && (s.on_server || s.row_desc.is_none())
            })
        })
    }

    /// Run a ready refresh this session can replay, if any.
    async fn try_refresh(&mut self) -> std::io::Result<()> {
        if !self.refresh_idle() {
            return Ok(());
        }
        let Some(ctx) = self.context_digest() else {
            return Ok(());
        };
        let st = self.st.clone();
        let taken = st.take_refresh(|key, due| {
            use crate::refresh::Pick;
            let Some(c) = st.lookup(key) else {
                return Pick::Drop;
            };
            let Some(r) = &c.replay else {
                return Pick::Drop;
            };
            // Refilled since (by a reader), or not read since its last fill.
            if c.entry.c >= due || c.hits.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                return Pick::Drop;
            }
            if r.ctx != ctx || !self.replay_fits(r) {
                return Pick::Skip;
            }
            Pick::Take
        });
        let Some((key, due, _slot)) = taken else {
            return Ok(());
        };
        self.refresh(key, due).await
    }

    /// Refill `key` on this idle session: an ordinary fill under the fill rule (the ticket is read before the
    /// query is sent) whose answer goes to the cache only. The client's view of the session
    /// (its unnamed statement, its portals) is restored afterwards: the client did not send
    /// this group.
    async fn refresh(
        &mut self,
        key: [u8; 32],
        due: pressagio_core::types::Tick,
    ) -> std::io::Result<()> {
        let Some(old) = self.st.lookup(&key) else {
            return Ok(());
        };
        let Some(replay) = old.replay.clone() else {
            return Ok(());
        };
        let g = replay.group.clone();
        // Hold the key's single flight: reads that find the entry touched meanwhile wait for
        // this refill (within their wait budget) instead of each paying a miss; a client fill
        // already in flight makes the refresh useless.
        let _flight = match self.st.flight(key) {
            Flight::Leader(guard) => guard,
            Flight::Follower(_) => {
                self.st.counters.inc("refresh_dropped");
                return Ok(());
            }
        };
        let start = self.st.clock.read().raw;
        let Some(ticket) = self.st.begin_fill() else {
            self.st.counters.inc("refresh_rejected");
            return Ok(());
        };
        if ticket.epoch != old.entry.epoch || ticket.catalog != old.entry.catalog || ticket.c < due
        {
            self.st.counters.inc("refresh_rejected");
            return Ok(());
        }
        let unnamed_before = self.stmts.get("").cloned();
        let portals_before = self.portals.clone();
        let prefix = self.prefix(&g);
        if !prefix.is_empty() {
            self.push_hidden(&prefix, false);
        }
        g.push_to(&mut self.up_w);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        self.saw_error = false;
        self.drain().await?;
        let prefix_failed = self.saw_error;
        let o = self.relay(Mode::Record).await?;
        self.status = o.status;
        self.apply_forwarded(&g, &o.row_descriptions);
        self.portals = portals_before;
        let parses_unnamed = g.messages().iter().any(|m| {
            matches!(Frontend::decode(m), Ok(Frontend::Parse { statement, .. }) if statement.is_empty())
        });
        if matches!(g, Group::Simple(_)) || parses_unnamed {
            match unnamed_before {
                // The client's unnamed statement is no longer the server's: re-created on
                // demand by the next group that uses it (see `prefix`).
                Some(mut s) => {
                    s.on_server = false;
                    self.stmts.insert(String::new(), s);
                }
                None => {
                    self.stmts.remove("");
                    self.unnamed_stale = parses_unnamed;
                }
            }
        }
        // Same statement, same catalog: same output types as the fill that made the entry;
        // checked again when the answer describes them.
        let types_ok = o.row_descriptions.last().is_none_or(|rd| {
            row_desc_types(rd).is_some_and(|t| output_types_ok(&t, &replay.result_formats))
        });
        if prefix_failed
            || o.error.is_some()
            || o.uncacheable
            || o.status != b'I'
            || !types_ok
            || o.recorded.len() > self.st.cfg.max_entry
        {
            self.st.counters.inc("refresh_rejected");
            return Ok(());
        }
        match self
            .st
            .complete_fill(ticket, old.entry.tokens.clone(), old.entry.classes)
        {
            Some(entry) => {
                self.st.counters.inc("refreshes");
                let fill_ns = self.st.clock.read().raw.saturating_sub(start);
                self.st.store(
                    key,
                    Cached {
                        entry,
                        bytes: o.recorded.freeze(),
                        fill_ns,
                        imported: false,
                        hits: Default::default(),
                        replay: Some(replay),
                        // Same statement, same catalog: the description of the fill it renews.
                        row_desc: o
                            .row_descriptions
                            .last()
                            .cloned()
                            .or_else(|| old.row_desc.clone()),
                    },
                );
            }
            None => self.st.counters.inc("refresh_rejected"),
        }
        Ok(())
    }

    fn sql_of<'a>(
        &'a self,
        local: &'a [(String, String, Vec<u32>)],
        name: &str,
    ) -> Option<(&'a str, &'a [u32])> {
        match local.iter().rev().find(|(n, _, _)| n == name) {
            Some((_, sql, types)) => Some((sql, types)),
            None => self
                .stmts
                .get(name)
                .map(|s| (s.sql.as_str(), s.types.as_slice())),
        }
    }

    /// The session part of the key material, hashed once per change: the user and search path
    /// of the baseline and every parameter the server reported.
    fn context_digest(&mut self) -> Option<[u8; 32]> {
        if let Some(d) = self.ctx {
            return Some(d);
        }
        let b = self.baseline.as_ref()?;
        let mut material = Vec::with_capacity(512);
        push_bytes(&mut material, b.user.as_bytes());
        push_bytes(&mut material, b.search_path.as_bytes());
        for (k, v) in &self.params {
            push_bytes(&mut material, k.as_bytes());
            push_bytes(&mut material, v.as_bytes());
        }
        let d: [u8; 32] = Sha256::digest(&material).into();
        self.ctx = Some(d);
        Some(d)
    }

    /// Is this group a cacheable read?
    fn candidate(&mut self, g: &Group) -> Option<Candidate> {
        if self.status != b'I' || self.opaque {
            return None;
        }
        let ctx = self.context_digest()?;
        let mut material = Vec::with_capacity(256);
        material.extend_from_slice(&ctx);
        match g {
            Group::Simple(m) => {
                let Ok(Frontend::Query { sql }) = Frontend::decode(m) else {
                    return None;
                };
                // The session mark is not part of the key.
                let sql = crate::intercept::strip_sid(&sql).0.to_string();
                let query = self.st.cacheable(&sql)?;
                material.push(b'Q');
                push_bytes(&mut material, sql.as_bytes());
                Some(Candidate {
                    query,
                    sql,
                    params: vec![],
                    material,
                    result_formats: vec![],
                    stmt_name: None,
                    parses_bound: false,
                    has_describe: true,
                })
            }
            Group::Extended { msgs, sync: true } => {
                // Statements parsed in this group (a group rarely has more than one).
                let mut local: Vec<(String, String, Vec<u32>)> = Vec::new();
                let mut bound: Option<(String, String)> = None;
                let mut parses_bound = false;
                let mut params = Vec::new();
                let mut result_formats = Vec::new();
                let mut executes = 0;
                let mut has_describe = false;
                // Statements described in this group: the row description of the reply must
                // be the bound statement's.
                let mut described: Vec<String> = Vec::new();
                for m in msgs {
                    material.push(m.tag);
                    match Frontend::decode(m).ok()? {
                        Frontend::Parse {
                            statement,
                            sql,
                            param_types,
                        } => {
                            // A named statement that already exists would fail on the server.
                            if !statement.is_empty() && self.stmts.contains_key(&statement) {
                                return None;
                            }
                            let sql = crate::intercept::strip_sid(&sql).0.to_string();
                            push_bytes(&mut material, sql.as_bytes());
                            for t in &param_types {
                                material.extend_from_slice(&t.to_be_bytes());
                            }
                            local.push((statement, sql, param_types));
                        }
                        Frontend::Bind {
                            portal,
                            statement,
                            param_formats,
                            params: ps,
                            result_formats: rf,
                        } => {
                            if bound.is_some() {
                                return None;
                            }
                            parses_bound = local.iter().any(|(n, _, _)| *n == statement);
                            let (sql, types) = self.sql_of(&local, &statement)?;
                            push_bytes(&mut material, sql.as_bytes());
                            for t in types {
                                material.extend_from_slice(&t.to_be_bytes());
                            }
                            for f in &param_formats {
                                material.extend_from_slice(&f.to_be_bytes());
                            }
                            for (i, p) in ps.iter().enumerate() {
                                match p {
                                    None => material.push(0),
                                    Some(v) => {
                                        material.push(1);
                                        push_bytes(&mut material, v);
                                    }
                                }
                                let binary = match param_formats.as_slice() {
                                    [] => false,
                                    [f] => *f == 1,
                                    fs => fs.get(i).copied().unwrap_or(0) == 1,
                                };
                                params.push((
                                    p.clone(),
                                    binary,
                                    types.get(i).copied().unwrap_or(0),
                                ));
                            }
                            for f in &rf {
                                material.extend_from_slice(&f.to_be_bytes());
                            }
                            result_formats = rf;
                            bound = Some((portal, statement));
                        }
                        Frontend::Describe { kind, name } => {
                            material.push(kind);
                            has_describe = true;
                            match (kind, &bound) {
                                (b'P', Some((p, _))) if *p == name => {}
                                (b'S', _) if self.sql_of(&local, &name).is_some() => {
                                    if bound.as_ref().is_some_and(|(_, s)| *s != name) {
                                        return None;
                                    }
                                    described.push(name);
                                }
                                _ => return None,
                            }
                        }
                        Frontend::Execute { portal, max_rows } => {
                            executes += 1;
                            if max_rows != 0 || bound.as_ref().is_none_or(|(p, _)| *p != portal) {
                                return None;
                            }
                        }
                        Frontend::Sync => {}
                        _ => return None,
                    }
                }
                let (_, stmt) = bound?;
                if executes != 1 || described.iter().any(|d| *d != stmt) {
                    return None;
                }
                let (sql, _) = self.sql_of(&local, &stmt)?;
                let query = self.st.cacheable(sql)?;
                Some(Candidate {
                    query,
                    sql: sql.to_string(),
                    params,
                    material,
                    result_formats,
                    stmt_name: Some(stmt),
                    parses_bound,
                    has_describe,
                })
            }
            _ => None,
        }
    }

    fn key(material: &[u8], epoch: u64, catalog: u64) -> [u8; 32] {
        cache_key(material, epoch, catalog)
    }

    /// Local effects of a group that was answered without the server.
    fn apply_local(&mut self, g: &Group) {
        match g {
            Group::Simple(_) => {
                if self.stmts.remove("").is_some() || !self.unnamed_stale {
                    self.unnamed_stale = true;
                }
            }
            Group::Extended { msgs, .. } => {
                for m in msgs.iter().filter(|m| m.tag == b'P') {
                    if let Ok(Frontend::Parse {
                        statement,
                        sql,
                        param_types,
                    }) = Frontend::decode(m)
                    {
                        self.stmts.insert(
                            statement,
                            Stmt {
                                sql: crate::intercept::strip_sid(&sql).0.to_string(),
                                types: param_types,
                                on_server: false,
                                row_desc: None,
                            },
                        );
                    }
                }
            }
            _ => {}
        }
    }

    /// Hidden prefix so that the server knows every statement the group refers to
    /// (statements are created on the server only when a miss needs them). Sent in the same
    /// flight as the group, without `Sync` (the group may be a pipeline segment).
    fn prefix(&self, g: &Group) -> Vec<Message> {
        let Group::Extended { msgs, .. } = g else {
            return vec![];
        };
        let mut out = Vec::new();
        let mut parsed_here: Vec<String> = Vec::new();
        let mut done: Vec<String> = Vec::new();
        for m in msgs {
            let referenced = match Frontend::decode(m) {
                Ok(Frontend::Parse { statement, .. }) => {
                    parsed_here.push(statement.clone());
                    // Re-create a locally-served named statement so the server rejects the
                    // duplicate exactly as it would have.
                    if statement.is_empty() {
                        None
                    } else {
                        Some(statement)
                    }
                }
                Ok(Frontend::Bind { statement, .. }) => Some(statement),
                Ok(Frontend::Describe { kind: b'S', name }) => Some(name),
                Ok(Frontend::Close { kind: b'S', name }) => Some(name),
                _ => None,
            };
            let Some(name) = referenced else { continue };
            if done.contains(&name) {
                continue;
            }
            let earlier_parse = parsed_here.iter().filter(|n| **n == name).count()
                > usize::from(matches!(Frontend::decode(m), Ok(Frontend::Parse { .. })));
            if earlier_parse {
                continue;
            }
            match self.stmts.get(&name) {
                Some(s) if !s.on_server => {
                    out.push(frontend(Frontend::Parse {
                        statement: name.clone(),
                        sql: s.sql.clone(),
                        param_types: s.types.clone(),
                    }));
                    done.push(name);
                }
                None if name.is_empty() && self.unnamed_stale => {
                    out.push(frontend(Frontend::Close {
                        kind: b'S',
                        name: String::new(),
                    }));
                    done.push(name);
                }
                _ => {}
            }
        }
        out
    }

    /// Statement-table effects of a group sent to the server.
    fn apply_forwarded(&mut self, g: &Group, row_descs: &[Bytes]) {
        match g {
            Group::Simple(_) => {
                self.stmts.remove("");
                self.unnamed_stale = false;
                self.portals.remove("");
            }
            Group::Extended { msgs, .. } => {
                // The statement the reply's row descriptions describe (`Describe` of it or of
                // a portal bound to it); kept only when every `Describe` names that one
                // statement, unchanged since.
                let mut described: Option<String> = None;
                let mut ambiguous = false;
                let mut note = |name: Option<String>, described: &mut Option<String>| match name {
                    Some(n) if described.as_ref().is_none_or(|d| *d == n) => *described = Some(n),
                    _ => ambiguous = true,
                };
                for m in msgs {
                    match Frontend::decode(m) {
                        Ok(Frontend::Parse {
                            statement,
                            sql,
                            param_types,
                        }) => {
                            if statement.is_empty() {
                                self.unnamed_stale = false;
                            }
                            if described.as_ref() == Some(&statement) {
                                note(None, &mut described);
                            }
                            self.stmts.insert(
                                statement,
                                Stmt {
                                    sql: crate::intercept::strip_sid(&sql).0.to_string(),
                                    types: param_types,
                                    on_server: true,
                                    row_desc: None,
                                },
                            );
                        }
                        Ok(Frontend::Bind {
                            portal, statement, ..
                        }) => {
                            if let Some(s) = self.stmts.get_mut(&statement) {
                                s.on_server = true;
                            }
                            self.portals.insert(portal, statement);
                        }
                        Ok(Frontend::Describe { kind: b'S', name }) => {
                            note(Some(name), &mut described);
                        }
                        Ok(Frontend::Describe { kind: b'P', name }) => {
                            note(self.portals.get(&name).cloned(), &mut described);
                        }
                        Ok(Frontend::Close { kind: b'S', name }) => {
                            if described.as_ref() == Some(&name) {
                                note(None, &mut described);
                            }
                            self.stmts.remove(&name);
                        }
                        Ok(Frontend::Close { kind: b'P', name }) => {
                            self.portals.remove(&name);
                        }
                        _ => {}
                    }
                }
                if let (false, Some(name), Some(rd)) = (ambiguous, described, row_descs.last())
                    && let Some(s) = self.stmts.get_mut(&name)
                {
                    s.row_desc = Some(RowDesc {
                        body: rd.clone(),
                        catalog: None,
                    });
                }
            }
            _ => {}
        }
    }

    /// Classes of what a group executes (to track session changes).
    fn executed(&self, g: &Group) -> Vec<Class> {
        let mut out = Vec::new();
        match g {
            Group::Simple(m) => match Frontend::decode(m) {
                Ok(Frontend::Query { sql }) => out.extend(self.st.classify(&sql).iter().cloned()),
                _ => out.push(Class::Coarse),
            },
            Group::Extended { msgs, .. } => {
                // Statements parsed and portals bound in this group, latest last (a group
                // rarely has more than one of each).
                let mut local: Vec<(String, String)> = Vec::new();
                let mut portals: Vec<(String, String)> = Vec::new();
                let find = |v: &[(String, String)], name: &str| -> Option<String> {
                    v.iter()
                        .rev()
                        .find(|(n, _)| n == name)
                        .map(|(_, s)| s.clone())
                };
                for m in msgs {
                    match Frontend::decode(m) {
                        Ok(Frontend::Parse { statement, sql, .. }) => {
                            local.push((statement, sql));
                        }
                        Ok(Frontend::Bind {
                            portal, statement, ..
                        }) => {
                            let sql = find(&local, &statement)
                                .or_else(|| self.stmts.get(&statement).map(|s| s.sql.clone()));
                            if let Some(sql) = sql {
                                portals.push((portal, sql));
                            }
                        }
                        Ok(Frontend::Execute { portal, .. }) => {
                            let sql = find(&portals, &portal).or_else(|| {
                                self.portals
                                    .get(&portal)
                                    .and_then(|s| self.stmts.get(s))
                                    .map(|s| s.sql.clone())
                            });
                            match sql {
                                Some(sql) => out.extend(self.st.classify(&sql).iter().cloned()),
                                None => out.push(Class::Coarse),
                            }
                        }
                        _ => {}
                    }
                }
            }
            Group::Single(_) => out.push(Class::Coarse),
            Group::Terminate => {}
        }
        out
    }

    /// Statement and portal names starting with `__prs_` belong to the proxies.
    fn uses_reserved_name(g: &Group) -> bool {
        let Group::Extended { msgs, .. } = g else {
            return false;
        };
        // Every name the decoder reads is a substring of the body: without the prefix in any
        // body, no name can start with it (the common case, without decoding anything).
        let prefix = RESERVED_PREFIX.as_bytes();
        if !msgs
            .iter()
            .any(|m| m.body.windows(prefix.len()).any(|w| w == prefix))
        {
            return false;
        }
        msgs.iter().any(|m| match Frontend::decode(m) {
            Ok(Frontend::Parse { statement, .. }) => statement.starts_with(RESERVED_PREFIX),
            Ok(Frontend::Bind {
                portal, statement, ..
            }) => portal.starts_with(RESERVED_PREFIX) || statement.starts_with(RESERVED_PREFIX),
            Ok(Frontend::Execute { portal, .. }) => portal.starts_with(RESERVED_PREFIX),
            Ok(Frontend::Describe { name, .. } | Frontend::Close { name, .. }) => {
                name.starts_with(RESERVED_PREFIX)
            }
            _ => false,
        })
    }

    async fn process(&mut self, g: Group) -> std::io::Result<()> {
        self.st.counters.inc("groups");
        self.extended = matches!(g, Group::Extended { sync: true, .. });
        if self.discard_until_sync {
            if g.ends_with_ready() {
                self.discard_until_sync = false;
                self.drain().await?;
                if self.seg_open {
                    let o = self.hidden(&[frontend(Frontend::Sync)], Mode::Hide).await?;
                    self.status = o.status;
                    self.seg_open = false;
                }
                self.client.push(&ready(self.virt_status()));
                self.client.flush().await?;
            }
            return Ok(());
        }
        if Self::uses_reserved_name(&g) {
            self.st.counters.inc("forbidden");
            self.drain().await?;
            self.client.push(&error_message(
                "ERROR",
                "42501",
                "pressagio: statement and portal names starting with __prs_ are reserved",
            ));
            self.discard_until_sync = true;
            return Box::pin(self.process(g)).await;
        }
        // A lone `Sync` with nothing of the session's on the server (no open segment, nothing
        // owed, no error to clear, no real transaction): PostgreSQL only answers
        // `ReadyForQuery` with the transaction status, which the Edge knows (also inside a lazy
        // `BEGIN`, where it is `T`, as it would be on PostgreSQL).
        if let Group::Extended { msgs, sync: true } = &g
            && msgs.len() == 1
            && self.status == b'I'
            && !self.seg_open
            && !self.skipping
            && self.owed.is_empty()
        {
            self.st.counters.inc("lone_sync_local");
            self.client.push(&ready(self.virt_status()));
            return self.client.flush().await;
        }
        self.note_sid(&g);
        if g.ends_with_ready()
            && !self.seg_open
            && let Some(ic) = crate::intercept::intercepted(&g)
        {
            return self.intercept(ic).await;
        }
        // While part of a pipeline is on the server, everything goes there too.
        if g.ends_with_ready()
            && !self.seg_open
            && let Some(c) = self.candidate(&g)
        {
            return self.read(g, c).await;
        }
        if g.ends_with_ready() && !self.seg_open && self.try_lazy(&g).await? {
            return Ok(());
        }
        // Lazy `BEGIN` when the client sends `BEGIN` in the same flight as its first query (pgjdbc with
        // autocommit off): answer the `BEGIN` locally, then treat the rest as its own group.
        if g.ends_with_ready()
            && !self.seg_open
            && let Some((begin, rest)) = self.lazy_begin_split(&g)
            && let Some(c) = self.candidate(&rest)
        {
            self.st.counters.inc("lazy_begin");
            if let Group::Extended { msgs, .. } = &begin {
                self.push_local_txn_responses(msgs, "BEGIN");
            }
            self.apply_local(&begin);
            self.lazy = true;
            return self.read(rest, c).await;
        }
        self.forward(g).await
    }

    /// `(BEGIN, rest)` when an extended group starts with a plain `BEGIN` that may be answered
    /// locally and goes on with more statements.
    fn lazy_begin_split(&self, g: &Group) -> Option<(Group, Group)> {
        let Group::Extended { msgs, sync: true } = g else {
            return None;
        };
        let read_committed = self
            .baseline
            .as_ref()
            .is_some_and(|b| b.isolation == "read committed");
        if self.status != b'I' || self.lazy || self.opaque || !read_committed {
            return None;
        }
        let i = msgs.iter().position(|m| m.tag == b'E')?;
        let rest = &msgs[i + 1..];
        if !rest.iter().any(|m| m.tag == b'E') {
            return None;
        }
        let begin = Group::Extended {
            msgs: msgs[..=i].to_vec(),
            sync: false,
        };
        let [
            Class::Txn {
                kind: TxnKind::Begin,
                has_options: false,
            },
        ] = self.executed(&begin).as_slice()
        else {
            return None;
        };
        Some((
            begin,
            Group::Extended {
                msgs: rest.to_vec(),
                sync: true,
            },
        ))
    }

    /// The responses PostgreSQL gives to the extended messages of a transaction statement.
    fn push_local_txn_responses(&mut self, msgs: &[Message], tag: &str) {
        for m in msgs {
            match m.tag {
                b'P' => self.client.push(&Message::new(b'1', Bytes::new())),
                b'B' => self.client.push(&Message::new(b'2', Bytes::new())),
                b'D' => {
                    if m.body.first() == Some(&b'S') {
                        self.client
                            .push(&Message::new(b't', Bytes::from_static(&[0, 0])));
                    }
                    self.client.push(&Message::new(b'n', Bytes::new()));
                }
                b'E' => self.client.push(&command_complete(tag)),
                _ => {}
            }
        }
    }

    /// `BEGIN` in READ COMMITTED answered locally; its `COMMIT`/`ROLLBACK` too if no
    /// real transaction was opened.
    async fn try_lazy(&mut self, g: &Group) -> std::io::Result<bool> {
        let execs = self.executed(g);
        let [
            Class::Txn {
                kind,
                has_options: false,
            },
        ] = execs.as_slice()
        else {
            return Ok(false);
        };
        let (tag, next_lazy) = match (kind, self.lazy) {
            (TxnKind::Begin, false)
                if self.status == b'I'
                    && !self.opaque
                    && self
                        .baseline
                        .as_ref()
                        .is_some_and(|b| b.isolation == "read committed") =>
            {
                self.st.counters.inc("lazy_begin");
                ("BEGIN", true)
            }
            (TxnKind::Commit, true) => {
                self.st.counters.inc("lazy_end_local");
                ("COMMIT", false)
            }
            (TxnKind::Rollback, true) => {
                self.st.counters.inc("lazy_end_local");
                ("ROLLBACK", false)
            }
            _ => return Ok(false),
        };
        match g {
            Group::Simple(_) => self.client.push(&command_complete(tag)),
            Group::Extended { msgs, .. } => self.push_local_txn_responses(msgs, tag),
            _ => return Ok(false),
        }
        self.apply_local(g);
        self.lazy = next_lazy;
        self.client.push(&ready(self.virt_status()));
        self.client.flush().await?;
        Ok(true)
    }

    /// The first statement that cannot be served opens the real transaction, with a
    /// hidden `BEGIN` in front of it (same flight).
    fn open_real(&mut self, simple: bool) {
        self.push_hidden(&own("BEGIN"), simple);
        self.status = b'T';
        self.lazy = false;
        self.st.counters.inc("lazy_opened");
    }

    /// Automatic barrier: nothing leaves for the database (a write, or a read whose value
    /// could not be verified later) while drafts are unverified. `true`: verification failed,
    /// `g` was refused.
    async fn draft_barrier(&mut self, g: &Group) -> std::io::Result<bool> {
        if self.draft.is_none() || self.verify_drafts().await {
            return Ok(false);
        }
        self.draft = None;
        self.drain().await?;
        self.client.push(&error_message(
            "ERROR",
            "40001",
            "pressagio: draft verification failed; statement not executed",
        ));
        if g.ends_with_ready() {
            self.client.push(&ready(self.virt_status()));
        } else {
            self.discard_until_sync = true;
        }
        self.client.flush().await?;
        Ok(true)
    }

    /// The first message of `g` that binds or describes a statement the hidden prefix would
    /// re-create while its result type is known (the client was answered from the cache when
    /// it prepared it, or the refresh-ahead replaced it), with the statement's name. A
    /// statement parsed or closed earlier in the group is the server's business.
    fn needs_recheck(&self, g: &Group) -> Option<(usize, String)> {
        let Group::Extended { msgs, .. } = g else {
            return None;
        };
        if self
            .stmts
            .values()
            .all(|s| s.on_server || s.row_desc.is_none())
        {
            return None;
        }
        let mut seen: Vec<String> = Vec::new();
        for (i, m) in msgs.iter().enumerate() {
            let name = match Frontend::decode(m) {
                Ok(Frontend::Parse { statement, .. })
                | Ok(Frontend::Close {
                    kind: b'S',
                    name: statement,
                }) => {
                    seen.push(statement);
                    continue;
                }
                Ok(Frontend::Bind { statement, .. }) => statement,
                Ok(Frontend::Describe { kind: b'S', name }) => name,
                _ => continue,
            };
            if seen.contains(&name) {
                continue;
            }
            if self
                .stmts
                .get(&name)
                .is_some_and(|s| !s.on_server && s.row_desc.is_some())
            {
                return Some((i, name));
            }
            seen.push(name);
        }
        None
    }

    /// Re-create `name` on the server, ahead of the group that uses it, and describe it:
    /// PostgreSQL fails the execution of a prepared statement whose result type changed since
    /// it was prepared ("cached plan must not change result type"), and the copy the Edge
    /// creates now has the result type of the current catalog. Without `Sync`, so that an
    /// open pipeline segment stays open (the `Parse` opens an implicit transaction that the
    /// group's own `Sync` ends).
    async fn recheck(&mut self, name: &str) -> std::io::Result<Recheck> {
        self.drain().await?;
        let Some(s) = self.stmts.get(name) else {
            return Ok(Recheck::Skipped);
        };
        if self.skipping || self.status == b'E' {
            return Ok(Recheck::Skipped);
        }
        self.st.counters.inc("result_type_checks");
        self.up_w.push(&frontend(Frontend::Parse {
            statement: name.to_string(),
            sql: s.sql.clone(),
            param_types: s.types.clone(),
        }));
        self.up_w.push(&frontend(Frontend::Describe {
            kind: b'S',
            name: name.to_string(),
        }));
        self.up_w.push(&frontend(Frontend::Flush));
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        let o = relay_until(
            &mut self.up_r,
            &mut self.up_w,
            &mut self.client,
            &mut self.rx,
            Mode::Record,
            Stop::Terminals(2),
            false,
        )
        .await?;
        for (k, v) in &o.parameter_status {
            self.params.insert(k.clone(), v.clone());
            self.ctx = None;
        }
        if let Some(e) = o.error {
            self.saw_error = true;
            self.skipping = true;
            return Ok(Recheck::Failed(e));
        }
        let recorded = o.recorded.freeze();
        let now = reply_row_desc(&recorded);
        let Some(s) = self.stmts.get_mut(name) else {
            return Ok(Recheck::Skipped);
        };
        s.on_server = true;
        let same = match (s.row_desc.as_ref(), &now) {
            (Some(held), Some(now)) => same_row_type(&held.body, now),
            (None, None) => true,
            _ => false,
        };
        if same {
            s.row_desc = now.map(|body| RowDesc {
                body,
                catalog: None,
            });
            return Ok(Recheck::Same);
        }
        self.st.counters.inc("result_type_changed");
        Ok(Recheck::Changed(reply_message(&recorded, b't')))
    }

    /// PostgreSQL fails the first message of `rest` (a `Bind` or a statement `Describe`):
    /// `error` reaches the client in place of its response (after `param_desc`, which a
    /// statement `Describe` sends first), the server is brought to the state PostgreSQL is in
    /// after that error (the implicit transaction rolled back, an explicit one failed, also
    /// the one a lazy `BEGIN` stands for), and the client's messages up to its `Sync` are
    /// skipped. `close`: the statement the check created on the server with the new result
    /// type, closed again (the client's statement keeps its own result type and fails at
    /// every use, as on PostgreSQL, until it is closed or the type changes back).
    async fn fail_first(
        &mut self,
        rest: Group,
        error: Message,
        param_desc: Option<Message>,
        close: Option<String>,
    ) -> std::io::Result<()> {
        let describes = rest
            .messages()
            .first()
            .is_some_and(|m| matches!(Frontend::decode(m), Ok(Frontend::Describe { .. })));
        if describes && let Some(t) = &param_desc {
            self.client.push(t);
        }
        self.client.push(&error);
        let failed_already = self.skipping;
        let mut msgs = Vec::new();
        if let Some(name) = &close {
            msgs.push(frontend(Frontend::Close {
                kind: b'S',
                name: name.clone(),
            }));
        }
        if !failed_already {
            msgs.push(Self::failing_message());
        }
        msgs.push(frontend(Frontend::Sync));
        let o = self.hidden(&msgs, Mode::Hide).await?;
        self.status = o.status;
        self.seg_open = false;
        if let Some(name) = &close
            && let Some(s) = self.stmts.get_mut(name)
        {
            s.on_server = false;
        }
        self.fail_lazy_transaction().await?;
        self.client.flush().await?;
        self.discard_until_sync = true;
        Box::pin(self.process(rest)).await
    }

    /// An error inside a lazy `BEGIN` (raised by the server outside any transaction, or by the
    /// Edge): on PostgreSQL it failed the transaction, so the real one is opened and failed
    /// (hidden), and the session's status is `E` until the client ends it.
    async fn fail_lazy_transaction(&mut self) -> std::io::Result<()> {
        if !self.lazy {
            return Ok(());
        }
        let mut msgs = own("BEGIN");
        msgs.push(Self::failing_message());
        msgs.push(frontend(Frontend::Sync));
        let o = self.hidden(&msgs, Mode::Hide).await?;
        self.status = o.status;
        self.lazy = false;
        self.st.counters.inc("lazy_opened");
        Ok(())
    }

    /// A message the server always refuses (a `Bind` of a statement of the Edge's that does
    /// not exist), and nothing else: an error at that point of the pipeline.
    fn failing_message() -> Message {
        frontend(Frontend::Bind {
            portal: OWN.to_string(),
            statement: format!("{OWN}_absent"),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        })
    }

    /// Re-check the statement `g` binds or describes at `at` before it reaches the server
    /// (see [`Self::needs_recheck`]); what precedes it in the group goes first, as a pipeline
    /// segment.
    async fn forward_rechecked(
        &mut self,
        g: Group,
        at: usize,
        name: String,
    ) -> std::io::Result<()> {
        let sync = g.ends_with_ready();
        let msgs = g.messages();
        if at > 0 {
            let before = Group::Extended {
                msgs: msgs[..at].to_vec(),
                sync: false,
            };
            self.forward_unchecked(before).await?;
        }
        let rest = Group::Extended {
            msgs: msgs[at..].to_vec(),
            sync,
        };
        match self.recheck(&name).await? {
            Recheck::Same | Recheck::Skipped => Box::pin(self.forward(rest)).await,
            Recheck::Changed(t) => {
                self.fail_first(rest, result_type_changed(), t, Some(name))
                    .await
            }
            Recheck::Failed(e) => self.fail_first(rest, e, None, None).await,
        }
    }

    async fn forward(&mut self, g: Group) -> std::io::Result<()> {
        if self.draft_barrier(&g).await? {
            return Ok(());
        }
        if let Some((at, name)) = self.needs_recheck(&g) {
            return self.forward_rechecked(g, at, name).await;
        }
        self.forward_unchecked(g).await
    }

    /// Forward `g` (no statement it uses needs a check) and track its effects.
    async fn forward_unchecked(&mut self, g: Group) -> std::io::Result<()> {
        self.st.counters.inc("forwarded");
        let simple = matches!(g, Group::Simple(_));
        if self.lazy {
            self.open_real(simple);
        }
        let execs = self.executed(&g);
        let prefix = self.prefix(&g);
        if !prefix.is_empty() {
            self.push_hidden(&prefix, false);
        }
        g.push_segment_to(&mut self.up_w);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        if !g.ends_with_ready() {
            let n = expected_terminals(g.messages());
            if n > 0 && !self.skipping {
                self.owed.push(Owed::Terminals { hide: false, n });
            }
            self.seg_open = true;
        }
        let row_descs = if g.ends_with_ready() {
            self.drain().await?;
            let o = self
                .relay(Mode::Forward {
                    hold_z: false,
                    record: false,
                })
                .await?;
            self.status = o.status;
            o.row_descriptions
        } else {
            vec![]
        };
        self.apply_forwarded(&g, &row_descs);
        if execs.iter().any(|c| c.may_change_session()) {
            self.verified = false;
        }
        if execs
            .iter()
            .any(|c| matches!(c, Class::Harmless { redo_setup: true }))
        {
            // DISCARD / DEALLOCATE ALL: the client's statements are gone; DISCARD ALL also
            // restores a clean session (re-checked by the next probe).
            self.opaque = false;
            for s in self.stmts.values_mut() {
                s.on_server = false;
            }
            self.stmts.retain(|_, s| s.on_server);
        }
        Ok(())
    }

    /// A cacheable read: serve locally or fill.
    async fn read(&mut self, g: Group, c: Candidate) -> std::io::Result<()> {
        if !self.verified {
            self.probe().await?;
            if !self.verified {
                return self.forward(g).await;
            }
        }
        let Some((epoch, catalog)) = self.st.epoch_catalog() else {
            self.st.counters.inc("miss_context");
            let _permit = self.st.miss_permit().await;
            return self.fill(g, c).await;
        };
        let key = Self::key(&c.material, epoch.0, catalog);
        // The request arrived: one clock reading for every serve check of this read, so a
        // read that waits keeps its target (SPEC.md, serve rule) and the wait is bounded from here.
        let t0 = self.st.now();
        let arrived = tokio::time::Instant::now();
        // The result type of the statement the group binds, when the group does not parse it:
        // an entry answers it only with that result type (PostgreSQL fails the execution
        // otherwise).
        let held = c
            .stmt_name
            .as_ref()
            .filter(|_| !c.parses_bound)
            .and_then(|n| self.stmts.get(n))
            .and_then(|s| s.row_desc.as_ref())
            .map(|r| r.body.clone());
        if self
            .serve_cached(&g, &key, catalog, held.as_ref(), t0, Some(arrived), true)
            .await?
        {
            return Ok(());
        }
        // Miss: one fill per key at a time (followers wait for it and look again), and at
        // most `max_misses` fills at once.
        match self.st.flight(key) {
            Flight::Follower(mut done) => {
                self.st.counters.inc("miss_coalesced");
                // Waiting for the leader is worth it only while it costs less than a miss of
                // our own; after it, the entry is served at once or not at all (a miss pays
                // one round trip, never a wait plus a round trip).
                let _ = tokio::time::timeout(self.st.wait_budget(0), done.changed()).await;
                if self
                    .serve_cached(&g, &key, catalog, held.as_ref(), t0, None, false)
                    .await?
                {
                    return Ok(());
                }
                let _permit = self.st.miss_permit().await;
                self.fill(g, c).await
            }
            Flight::Leader(guard) => {
                let _permit = self.st.miss_permit().await;
                let r = self.fill(g, c).await;
                drop(guard);
                r
            }
        }
    }

    /// Serve `key` if it is cached and provably current at reading `t0` (taken when the
    /// request arrived). Wait-or-go (docs/DESIGN-DECISIONS.md, "Wait-or-go"): with `arrived` set, the read may wait
    /// for `closed` to reach the target, but only while the expected wait (the ticks `closed`
    /// is short, one per heartbeat) fits before `arrived` + the estimated cost of a miss
    /// (never more than `w_max`); otherwise, or once that deadline passes, it goes to the
    /// database. `count_misses`: record why it was not served. In draft mode an entry whose
    /// only failure is that `closed` is short is answered at once as a draft, and every entry
    /// answered is kept for the verification. `held`: the result type of the prepared
    /// statement the group binds; an entry with another one (or an unknown one) is not served.
    #[allow(clippy::too_many_arguments)]
    async fn serve_cached(
        &mut self,
        g: &Group,
        key: &[u8; 32],
        catalog: u64,
        held: Option<&Bytes>,
        t0: pressagio_core::clock::ClockReading,
        arrived: Option<tokio::time::Instant>,
        count_misses: bool,
    ) -> std::io::Result<bool> {
        let Some(hit) = self.st.lookup(key) else {
            if count_misses {
                self.st.counters.inc("miss_cold");
            }
            return Ok(false);
        };
        if let Some(held) = held
            && !hit
                .row_desc
                .as_ref()
                .is_some_and(|answer| same_row_type(held, answer))
        {
            if count_misses {
                self.st.counters.inc("miss_result_type");
            }
            return Ok(false);
        }
        // Set at the first wait (most reads never wait).
        let mut deadline: Option<tokio::time::Instant> = None;
        let st = self.st.clone();
        let mut first = true;
        loop {
            // Registered before the check so that a heartbeat in between is not lost.
            let notified = st.heartbeat.notified();
            let decision = if first {
                // The slack sample and the first check share the request's clock reading.
                first = false;
                self.st.check_sampled_at(&hit.entry, t0)
            } else {
                self.st.check_t0(&hit.entry, t0)
            };
            let why = match decision {
                ServeDecision::Hit { recertify_to } => {
                    self.st.counters.inc("hits");
                    if deadline.is_some() {
                        self.st.counters.inc("waited_hits");
                    }
                    if hit.imported {
                        self.st.counters.inc("backpack_hits");
                    }
                    if let Some(d) = &mut self.draft {
                        let mut e = hit.entry.clone();
                        e.c = recertify_to;
                        d.items.push(e);
                    }
                    self.st.note_hit(key, &hit);
                    self.answer_cached(g, key, catalog, &hit).await?;
                    return Ok(true);
                }
                ServeDecision::Wait { closed, target } => {
                    if self.draft.is_some()
                        && self.st.check_draft(&hit.entry) == DraftDecision::Draft
                    {
                        self.st.counters.inc("draft_reads");
                        if let Some(d) = &mut self.draft {
                            d.items.push(hit.entry.clone());
                        }
                        self.answer_cached(g, key, catalog, &hit).await?;
                        return Ok(true);
                    }
                    let Some(arrived) = arrived else {
                        if count_misses {
                            self.st.counters.inc("miss_wait_skipped");
                        }
                        return Ok(false);
                    };
                    let deadline =
                        *deadline.get_or_insert_with(|| arrived + self.st.wait_budget(hit.fill_ns));
                    // `closed` rises by one tick per heartbeat: the expected wait.
                    let short = closed.map_or(u64::MAX, |c| target.0.saturating_sub(c.0));
                    let est =
                        std::time::Duration::from_nanos(short.saturating_mul(self.st.tau_ns()));
                    if tokio::time::Instant::now()
                        .checked_add(est)
                        .is_none_or(|t| t > deadline)
                    {
                        "miss_wait_skipped"
                    } else {
                        self.st.counters.inc("waits");
                        self.st
                            .waiting
                            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                        let woken = tokio::time::timeout_at(deadline, notified).await.is_ok();
                        self.st
                            .waiting
                            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                        if woken {
                            continue;
                        }
                        "miss_wait_timeout"
                    }
                }
                ServeDecision::Miss(MissReason::Fenced(_)) => "miss_fenced",
                ServeDecision::Miss(MissReason::Context) => "miss_context",
                ServeDecision::Miss(MissReason::Touched) => "miss_touched",
            };
            if count_misses {
                self.st.counters.inc(why);
            }
            return Ok(false);
        }
    }

    async fn answer_cached(
        &mut self,
        g: &Group,
        key: &[u8; 32],
        catalog: u64,
        hit: &Cached,
    ) -> std::io::Result<()> {
        note_used_key(&mut self.used_keys, self.st.keyring.is_some(), *key);
        self.client.push_raw(&hit.bytes);
        self.apply_local(g);
        self.note_cached_row_desc(g, hit, catalog);
        self.client.push(&ready(self.virt_status()));
        self.client.flush().await
    }

    /// A group answered from the cache describes its bound statement as the entry's reply does:
    /// the server's row description of the same text and parameter types under the entry's
    /// catalog (from the reply, else the one the entry's fill was checked against). Kept for
    /// later executions that do not describe (pgjdbc describes a named statement only at its
    /// first execution, which may be a hit), tagged with that catalog; it is also the result
    /// type the statement has for the client from then on.
    fn note_cached_row_desc(&mut self, g: &Group, hit: &Cached, catalog: u64) {
        let Group::Extended { msgs, .. } = g else {
            return;
        };
        let Some(name) = msgs.iter().find_map(|m| match Frontend::decode(m) {
            Ok(Frontend::Bind { statement, .. }) => Some(statement),
            _ => None,
        }) else {
            return;
        };
        let Some(body) = reply_row_desc(&hit.bytes).or_else(|| hit.row_desc.clone()) else {
            return;
        };
        if let Some(s) = self.stmts.get_mut(&name)
            && !(s.on_server && s.row_desc.as_ref().is_some_and(|r| r.catalog.is_none()))
        {
            s.row_desc = Some(RowDesc {
                body,
                catalog: Some(catalog),
            });
        }
    }

    /// Remember the session id of `g`; a new id starts a new request's statistics.
    fn note_sid(&mut self, g: &Group) {
        let first = g.messages().iter().find(|m| matches!(m.tag, b'Q' | b'P'));
        let Some(m) = first else { return };
        // The mark starts the SQL text, which is a substring of the body: without it in the
        // body there is nothing to note (the common case, without decoding).
        if !m
            .body
            .windows(crate::intercept::SID_START.len())
            .any(|w| w == crate::intercept::SID_START.as_bytes())
        {
            return;
        }
        let sql = match Frontend::decode(m) {
            Ok(Frontend::Query { sql }) | Ok(Frontend::Parse { sql, .. }) => sql,
            _ => return,
        };
        if let (_, Some(id)) = crate::intercept::strip_sid(&sql)
            && self.sid.as_deref() != Some(id)
        {
            self.sid = Some(id.to_string());
            self.used_keys.clear();
        }
    }

    /// Verify every entry answered in draft mode since the last verification: at the
    /// remote certifier, or here (waiting for this Edge's own `closed`). Fails closed.
    async fn verify_drafts(&mut self) -> bool {
        let Some(d) = &self.draft else {
            return true;
        };
        if d.broken {
            self.st.counters.inc("draft_broken");
            return false;
        }
        if d.items.is_empty() {
            return true;
        }
        let items = d.items.clone();
        let epoch = items[0].epoch;
        let ok = if items.iter().any(|e| e.epoch != epoch) {
            false
        } else {
            match &self.st.certifier {
                Some(c) => {
                    c.validate(
                        epoch,
                        &items,
                        self.st.cfg.certify_wait + std::time::Duration::from_secs(2),
                    )
                    .await
                }
                None => {
                    crate::certify::certify_now(&self.st, &items, self.st.cfg.certify_wait).await
                }
            }
        };
        self.st.counters.inc(if ok {
            "draft_verify_ok"
        } else {
            "draft_verify_fail"
        });
        if ok && let Some(d) = &mut self.draft {
            d.items.clear();
        }
        ok
    }

    /// An intercepted statement, answered here.
    async fn intercept(&mut self, ic: crate::intercept::Intercepted) -> std::io::Result<()> {
        use crate::intercept::Command;
        if let Some(id) = &ic.sid
            && self.sid.as_deref() != Some(id.as_str())
        {
            self.sid = Some(id.clone());
            self.used_keys.clear();
        }
        let value = match ic.command {
            Command::Draft => {
                self.st.counters.inc("drafts");
                self.draft = Some(Draft::default());
                "ok".to_string()
            }
            Command::Barrier => {
                if self.verify_drafts().await {
                    "ok".to_string()
                } else {
                    self.draft = None;
                    "retry".to_string()
                }
            }
            Command::Commit => {
                let ok = self.verify_drafts().await;
                self.draft = None;
                if ok { "ok" } else { "retry" }.to_string()
            }
            Command::Open => self.open_backpack(ic.param.as_ref()).to_string(),
            Command::Seal => self.seal_backpack(),
        };
        for m in ic.reply(&value, self.virt_status()) {
            self.client.push(&m);
        }
        self.client.flush().await
    }

    /// `pressagio_open($1)`: import the entries of a backpack. Returns how many were
    /// imported; a backpack that does not open (tampered, other epoch, unknown key) imports
    /// nothing and is not an error.
    fn open_backpack(&mut self, param: Option<&Bytes>) -> u64 {
        let (Some(kr), Some(p)) = (&self.st.keyring, param) else {
            return 0;
        };
        let Some(epoch) = self.st.epoch() else {
            return 0;
        };
        // With a quorum of announcers the backpack is sealed for epoch 0 and every item
        // carries the epoch of each lane certificate.
        let quorum = !self.st.lanes.is_empty();
        let Ok(text) = std::str::from_utf8(p) else {
            return 0;
        };
        self.st.counters.inc("backpack_opened");
        let items = match pressagio_backpack::open(kr, epoch.0, self.st.cfg.app.as_bytes(), text) {
            Ok(items) => items,
            Err(_) => {
                self.st.counters.inc("backpack_rejected");
                return 0;
            }
        };
        let mut n = 0;
        for it in items {
            let tokens = crate::certify::tokens_of(&it.tokens);
            // Each lane's certificate (checked per lane, combined by the quorum rule at serve).
            let lanes = pressagio_core::edge::lane_entries(
                &tokens,
                ClassSet(it.classes),
                it.lanes.iter().map(|l| {
                    (
                        u64::from(l.lane),
                        pressagio_core::types::Epoch(l.epoch),
                        pressagio_core::types::Tick(l.c),
                        l.catalog,
                    )
                }),
            );
            if quorum != lanes.is_some() {
                continue; // sealed by an Edge of the other kind
            }
            let entry = pressagio_core::edge::Entry {
                tokens,
                classes: ClassSet(it.classes),
                c: pressagio_core::types::Tick(it.c),
                epoch,
                catalog: it.catalog,
                generation: None,
                lanes,
            };
            let bytes = Bytes::from(it.value);
            if self.st.import(
                it.key,
                Cached {
                    entry,
                    row_desc: reply_row_desc(&bytes),
                    bytes,
                    fill_ns: 0,
                    imported: true,
                    hits: Default::default(),
                    replay: None,
                },
            ) {
                n += 1;
            }
        }
        self.st.counters.add("backpack_imported", n);
        n
    }

    /// `pressagio_seal()`: the new backpack of this session — the entries maximizing
    /// `sum p_i * s_i` under the size limit, each recertified now. `''` when there is
    /// nothing to carry or the backpack is off.
    fn seal_backpack(&mut self) -> String {
        let Some(kr) = &self.st.keyring else {
            return String::new();
        };
        let Some(epoch) = self.st.epoch() else {
            return String::new();
        };
        let mut used: Vec<_> = std::mem::take(&mut self.used_keys).into_iter().collect();
        used.sort_unstable();
        let keys: Vec<(f64, [u8; 32])> = match &self.sid {
            Some(sid) => {
                self.st.note_request(sid, &used);
                self.st.sid_keys(sid)
            }
            None => used.iter().map(|k| (1.0, *k)).collect(),
        };
        let mut items = Vec::new();
        let mut cands = Vec::new();
        for (p, key) in keys {
            let Some(c) = self.st.lookup(&key) else {
                continue;
            };
            if c.entry.epoch != epoch {
                continue;
            }
            let cert = match self.st.check(&c.entry) {
                ServeDecision::Hit { recertify_to } => recertify_to,
                ServeDecision::Wait { .. } => c.entry.c,
                ServeDecision::Miss(_) => continue,
            };
            // Each lane's own certificate (recertification per lane is not attempted:
            // the lane's `c` as filled or imported).
            let lanes = pressagio_core::edge::lane_certs(&c.entry)
                .into_iter()
                .map(|(lane, epoch, c, catalog)| pressagio_backpack::LaneCert {
                    lane: lane as u8,
                    epoch: epoch.0,
                    c: c.0,
                    catalog,
                })
                .collect();
            let item = pressagio_backpack::Item {
                key,
                c: cert.0,
                catalog: c.entry.catalog,
                classes: c.entry.classes.0,
                tokens: crate::certify::token_words(&c.entry.tokens),
                lanes,
                value: c.bytes.to_vec(),
            };
            // Without a measured fill (imported entries), assume one millisecond.
            let s = if c.fill_ns > 0 { c.fill_ns } else { 1_000_000 };
            cands.push(pressagio_backpack::knapsack::Cand {
                weight: item.encoded_len(),
                value: p * s as f64,
            });
            items.push(item);
        }
        if items.is_empty() {
            return String::new();
        }
        let limit = self.st.cfg.backpack_limit;
        let chosen: Vec<_> = pressagio_backpack::knapsack::select(
            &cands,
            pressagio_backpack::payload_capacity(limit),
        )
        .into_iter()
        .map(|i| items[i].clone())
        .collect();
        if chosen.is_empty() {
            return String::new();
        }
        match pressagio_backpack::seal(kr, epoch.0, self.st.cfg.app.as_bytes(), &chosen, limit) {
            Ok(cookie) => {
                self.st.counters.inc("backpack_sealed");
                self.st.counters.add("backpack_items", chosen.len() as u64);
                cookie
            }
            Err(_) => String::new(),
        }
    }

    /// In draft mode, a read answered from the database without an entry cannot be verified
    /// at the verification instant: the request must be retried (an error reply is not a
    /// value, so it does not count).
    fn draft_unverifiable(&mut self, errored: bool) {
        if !errored && let Some(d) = &mut self.draft {
            d.broken = true;
        }
    }

    async fn fill(&mut self, g: Group, c: Candidate) -> std::io::Result<()> {
        let search_path = self
            .baseline
            .as_ref()
            .map(|b| b.search_path.clone())
            .unwrap_or_default();
        let rels = match self.st.analyze(&c.sql, &search_path).await {
            Ok(r) => r,
            Err(why) => {
                self.st.counters.inc("not_cacheable");
                if self.st.debug {
                    eprintln!("pressagio-edge: not cacheable ({why}): {}", c.sql);
                }
                return self.forward(g).await;
            }
        };
        let info = relation_infos(&rels);
        let params: Vec<Param> = c
            .params
            .iter()
            .map(|(v, binary, oid)| Param {
                value: v.as_deref(),
                binary: *binary,
                declared_oid: *oid,
            })
            .collect();
        let tokens = match c.query.tokens(&info, &params) {
            Ok(t) => t,
            Err(why) => {
                self.st.counters.inc("not_cacheable");
                if self.st.debug {
                    eprintln!("pressagio-edge: not cacheable ({why:?}): {}", c.sql);
                }
                return self.forward(g).await;
            }
        };
        // A statement the client prepared while it was answered from the cache is created on
        // the server now, and must still have the result type the client holds (see
        // `recheck`). In a group that binds it first thing (what drivers send); otherwise the
        // group goes to the server uncached, split at that statement.
        if let Some((at, name)) = self.needs_recheck(&g) {
            if at > 0 {
                return self.forward(g).await;
            }
            match self.recheck(&name).await? {
                Recheck::Same => {}
                Recheck::Skipped => return self.forward(g).await,
                Recheck::Changed(t) => {
                    return self
                        .fail_first(g, result_type_changed(), t, Some(name))
                        .await;
                }
                Recheck::Failed(e) => return self.fail_first(g, e, None, None).await,
            }
        }
        let fill_start = self.st.clock.read().raw;
        // A statement the hidden prefix re-creates is a new statement on the server: a row
        // description the server sent for an earlier one does not describe it.
        let recreated = c
            .stmt_name
            .as_ref()
            .and_then(|n| self.stmts.get(n))
            .is_some_and(|s| !s.on_server);
        // The ticket (applied_through) must be read before the query is sent.
        let Some(ticket) = self.st.begin_fill() else {
            self.reject_fill("fill_rejected_no_ticket");
            return self.forward(g).await;
        };
        if rels.iter().any(|r| r.catalog != ticket.catalog) {
            self.reject_fill("fill_rejected_catalog");
            return self.forward(g).await;
        }
        let replay = self.replay_of(&g);
        if replay.is_none() && self.st.cfg.refresh_max > 0 {
            self.st.counters.inc("fill_not_replayable");
        }
        let prefix = self.prefix(&g);
        if !prefix.is_empty() {
            self.push_hidden(&prefix, false);
        }
        g.push_to(&mut self.up_w);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        self.saw_error = false;
        self.drain().await?;
        // An error of the hidden prefix: the server skipped the query (nothing to cache).
        let prefix_failed = self.saw_error;
        let o = self
            .relay(Mode::Forward {
                hold_z: true,
                record: true,
            })
            .await?;
        self.st
            .note_miss_cost(self.st.clock.read().raw.saturating_sub(fill_start));
        self.status = o.status;
        if prefix_failed || o.error.is_some() {
            self.fail_lazy_transaction().await?;
        }
        self.client.push(&ready(self.virt_status()));
        self.client.flush().await?;
        self.apply_forwarded(&g, &o.row_descriptions);
        // The reply's own row description, else the statement's last one if it describes
        // this execution: sent by the server for the statement it still holds, or taken from
        // an entry of the ticket's catalog.
        let row_desc = o.row_descriptions.last().cloned().or_else(|| {
            c.stmt_name
                .as_ref()
                .and_then(|n| self.stmts.get(n))
                .and_then(|s| s.row_desc.as_ref())
                .filter(|r| match r.catalog {
                    None => !recreated,
                    Some(k) => k == ticket.catalog,
                })
                .map(|r| r.body.clone())
        });
        let types_ok = row_desc
            .as_ref()
            .and_then(row_desc_types)
            .is_some_and(|t| output_types_ok(&t, &c.result_formats));
        let _ = c.has_describe;
        let reply_rejected = if prefix_failed || o.error.is_some() {
            Some("fill_rejected_error")
        } else if o.uncacheable || o.status != b'I' {
            Some("fill_rejected_reply")
        } else if row_desc.is_none() {
            Some("fill_rejected_types_unknown")
        } else if !types_ok {
            Some("fill_rejected_types")
        } else if o.recorded.len() > self.st.cfg.max_entry {
            Some("fill_rejected_too_large")
        } else {
            None
        };
        if let Some(why) = reply_rejected {
            self.reject_fill(why);
            self.draft_unverifiable(o.error.is_some() || prefix_failed);
            return Ok(());
        }
        let key = Self::key(&c.material, ticket.epoch.0, ticket.catalog);
        // The entry depends on the class of every table it reads, from the
        // Gate's class map of the ticket's catalog (checked equal to the relations' above).
        let Some(classes) = relation_classes(&rels) else {
            self.reject_fill("fill_rejected_classes");
            self.draft_unverifiable(false);
            return Ok(());
        };
        match self.st.complete_fill(ticket, tokens, classes) {
            Some(entry) => {
                self.st.counters.inc("fills");
                if let Some(d) = &mut self.draft {
                    d.items.push(entry.clone());
                }
                note_used_key(&mut self.used_keys, self.st.keyring.is_some(), key);
                let bytes: BytesMut = o.recorded;
                let fill_ns = self.st.clock.read().raw.saturating_sub(fill_start);
                self.st.store(
                    key,
                    Cached {
                        entry,
                        bytes: bytes.freeze(),
                        fill_ns,
                        imported: false,
                        hits: Default::default(),
                        replay,
                        row_desc,
                    },
                );
            }
            None => {
                self.reject_fill("fill_rejected_ticket_stale");
                self.draft_unverifiable(false);
            }
        }
        Ok(())
    }

    /// A fill whose answer does not become an entry: the total and the reason.
    fn reject_fill(&self, why: &'static str) {
        self.st.counters.inc("fill_rejected");
        self.st.counters.inc(why);
        if self.st.debug {
            eprintln!("pressagio-edge: {why}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(i: u32) -> [u8; 32] {
        let mut k = [0u8; 32];
        k[..4].copy_from_slice(&i.to_be_bytes());
        k
    }

    /// With the backpack off nothing reads the keys, so none is kept.
    #[test]
    fn used_keys_not_kept_without_a_backpack() {
        let mut used = UsedKeys::default();
        for i in 0..10_000 {
            note_used_key(&mut used, false, key(i % 7));
        }
        assert!(used.is_empty());
        assert_eq!(used.capacity(), 0);
    }

    /// A session that never seals keeps at most `MAX_USED_KEYS` keys, and every distinct key
    /// below the bound, however many times each is hit.
    #[test]
    fn used_keys_bounded_without_a_seal() {
        let mut used = UsedKeys::default();
        for _ in 0..50 {
            for i in 0..1000 {
                note_used_key(&mut used, true, key(i));
            }
        }
        assert_eq!(used, (0..1000).map(key).collect());

        let mut used = UsedKeys::default();
        for i in 0..1_000_000 {
            note_used_key(&mut used, true, key(i));
        }
        assert_eq!(used.len(), MAX_USED_KEYS);
    }
}
