//! One client session of the Gate.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use pressagio_core::fence::session_lock_key;
use pressagio_core::token::Token;
use pressagio_core::types::{BackendId, Epoch, Owner};
use pressagio_pgwire::Message;
use pressagio_pgwire::frontend::Frontend;
use pressagio_proxy::{
    ClientGone, Group, Mode, MsgReader, MsgWriter, Outcome, Owed, OwedQueue, PAUSE, Stop,
    accept_startup, columns_text, connect_upstream, error_message, expected_terminals,
    flush_reading, frontend, io_err, is_replication, own_flight, own_prepare, own_prepared,
    passthrough, ready, relay_auth, relay_until, spawn_reader_watched,
};
use pressagio_sql::{Class, RESERVED_PREFIX, TxnKind, guarded_param_ok};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio_postgres::Client;

use crate::predict;
use crate::state::{Classified, Gate, Reg};

/// Name of the Gate's own portal, and of its one-flight statement: a statement outside
/// [`PREPARED`] (or any statement before the session has them) is created, run and closed in
/// one message flight, never as the client's unnamed statement or portal. A flight that fails
/// half-way leaves it behind; the next flight starts by closing it.
const OWN: &str = "__prs_o";
/// Terminal responses of one own statement (see [`own`]).
const OWN_TERMINALS: usize = 7;
/// Names the Edge uses for its own statements (it is a client of the Gate).
const EDGE_PREFIX: &str = "__prs_e_";

const LOCK_SQL: &str = "SELECT pg_advisory_lock_shared($1::int8)";
const UNLOCK_SQL: &str = "SELECT pg_advisory_unlock_shared($1::int8)";
/// Drop every hold of a shared session lock (the session setup may have taken it more than
/// once: a redo after a statement that did not drop it after all).
const UNLOCK_ALL_SQL: &str =
    "SELECT count(*) FROM generate_series(1, 8) WHERE pg_advisory_unlock_shared($1::int8)";
const SELF_SQL: &str = "SELECT pg_backend_pid(), (extract(epoch from a.backend_start) * 1000000)::int8, \
     current_setting('pressagio.gate', true) FROM pg_stat_activity a \
     WHERE a.pid = pg_backend_pid()";
const BEGIN_SQL: &str = "BEGIN";
/// The seal (sql/install.sql): deferred constraint triggers run, then the footprint and the
/// transaction id (tripwire: commits are matched to omens by it; `NULL` while the transaction
/// has not written).
const SEAL_SQL: &str = "SELECT fp, xid FROM pressagio.seal()";
/// The footprint so far and the transaction id, without running deferred triggers (the first
/// write of a transaction, announced before it commits).
const FOOTPRINT_SQL: &str = "SELECT coalesce(current_setting('pressagio.fp', true), ''), \
     pg_current_xact_id_if_assigned()::text";
const COMMIT_SQL: &str = "COMMIT";
const ROLLBACK_SQL: &str = "ROLLBACK";
/// The database refuses tracked writes the Gate did not arm (sql/install.sql), so a write
/// misclassified as a read cannot commit without an omen. Armed for the transaction around
/// statements the Gate will seal (a client `COMMIT` or an autocommit write)...
const ARM_LOCAL_SQL: &str = "SELECT set_config('pressagio.armed', 'on', true)";
/// ...or for the session while a released `ALL` omen covers it (coarse path), disarmed
/// afterwards.
const ARM_SESSION_SQL: &str = "SELECT set_config('pressagio.armed', 'on', false)";
const DISARM_SQL: &str = "SELECT set_config('pressagio.armed', '', false)";

/// The Gate's statements that run on every write (and around the coarse path), prepared once
/// per session (at the session setup) under these names and then run with Bind/Execute only:
/// no parse and plan per write. A group that may drop prepared statements (`DISCARD`,
/// `DEALLOCATE ALL`, `DEALLOCATE` of one of these names) makes the session use one-flight
/// statements (see [`OWN`]) until the next session setup prepares them again.
const PREPARED: &[(&str, &str)] = &[
    (BEGIN_SQL, "__prs_o_begin"),
    (ARM_LOCAL_SQL, "__prs_o_arm"),
    (SEAL_SQL, "__prs_o_seal"),
    (FOOTPRINT_SQL, "__prs_o_footprint"),
    (COMMIT_SQL, "__prs_o_commit"),
    (ARM_SESSION_SQL, "__prs_o_arm_session"),
    (DISARM_SQL, "__prs_o_disarm"),
];
/// Terminal responses of one run of a prepared statement (see [`own_prepared`]).
const PREPARED_TERMINALS: usize = 4;

/// Whether a startup parameter (name or value) may name a `pressagio…` setting. PostgreSQL
/// compares setting names without case, and the backend takes `\` in `options` as quoting the
/// next character (`-c PRESSAGIO.x=1` and `-c pr\essagio.x=1` both set `pressagio.x`), so the
/// check ignores both. `pressagio.full_<id>` alone switches the capture trigger off for the
/// session, and its writes then commit with no footprint.
fn names_pressagio(s: &str) -> bool {
    s.replace('\\', "")
        .to_ascii_lowercase()
        .contains("pressagio")
}

fn prepared_name(sql: &str) -> Option<&'static str> {
    PREPARED.iter().find(|(s, _)| *s == sql).map(|(_, n)| *n)
}

/// Whether `e` reports a statement of the Gate's own as missing: something dropped them
/// behind the Gate's back (`DEALLOCATE ALL` run by a function or a trigger).
fn own_missing(e: &Message) -> bool {
    let Ok(pressagio_pgwire::backend::Backend::ErrorResponse { fields }) =
        pressagio_pgwire::backend::Backend::decode(e)
    else {
        return false;
    };
    let field = |c: u8| {
        fields
            .iter()
            .find(|(k, _)| *k == c)
            .map(|(_, v)| v.as_str())
    };
    field(b'C') == Some("26000") && field(b'M').is_some_and(|m| m.contains(RESERVED_PREFIX))
}

/// What the client sees when its transaction was aborted because the Gate's statements were
/// dropped while it ran.
fn own_missing_error() -> Message {
    error_message(
        "ERROR",
        "40001",
        "pressagio: the transaction dropped the Gate's prepared statements (DEALLOCATE inside a \
         function or trigger) and was aborted; retry it",
    )
}

fn sync() -> Message {
    frontend(Frontend::Sync)
}

/// One own statement in one flight (see [`OWN`]).
fn own(sql: &str, params: Vec<Option<Bytes>>) -> Vec<Message> {
    own_flight(OWN, sql, params)
}

/// Statement and portal names clients may not use (the Edge's own names pass).
fn reserved(name: &str) -> bool {
    name.starts_with(RESERVED_PREFIX) && !name.starts_with(EDGE_PREFIX)
}

/// What the Gate does with a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    /// Pass it on; `arm`: a write inside the client's transaction.
    Forward {
        arm: bool,
    },
    /// An autocommit write: the Gate opens a transaction around it, seals and commits it.
    Wrap,
    /// The rest of a pipeline the Gate wrapped (an autocommit write without `Sync`).
    Wrapped,
    /// The client's `COMMIT` of a transaction that wrote: seal, register, wait for release.
    Commit,
    /// Coarse path (footprint `ALL`); `register`: the `ALL` omen is registered and released before
    /// forwarding.
    Coarse {
        register: bool,
    },
    Refuse(&'static str),
}

pub struct Session {
    gate: Arc<Gate>,
    control: Arc<Client>,
    client: MsgWriter<OwnedWriteHalf>,
    rx: mpsc::UnboundedReceiver<Message>,
    /// Fires when the client goes away without `Terminate` (checked while the session waits
    /// on the upstream or on a release).
    gone: ClientGone,
    /// Registrations not yet resolved (resolved once the backend is gone if the session
    /// ends abruptly).
    live_regs: Vec<Reg>,
    /// The client group being processed is an extended-protocol group (for `COPY FROM STDIN`,
    /// see `pressagio_proxy::copy_in`).
    extended: bool,
    up_r: MsgReader<OwnedReadHalf>,
    up_w: MsgWriter<OwnedWriteHalf>,
    /// Transaction status: the last `ReadyForQuery`, advanced by the transaction statements
    /// of pipeline segments sent since.
    status: u8,
    txn_wrote: bool,
    txn_coarse: bool,
    coarse_reg: Option<Reg>,
    stmts: HashMap<String, Classified, foldhash::fast::RandomState>,
    portals: HashMap<String, Arc<Vec<Class>>, foldhash::fast::RandomState>,
    backend: BackendId,
    epoch: Epoch,
    /// Quorum mode: the epoch of every lane whose session lock this session holds.
    held_lanes: Vec<Option<u64>>,
    /// Quorum mode: the membership `seq` whose session lock this session holds, and the view of
    /// that membership (every registration of the session is made and released under it).
    member_seq: Option<u64>,
    view: Option<pressagio_core::quorum::GateView>,
    /// A statement may have dropped the session locks (`redo_setup`): the session setup takes
    /// them all again.
    locks_lost: bool,
    needs_setup: bool,
    discard_until_sync: bool,
    /// Owed responses, oldest first.
    owed: OwedQueue,
    /// Client messages were sent upstream without `Sync` since the last `ReadyForQuery`.
    seg_open: bool,
    /// The server reported an error since the last `ReadyForQuery` (it skips to `Sync`).
    seg_error: bool,
    /// The Gate opened a transaction around an autocommit write of the current pipeline.
    seg_wrapped: bool,
    /// When that write's first segment was sent (its stage timers start there).
    wrap_started: Option<u64>,
    /// Registrations to resolve at the next `ReadyForQuery` (a `COMMIT` sent without `Sync`).
    seg_regs: Vec<Reg>,
    /// `pressagio.armed` is set for the session (coarse path) and must be cleared.
    armed_session: bool,
    /// First-touch announcement: the omen registered when the transaction's first write
    /// statement completed, and its footprint. Resolved when the transaction ends; the commit
    /// registers the rest of the footprint and waits for both releases.
    early_reg: Option<(Reg, Vec<Token>)>,
    /// The statements of [`PREPARED`] exist in the upstream session.
    prepared: bool,
}

pub async fn handle(gate: Arc<Gate>, control: Arc<Client>, sock: TcpStream) {
    gate.counters.inc("sessions");
    if let Err(e) = start(gate, control, sock).await
        && pressagio_proxy::env::debug()
    {
        eprintln!("pressagio-gate: session ended: {e}");
    }
}

async fn start(gate: Arc<Gate>, control: Arc<Client>, sock: TcpStream) -> std::io::Result<()> {
    sock.set_nodelay(true)?;
    let (cr, cw) = sock.into_split();
    let mut creader = MsgReader::new(cr);
    let mut client = MsgWriter::new(cw);
    let Some((protocol, mut params)) =
        accept_startup(&mut creader, &mut client, &gate.cfg.upstream).await?
    else {
        return Ok(());
    };
    // The session mark comes from the startup packet, so RESET ALL / DISCARD ALL restore
    // it; clients may not set it themselves.
    if params
        .iter()
        .any(|(k, v)| names_pressagio(k) || names_pressagio(v))
    {
        client.push(&error_message(
            "FATAL",
            "42501",
            "pressagio: clients may not set pressagio.* settings",
        ));
        client.flush().await?;
        return Ok(());
    }
    // Replication sessions (walsender) cannot run the session setup. They are relayed
    // untouched and without the mark: physical replication cannot write, and the triggers
    // refuse the writes and DDL of logical replication sessions (`replication=database`),
    // which carry no mark.
    if is_replication(&params) {
        gate.counters.inc("replication_sessions");
        let (up_r, up_w) = connect_upstream(&gate.cfg.upstream, protocol, params).await?;
        return passthrough(creader, client, up_r, up_w).await;
    }
    let mark = format!("-c pressagio.gate={}", gate.cfg.gate_id);
    match params.iter_mut().find(|(k, _)| k == "options") {
        Some((_, v)) => {
            v.push(' ');
            v.push_str(&mark);
        }
        None => params.push(("options".into(), mark)),
    }
    let (mut up_r, mut up_w) = connect_upstream(&gate.cfg.upstream, protocol, params).await?;
    let Some(final_ready) = relay_auth(
        &mut creader,
        &mut client,
        &mut up_r,
        &mut up_w,
        &mut Vec::new(),
    )
    .await?
    else {
        return Ok(());
    };
    let (rx, gone) = spawn_reader_watched(creader);
    let mut s = Session {
        gate,
        control,
        client,
        rx,
        gone,
        live_regs: Vec::new(),
        extended: false,
        up_r,
        up_w,
        status: b'I',
        txn_wrote: false,
        txn_coarse: false,
        coarse_reg: None,
        stmts: HashMap::default(),
        portals: HashMap::default(),
        backend: BackendId {
            pid: 0,
            backend_start: 0,
        },
        epoch: Epoch(0),
        held_lanes: Vec::new(),
        member_seq: None,
        view: None,
        locks_lost: false,
        needs_setup: true,
        discard_until_sync: false,
        owed: OwedQueue::default(),
        seg_open: false,
        seg_error: false,
        seg_wrapped: false,
        wrap_started: None,
        seg_regs: Vec::new(),
        armed_session: false,
        early_reg: None,
        prepared: false,
    };
    if let Err(e) = s.session_setup().await {
        s.client.push(&error_message(
            "FATAL",
            "57P01",
            &format!("pressagio: session setup failed: {e}"),
        ));
        s.client.flush().await?;
        return Ok(());
    }
    s.client.push(&final_ready);
    s.client.flush().await?;
    let r = s.run().await;
    // What the server sent before it went away (a `FATAL` such as 57P01 after
    // `pg_terminate_backend`) still reaches the client, as it would directly.
    let _ = s.client.flush().await;
    s.finish();
    r
}

impl Session {
    /// Note an error of `e`: if it reports the Gate's statements missing, stop using them
    /// until the next session setup prepares them again. Returns whether it did.
    fn note_own_missing(&mut self, e: Option<&Message>) -> bool {
        let missing = e.is_some_and(own_missing);
        if missing {
            self.prepared = false;
            self.needs_setup = true;
            self.locks_lost = true;
            self.gate.counters.inc("own_statements_missing");
        }
        missing
    }

    fn owner(&self) -> Owner {
        Owner {
            gate: self.gate.cfg.gate_id,
            backend: self.backend,
        }
    }

    async fn register(
        &mut self,
        fp: Vec<Token>,
        owner: Owner,
        xid: Option<u64>,
    ) -> Result<Reg, pressagio_core::sequencer::SeqError> {
        let r = if self.gate.lanes.get().is_some() {
            let view = self
                .view
                .clone()
                .ok_or(pressagio_core::sequencer::SeqError::LeaseExpired)?;
            self.gate
                .register_quorum(fp, owner, xid, &self.held_lanes, &view)
                .await?
        } else {
            self.gate.register(fp, owner, xid).await?
        };
        self.live_regs.push(r);
        Ok(r)
    }

    fn resolve(&mut self, r: Reg) {
        self.live_regs
            .retain(|x| x.id != r.id || x.epoch != r.epoch);
        self.gate.resolve(r);
    }

    /// One own statement on an advisory lock key, in its own flight.
    async fn lock_op(&mut self, sql: &str, key: i64) -> std::io::Result<()> {
        let mut m = own(sql, vec![Some(Bytes::from(key.to_string()))]);
        m.push(sync());
        let o = self.flight(&m, Mode::Hide).await?;
        if o.error.is_some() {
            return Err(io_err("session lock"));
        }
        Ok(())
    }

    /// Session setup with a quorum of announcers. First the membership: the session lock of
    /// the membership `seq`, then (after it) the committed `seq`, so that the coordinator's
    /// fence of older views waits for this session or this session sees the newer membership.
    /// Then the setup in every lane of the view (the lane's session lock, then its committed
    /// epoch);
    /// a lane whose epoch moved meanwhile is not held (the session never registers there). The
    /// lanes held must be able to release under the view.
    async fn session_setup_lanes(
        &mut self,
        links: &[Arc<crate::link::Link>],
    ) -> std::io::Result<()> {
        use pressagio_core::fence::{lane_lock_key, membership_lock_key};
        let mut m = self
            .gate
            .membership()
            .ok_or_else(|| io_err("no membership"))?;
        if std::mem::take(&mut self.locks_lost) {
            // Hold nothing as far as the setup knows (an extra shared hold is harmless).
            self.member_seq = None;
            self.held_lanes.clear();
        }
        let mut tries = 0;
        while self.member_seq != Some(m.seq) {
            self.lock_op(LOCK_SQL, membership_lock_key(m.seq)).await?;
            let committed = pressagio_gate::membership::seq(&self.control)
                .await
                .map_err(io_err)?;
            if committed == m.seq {
                // Release the lock of the previous view.
                if let Some(prev) = self.member_seq.take() {
                    self.lock_op(UNLOCK_ALL_SQL, membership_lock_key(prev))
                        .await?;
                }
                self.member_seq = Some(m.seq);
                break;
            }
            self.lock_op(UNLOCK_SQL, membership_lock_key(m.seq)).await?;
            self.gate.counters.inc("membership_setup_retries");
            tries += 1;
            if tries > 20 {
                return Err(io_err("membership keeps changing"));
            }
            let fresh = pressagio_gate::membership::load(&self.control)
                .await
                .map_err(io_err)?;
            self.gate.set_membership(fresh);
            m = self
                .gate
                .membership()
                .ok_or_else(|| io_err("no membership"))?;
        }
        let view = m.gate_view();
        let lanes = view.lanes();
        let idle = self.status == b'I' && self.live_regs.is_empty();
        let mut held = std::mem::take(&mut self.held_lanes);
        held.resize(links.len(), None);
        for (i, h) in held.iter_mut().enumerate() {
            // A lane that left the view: nothing of this session is pending there any more
            // once it is idle, so its lock goes (a later restart of that announcer need not
            // terminate this session).
            if let Some(e) = *h
                && !lanes.contains(&(i as u64))
                && idle
            {
                self.lock_op(UNLOCK_ALL_SQL, lane_lock_key(i as u32, Epoch(e)))
                    .await?;
                *h = None;
            }
        }
        for lane in lanes.iter().map(|l| *l as usize) {
            let Some(l) = links.get(lane) else { continue };
            let e = l.epoch.load(std::sync::atomic::Ordering::Acquire);
            if e == 0 || !l.is_up() || held[lane] == Some(e) {
                continue;
            }
            self.lock_op(LOCK_SQL, lane_lock_key(lane as u32, Epoch(e)))
                .await?;
            let current: i64 = self
                .control
                .query_one(
                    "SELECT current FROM pressagio.lane_epoch WHERE lane = $1",
                    &[&(lane as i32)],
                )
                .await
                .map_err(io_err)?
                .get(0);
            if current as u64 == e {
                held[lane] = Some(e);
            }
        }
        let have: Vec<u64> = lanes
            .iter()
            .copied()
            .filter(|l| {
                let i = *l as usize;
                held[i].is_some()
                    && held[i] == Some(links[i].epoch.load(std::sync::atomic::Ordering::Acquire))
            })
            .collect();
        self.held_lanes = held;
        self.view = Some(view.clone());
        if !view.release_ok(&have, pressagio_core::quorum::QuorumMutations::default()) {
            return Err(io_err("no quorum of announcers"));
        }
        Ok(())
    }

    /// Process a group, unless the client goes away first. Then the work in flight is
    /// abandoned: the backend is terminated (`pg_terminate_backend` with pid and
    /// `backend_start`), which releases its locks and rolls back what it had not committed,
    /// and every registration is resolved once the backend is gone (then a `COMMIT` in flight
    /// either committed or never will).
    async fn process_watched(&mut self, g: Group) -> std::io::Result<()> {
        let mut gone = self.gone.clone();
        let r = tokio::select! {
            biased;
            r = self.process(g) => Some(r),
            _ = gone.wait() => None,
        };
        match r {
            Some(r) => r,
            None => {
                self.on_client_gone();
                Err(io_err("client disconnected while the session was waiting"))
            }
        }
    }

    fn on_client_gone(&mut self) {
        self.gate.counters.inc("client_gone_terminations");
        let control = self.control.clone();
        let b = self.backend;
        if b.pid != 0 {
            tokio::spawn(async move {
                crate::control::wait_backend_gone(&control, b).await;
            });
        }
        // Resolved by `finish` (after the backend is gone).
    }

    fn push_up(&mut self, msgs: &[Message]) {
        for m in msgs {
            self.up_w.push(m);
        }
    }

    async fn relay(&mut self, mode: Mode) -> std::io::Result<Outcome> {
        relay_until(
            &mut self.up_r,
            &mut self.up_w,
            &mut self.client,
            &mut self.rx,
            mode,
            Stop::Ready,
            self.extended,
        )
        .await
    }

    /// Send `msgs` (ending with `Sync`) and relay their responses up to `ReadyForQuery`.
    /// Only when nothing is owed.
    async fn flight(&mut self, msgs: &[Message], mode: Mode) -> std::io::Result<Outcome> {
        debug_assert!(self.owed.is_empty());
        self.push_up(msgs);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        self.relay(mode).await
    }

    /// The messages of the Gate's own statements `sqls` and their number of terminal
    /// responses: runs of the prepared statements when the session has them, one-flight
    /// statements otherwise.
    fn hidden(&self, sqls: &[&str]) -> (Vec<Message>, usize) {
        let mut msgs = Vec::new();
        let mut terminals = 0;
        for sql in sqls {
            match prepared_name(sql).filter(|_| self.prepared) {
                Some(name) => {
                    msgs.extend(own_prepared(OWN, name));
                    terminals += PREPARED_TERMINALS;
                }
                None => {
                    msgs.extend(own(sql, vec![]));
                    terminals += OWN_TERMINALS;
                }
            }
        }
        (msgs, terminals)
    }

    /// [`Self::hidden`] followed by `Sync`, for one flight.
    fn hidden_sync(&self, sqls: &[&str]) -> Vec<Message> {
        let (mut msgs, _) = self.hidden(sqls);
        msgs.push(sync());
        msgs
    }

    /// Queue hidden own statements in front of the next client messages. A simple `Query`
    /// cannot follow extended messages safely (after an error the server would skip it
    /// until a `Sync` that never comes), so the prefix of a simple query gets its own `Sync`.
    fn push_hidden(&mut self, sqls: &[&str], simple: bool) {
        let (msgs, n) = self.hidden(sqls);
        self.push_up(&msgs);
        // After an error the server skips everything up to the next `Sync`: nothing comes back.
        if !self.seg_error {
            self.owed.push(Owed::Terminals { hide: true, n });
        }
        if simple {
            self.up_w.push(&sync());
            self.owed.push(Owed::Ready { hide: true });
        }
    }

    /// One message of the upstream, in the order of [`Self::owed`].
    async fn upstream_message(&mut self, m: Message) -> std::io::Result<()> {
        if self.owed.route(m.tag) {
            self.client.push(&m);
        }
        match m.tag {
            // Also the error of a hidden statement: the client's next messages are skipped.
            b'E' => {
                self.seg_error = true;
                self.note_own_missing(Some(&m));
            }
            b'Z' => self.on_status(m.body.first().copied().unwrap_or(b'I')),
            _ => {}
        }
        Ok(())
    }

    /// Wait for everything owed (sent upstream before).
    async fn drain(&mut self) -> std::io::Result<()> {
        if self.owed.is_empty() {
            return Ok(());
        }
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        while !self.owed.is_empty() {
            let m = self.up_r.message().await?;
            self.upstream_message(m).await?;
        }
        self.client.flush().await
    }

    /// Session setup: shared session lock of the current epoch, then (separately, after it)
    /// the epoch check; pid + backend_start.
    async fn session_setup(&mut self) -> std::io::Result<()> {
        self.drain().await?;
        let e = self.gate.epoch();
        if let Some(links) = self.gate.lanes.get().cloned() {
            self.session_setup_lanes(&links).await?;
        } else {
            let key = Bytes::from(session_lock_key(e).to_string());
            let mut lock = own(LOCK_SQL, vec![Some(key)]);
            lock.push(sync());
            let o = self.flight(&lock, Mode::Hide).await?;
            if o.error.is_some() {
                return Err(io_err("session lock"));
            }
            // After the lock: the committed epoch must still be `e`, or the fence of a newer
            // epoch may already have passed this session.
            let current: i64 = self
                .control
                .query_one("SELECT current FROM pressagio.epoch", &[])
                .await
                .map_err(io_err)?
                .get(0);
            if current as u64 != e.0 {
                return Err(io_err("epoch changed"));
            }
        }
        // The statements of every write are (re)created in the same flight.
        let mut msgs: Vec<Message> = PREPARED
            .iter()
            .flat_map(|(sql, name)| own_prepare(name, sql))
            .collect();
        msgs.extend(own(SELF_SQL, vec![]));
        msgs.push(sync());
        let o = self.flight(&msgs, Mode::Capture).await?;
        if let Some(e) = o.error {
            // Most likely a database whose sql/install.sql predates this Gate.
            let text = match pressagio_pgwire::backend::Backend::decode(&e) {
                Ok(pressagio_pgwire::backend::Backend::ErrorResponse { fields }) => {
                    fields.into_iter().find(|(c, _)| *c == b'M').map(|(_, m)| m)
                }
                _ => None,
            };
            return Err(io_err(format!(
                "{} (run sql/install.sql of this release on the database)",
                text.unwrap_or_else(|| "own statements".into())
            )));
        }
        let row = o.rows.first().ok_or_else(|| io_err("no backend row"))?;
        let cols = columns_text(row);
        let pid: u32 = cols
            .first()
            .cloned()
            .flatten()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| io_err("pid"))?;
        let start: u64 = cols
            .get(1)
            .cloned()
            .flatten()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| io_err("backend_start"))?;
        let mark = cols.get(2).cloned().flatten().unwrap_or_default();
        if mark != self.gate.cfg.gate_id.to_string() {
            return Err(io_err("session mark missing"));
        }
        self.backend = BackendId {
            pid,
            backend_start: start,
        };
        self.epoch = e;
        self.needs_setup = false;
        self.prepared = true;
        Ok(())
    }

    async fn run(&mut self) -> std::io::Result<()> {
        let mut pending: Vec<Message> = Vec::new();
        loop {
            tokio::select! {
                biased;
                m = self.rx.recv() => {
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
                    self.process_watched(group).await?;
                }
                // The client paused in the middle of a group: PostgreSQL would already be
                // executing what arrived (and report an error at once), so forward it as a
                // pipeline segment.
                // Lazy: a disabled branch still evaluates its expression, and `sleep` reads the
                // clock; an `async` block does nothing until it is polled.
                _ = async { tokio::time::sleep(PAUSE).await }, if !pending.is_empty() => {
                    self.gate.counters.inc("paused_segments");
                    let g = Group::Extended { msgs: std::mem::take(&mut pending), sync: false };
                    self.process_watched(g).await?;
                }
                m = self.up_r.message() => {
                    // Asynchronous messages, and the responses of pipeline segments.
                    let m = m?;
                    self.upstream_message(m).await?;
                    self.client.flush().await?;
                }
            }
        }
    }

    /// Track statements and portals; return the classes of what the group executes.
    fn executed(&mut self, g: &Group) -> Vec<Class> {
        const RESERVED: Class =
            Class::Forbidden("statement and portal names starting with __prs_ are reserved");
        const GUARD: Class = Class::Forbidden("set_config of a pressagio.* setting");
        let mut out = Vec::new();
        match g {
            Group::Simple(m) => {
                self.stmts.remove("");
                self.portals.remove("");
                match Frontend::decode(m) {
                    Ok(Frontend::Query { sql }) => {
                        let c = self.gate.classify(&sql);
                        if c.guards.is_empty() {
                            out.extend(c.classes.iter().cloned());
                        } else {
                            out.push(GUARD);
                        }
                    }
                    _ => out.push(Class::Coarse),
                }
            }
            Group::Extended { msgs, .. } => {
                for m in msgs {
                    match Frontend::decode(m) {
                        Ok(Frontend::Parse { statement, sql, .. }) => {
                            if reserved(&statement) {
                                out.push(RESERVED);
                                continue;
                            }
                            let mut c = self.gate.classify(&sql);
                            if c.classes.len() > 1 {
                                // The server refuses it; classify as coarse anyway.
                                c.classes = Arc::new(vec![Class::Coarse]);
                            }
                            self.stmts.insert(statement, c);
                        }
                        Ok(Frontend::Bind {
                            portal,
                            statement,
                            params,
                            ..
                        }) => {
                            if reserved(&portal) || reserved(&statement) {
                                out.push(RESERVED);
                                continue;
                            }
                            let c = match self.stmts.get(&statement) {
                                Some(c) => {
                                    // Parameters used as set_config names (text or binary
                                    // `text`: the same bytes).
                                    let ok = c.guards.iter().all(|&i| {
                                        guarded_param_ok(params.get(i).and_then(|p| p.as_deref()))
                                    });
                                    if ok {
                                        c.classes.clone()
                                    } else {
                                        out.push(GUARD);
                                        Arc::new(vec![GUARD])
                                    }
                                }
                                None => Arc::new(vec![Class::Coarse]),
                            };
                            self.portals.insert(portal, c);
                        }
                        Ok(Frontend::Execute { portal, .. }) => {
                            if reserved(&portal) {
                                out.push(RESERVED);
                                continue;
                            }
                            match self.portals.get(&portal) {
                                Some(c) => out.extend(c.iter().cloned()),
                                None => out.push(Class::Coarse),
                            }
                        }
                        Ok(Frontend::Describe { name, .. }) => {
                            if reserved(&name) {
                                out.push(RESERVED);
                            }
                        }
                        Ok(Frontend::Close { kind, name }) => {
                            if reserved(&name) {
                                out.push(RESERVED);
                            } else if kind == b'S' {
                                self.stmts.remove(&name);
                            } else {
                                self.portals.remove(&name);
                            }
                        }
                        Ok(_) => {}
                        Err(_) => out.push(Class::Coarse),
                    }
                }
            }
            Group::Single(m) if m.tag == b'F' => out.push(Class::Coarse),
            Group::Single(_) | Group::Terminate => {}
        }
        out
    }

    fn plan(&self, execs: &[Class]) -> Plan {
        if let Some(Class::Forbidden(why)) = execs.iter().find(|c| matches!(c, Class::Forbidden(_)))
        {
            return Plan::Refuse(why);
        }
        let txn = execs.iter().any(|c| matches!(c, Class::Txn { .. }));
        let write = execs.iter().any(|c| matches!(c, Class::Write { .. }));
        let coarse = execs.iter().any(|c| matches!(c, Class::Coarse)) || (txn && execs.len() > 1);
        if self.seg_wrapped {
            if coarse || txn {
                return Plan::Refuse(
                    "transaction control or coarse statements in a pipeline after an autocommit \
                     write without Sync are not supported; send Sync after the write",
                );
            }
            return Plan::Wrapped;
        }
        if coarse {
            // A coarse group that ends or leaves a transaction
            // (`ROLLBACK; UPDATE ...` in a failed one, `COMMIT; ...`) commits outside any
            // seal: register first, as outside a transaction.
            return Plan::Coarse {
                register: self.status == b'I' || txn,
            };
        }
        if let [
            Class::Txn {
                kind: TxnKind::Commit,
                ..
            },
        ] = execs
        {
            if self.status == b'T'
                && (self.txn_wrote || self.txn_coarse || self.coarse_reg.is_some())
            {
                return Plan::Commit;
            }
            return Plan::Forward { arm: false };
        }
        if self.status == b'I' && write {
            return Plan::Wrap;
        }
        Plan::Forward {
            arm: self.status == b'T' && write,
        }
    }

    /// Responses the server would have sent before failing at the first `Execute`.
    fn ack_prefix(&mut self, g: &Group) {
        if let Group::Extended { msgs, .. } = g {
            for m in msgs {
                match m.tag {
                    b'P' => self.client.push(&Message::new(b'1', Bytes::new())),
                    b'B' => self.client.push(&Message::new(b'2', Bytes::new())),
                    b'E' => break,
                    _ => {}
                }
            }
        }
    }

    /// Answer a group with an error instead of forwarding it. As on the server, the rest of
    /// the pipeline is skipped up to the client's `Sync`.
    async fn refuse(&mut self, g: &Group, err: Message) -> std::io::Result<()> {
        self.drain().await?;
        self.ack_prefix(g);
        self.client.push(&err);
        if g.ends_with_ready() {
            self.end_refused_pipeline().await
        } else {
            self.discard_until_sync = true;
            self.client.flush().await
        }
    }

    /// The client's `Sync` after a refusal: end what the server has of the pipeline.
    async fn end_refused_pipeline(&mut self) -> std::io::Result<()> {
        self.drain().await?;
        if self.seg_wrapped {
            let o = self
                .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
                .await?;
            self.on_status(o.status);
        } else if self.seg_open {
            let o = self.flight(&[sync()], Mode::Hide).await?;
            self.on_status(o.status);
        }
        self.client.push(&ready(self.status));
        self.client.flush().await
    }

    /// First-touch announcement: after the first write statement of a transaction
    /// completed (the client already has its result), read the footprint so far and register
    /// it, without waiting for the release. Its lead then elapses while the rest of the
    /// transaction runs; the commit registers only what this omen does not cover. Only when
    /// nothing is in flight (not inside a pipeline segment). A footprint that cannot be read
    /// or registered is simply not announced (the commit registers everything).
    async fn first_touch(&mut self, g: &Group) -> std::io::Result<()> {
        if !self.gate.cfg.first_touch
            || self.early_reg.is_some()
            || !g.ends_with_ready()
            || self.status != b'T'
            || self.seg_open
            || !self.owed.is_empty()
        {
            return Ok(());
        }
        // One-flight: the client's group may have dropped the Gate's prepared statements (a
        // function running `DEALLOCATE ALL`), and the client already has its `ReadyForQuery`.
        let mut probe = own(FOOTPRINT_SQL, vec![]);
        probe.push(sync());
        let o = self.flight(&probe, Mode::Capture).await?;
        self.on_status(o.status);
        self.announce_first(&o).await;
        Ok(())
    }

    /// Whether the first-touch footprint of a write group inside a transaction can be read in
    /// the group's own flight: the transaction is already open, nothing else is in flight and
    /// nothing is announced yet.
    fn touch_in_flight(&self, g: &Group) -> bool {
        self.gate.cfg.first_touch
            && self.early_reg.is_none()
            && g.ends_with_ready()
            && self.status == b'T'
            && !self.seg_open
            && !self.seg_error
    }

    /// A write group inside a transaction, with the first-touch footprint read behind it in
    /// the same flight. The client's `ReadyForQuery` is held until the read is back, then
    /// carries the final status (a read that failed after a successful group is reported as the
    /// group's error).
    async fn send_group_touched(&mut self, g: &Group) -> std::io::Result<()> {
        g.push_to(&mut self.up_w);
        let probe = self.hidden_sync(&[FOOTPRINT_SQL]);
        self.push_up(&probe);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        self.drain().await?;
        let o = self
            .relay(Mode::Forward {
                hold_z: true,
                record: false,
            })
            .await?;
        let f = self.relay(Mode::Capture).await?;
        let missing = self.note_own_missing(f.error.as_ref());
        if o.error.is_none()
            && o.status != b'E'
            && let Some(e) = f.error.clone()
        {
            self.client
                .push(&if missing { own_missing_error() } else { e });
        }
        self.client.push(&ready(f.status));
        self.client.flush().await?;
        self.on_status(f.status);
        self.announce_first(&f).await;
        Ok(())
    }

    /// Register the footprint read by a first-touch probe, if it is a usable one.
    async fn announce_first(&mut self, o: &Outcome) {
        let fp = o
            .rows
            .first()
            .and_then(pressagio_proxy::first_column_text)
            .and_then(|s| Token::parse_footprint(&s));
        let xid = o.rows.first().and_then(xid_of);
        match fp {
            Some(fp) if o.error.is_none() && !fp.is_empty() && o.status == b'T' => {
                match self.register(fp.clone(), self.owner(), xid).await {
                    Ok(r) => {
                        self.gate.counters.inc("first_touch_announced");
                        self.early_reg = Some((r, fp));
                    }
                    Err(_) => self.gate.counters.inc("first_touch_skipped"),
                }
            }
            _ => self.gate.counters.inc("first_touch_skipped"),
        }
    }

    /// A `ReadyForQuery` from the server.
    fn on_status(&mut self, new: u8) {
        if new == b'I' {
            if let Some(r) = self.coarse_reg.take() {
                self.resolve(r);
            }
            if let Some((r, _)) = self.early_reg.take() {
                self.resolve(r);
            }
            self.txn_wrote = false;
            self.txn_coarse = false;
        }
        for r in std::mem::take(&mut self.seg_regs) {
            self.resolve(r);
        }
        self.seg_open = false;
        self.seg_error = false;
        self.seg_wrapped = false;
        self.wrap_started = None;
        self.status = new;
    }

    /// Transaction statements sent in a pipeline segment move the status before the server
    /// reports it. If one fails, the server skips the rest of the pipeline anyway.
    fn predict_status(&mut self, execs: &[Class]) {
        for c in execs {
            let Class::Txn { kind, .. } = c else { continue };
            match kind {
                TxnKind::Begin if self.status == b'I' => self.status = b'T',
                TxnKind::Commit | TxnKind::Rollback => {
                    // Resolved only once the server reports the end of the pipeline.
                    if let Some(r) = self.coarse_reg.take() {
                        self.seg_regs.push(r);
                    }
                    if let Some((r, _)) = self.early_reg.take() {
                        self.seg_regs.push(r);
                    }
                    self.txn_wrote = false;
                    self.txn_coarse = false;
                    self.status = b'I';
                }
                _ => {}
            }
        }
    }

    /// Send the group (after whatever was queued) and handle its responses: up to its
    /// `ReadyForQuery`, or later (a segment).
    async fn send_group(&mut self, g: &Group, execs: &[Class]) -> std::io::Result<()> {
        g.push_segment_to(&mut self.up_w);
        flush_reading(&mut self.up_w, &mut self.up_r).await?;
        if g.ends_with_ready() {
            self.drain().await?;
            let o = self
                .relay(Mode::Forward {
                    hold_z: false,
                    record: false,
                })
                .await?;
            self.on_status(o.status);
        } else {
            let n = expected_terminals(g.messages());
            // Skipped by the server after an error: no response will come.
            if n > 0 && !self.seg_error {
                self.owed.push(Owed::Terminals { hide: false, n });
            }
            self.seg_open = true;
            self.predict_status(execs);
        }
        Ok(())
    }

    /// `(BEGIN, rest)` when an extended group outside a transaction starts with `BEGIN` and
    /// goes on with more statements.
    fn begin_split(&mut self, g: &Group) -> Option<(Group, Group)> {
        let Group::Extended { msgs, sync } = g else {
            return None;
        };
        if self.status != b'I' || self.seg_open || self.seg_wrapped {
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
                ..
            },
        ] = self.executed(&begin).as_slice()
        else {
            return None;
        };
        Some((
            begin,
            Group::Extended {
                msgs: rest.to_vec(),
                sync: *sync,
            },
        ))
    }

    async fn process(&mut self, g: Group) -> std::io::Result<()> {
        self.gate.counters.inc("groups");
        self.extended = matches!(g, Group::Extended { sync: true, .. });
        if self.discard_until_sync {
            if g.ends_with_ready() {
                self.discard_until_sync = false;
                self.end_refused_pipeline().await?;
            }
            return Ok(());
        }
        // Quorum mode: a lane of the view came back (or changed epoch) since the session
        // setup: take its session lock too; the membership changed: set up again under the
        // new view.
        if let Some(links) = self.gate.lanes.get() {
            let m = self.gate.membership();
            let moved = m.as_ref().map(|m| m.seq) != self.member_seq;
            let lanes = self.view.as_ref().map(|v| v.lanes()).unwrap_or_default();
            if moved
                || lanes.iter().any(|lane| {
                    let i = *lane as usize;
                    links.get(i).is_some_and(|l| {
                        let e = l.epoch.load(std::sync::atomic::Ordering::Acquire);
                        e != 0 && l.is_up() && self.held_lanes.get(i).copied().flatten() != Some(e)
                    })
                })
            {
                self.needs_setup = true;
            }
        }
        if self.needs_setup && self.status != b'E' && !self.seg_open {
            self.gate.counters.inc("session_setup_redo");
            self.session_setup().await?;
        }
        // `BEGIN` in the same flight as the first statements of the transaction (pgjdbc with
        // autocommit off): the same as a pipeline that sends `BEGIN`, then the rest. Treating
        // the whole group as coarse would register `ALL` for every transaction.
        if let Some((begin, rest)) = self.begin_split(&g) {
            self.gate.counters.inc("begin_split");
            Box::pin(self.process(begin)).await?;
            return Box::pin(self.process(rest)).await;
        }
        let execs = self.executed(&g);
        let redo = execs.iter().any(|c| {
            matches!(
                c,
                Class::Harmless { redo_setup: true } | Class::Write { redo_setup: true }
            )
        });
        if redo {
            // The group may drop the prepared statements before the Gate's own statements that
            // follow it in the same flight run.
            self.prepared = false;
        }
        let mut plan = self.plan(&execs);
        if !matches!(plan, Plan::Forward { .. } | Plan::Refuse(_)) {
            // Settle what is owed: a pending error means the server skips this group.
            self.drain().await?;
            if self.seg_error {
                plan = Plan::Forward { arm: false };
            }
        }
        if let Plan::Refuse(why) = plan {
            self.gate.counters.inc("forbidden");
            let code = if why.starts_with("transaction control") {
                "0A000"
            } else {
                "42501"
            };
            let err = error_message("ERROR", code, &format!("pressagio: {why}"));
            return self.refuse(&g, err).await;
        }
        let simple = matches!(g, Group::Simple(_));
        if self.armed_session && self.coarse_reg.is_none() && self.status != b'E' {
            // Own `Sync` unless a client segment is open (as for the coarse arm): in the same
            // implicit block as a following `BEGIN`, this `SELECT` would take the transaction's
            // snapshot, and the client's `SET TRANSACTION ISOLATION LEVEL` would then fail.
            self.push_hidden(&[DISARM_SQL], simple || !self.seg_open);
            self.armed_session = false;
        }
        match plan {
            Plan::Forward { arm } => {
                self.gate.counters.inc("forward");
                if arm {
                    self.txn_wrote = true;
                    self.push_hidden(&[ARM_LOCAL_SQL], simple);
                }
                if arm && self.touch_in_flight(&g) {
                    self.send_group_touched(&g).await?;
                } else {
                    self.send_group(&g, &execs).await?;
                    if arm {
                        self.first_touch(&g).await?;
                    }
                }
            }
            Plan::Coarse { register } => self.coarse(&g, &execs, register).await?,
            Plan::Commit => self.commit(&g, &execs).await?,
            Plan::Wrap => {
                self.gate.counters.inc("wrapped_autocommit");
                self.wrap_started = Some(self.gate.now());
                self.push_hidden(&[BEGIN_SQL, ARM_LOCAL_SQL], simple);
                self.seg_wrapped = true;
                self.seg_open = true;
                self.wrapped(&g, &execs, true).await?;
            }
            Plan::Wrapped => self.wrapped(&g, &execs, false).await?,
            Plan::Refuse(_) => unreachable!("handled above"),
        }
        if redo {
            self.needs_setup = true;
            self.locks_lost = true;
        }
        Ok(())
    }

    /// Coarse path: footprint `{ALL}`. Registered and released before forwarding (outside a
    /// transaction, or when the group ends one); otherwise the `ALL` is added at the commit.
    async fn coarse(&mut self, g: &Group, execs: &[Class], register: bool) -> std::io::Result<()> {
        self.gate.counters.inc("coarse");
        let simple = matches!(g, Group::Simple(_));
        if !register {
            if self.status == b'T' {
                self.txn_coarse = true;
                self.push_hidden(&[ARM_LOCAL_SQL], simple);
            }
            return self.send_group(g, execs).await;
        }
        let reg = match self.register(vec![Token::all()], self.owner(), None).await {
            Ok(r) => r,
            Err(e) => {
                let err = error_message("ERROR", "57P03", &format!("pressagio: register: {e:?}"));
                return self.refuse(g, err).await;
            }
        };
        if self.gate.await_release(reg).await.is_err() {
            self.resolve(reg);
            let err = error_message("ERROR", "57P03", "pressagio: release not granted");
            return self.refuse(g, err).await;
        }
        if self.gate.cfg.tripwire {
            // Tripwire: the group's commits (transaction ids unknown yet) are matched by WAL
            // position, from here to the resolution of the `ALL` omen.
            match crate::tripwire::wal_lsn(&self.control).await {
                Ok(lsn) => self.gate.open_coarse(Gate::coarse_key(reg), lsn),
                Err(_) => self.gate.counters.inc("tripwire_errors"),
            }
        }
        if self.status != b'E' {
            // The arm gets its own `Sync` unless a client segment is open. Otherwise it would
            // share an implicit transaction block with the client's statement, and statements
            // that must run outside one would fail only through the Gate (`COMMIT PREPARED`,
            // `VACUUM`, `CREATE INDEX CONCURRENTLY`, a `CALL` that commits). The arm is a
            // session setting: the `Sync` commits nothing of the client's.
            self.push_hidden(&[ARM_SESSION_SQL], simple || !self.seg_open);
            self.armed_session = true;
        }
        if !g.ends_with_ready() {
            // Resolved at the end of the transaction (`ReadyForQuery('I')`).
            if let Some(old) = self.coarse_reg.replace(reg) {
                self.seg_regs.push(old);
            }
            self.txn_coarse = true;
            return self.send_group(g, execs).await;
        }
        g.push_to(&mut self.up_w);
        let r = async {
            flush_reading(&mut self.up_w, &mut self.up_r).await?;
            self.drain().await?;
            self.relay(Mode::Forward {
                hold_z: false,
                record: false,
            })
            .await
        }
        .await;
        match r {
            Ok(o) => {
                if o.status == b'I' {
                    self.resolve(reg);
                } else {
                    if let Some(old) = self.coarse_reg.replace(reg) {
                        self.seg_regs.push(old);
                    }
                    self.txn_coarse = true;
                }
                self.on_status(o.status);
                Ok(())
            }
            Err(e) => {
                self.resolve_when_gone(reg);
                Err(e)
            }
        }
    }

    /// Seal (nothing owed). Returns the footprint and the transaction id, or the error
    /// to report.
    async fn seal(&mut self) -> std::io::Result<Result<(Vec<Token>, Option<u64>), Message>> {
        let o = self
            .flight(&self.hidden_sync(&[SEAL_SQL]), Mode::Capture)
            .await?;
        if let Some(e) = o.error {
            return Ok(Err(e));
        }
        Ok(Ok((footprint(&o), o.rows.first().and_then(xid_of))))
    }

    /// A failure around the client's `COMMIT`: roll back (hidden), report `err`.
    async fn abort_commit(&mut self, g: &Group, err: Message) -> std::io::Result<()> {
        let o = self
            .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
            .await?;
        self.on_status(o.status);
        self.refuse(g, err).await
    }

    /// Seal, register, wait for the release and forward a client `COMMIT` (nothing owed). With a
    /// first-touch omen, the commit registers only the footprint it does not cover and waits for
    /// both releases.
    async fn commit(&mut self, g: &Group, execs: &[Class]) -> std::io::Result<()> {
        let (mut fp, xid) = match self.seal().await? {
            Ok(x) => x,
            Err(e) => {
                let e = if self.note_own_missing(Some(&e)) {
                    own_missing_error()
                } else {
                    e
                };
                return self.abort_commit(g, e).await;
            }
        };
        if self.txn_coarse {
            fp.push(Token::all());
        }
        let early = self.early_reg.take();
        if let Some((_, efp)) = &early {
            fp.retain(|x| !efp.contains(x));
        }
        let early = early.map(|(r, _)| r);
        let reg = match self.coarse_reg.take() {
            Some(r) => Some(r),
            None if fp.is_empty() => None,
            None => match self.register(fp, self.owner(), xid).await {
                Ok(r) => Some(r),
                Err(e) => {
                    if let Some(r) = early {
                        self.resolve(r);
                    }
                    let err =
                        error_message("ERROR", "57P03", &format!("pressagio: register: {e:?}"));
                    return self.abort_commit(g, err).await;
                }
            },
        };
        let regs: Vec<Reg> = early.into_iter().chain(reg).collect();
        if regs.is_empty() {
            self.gate.counters.inc("commit_direct");
        } else {
            self.gate.counters.inc("commit_registered");
            for r in &regs {
                if self.gate.await_release(*r).await.is_err() {
                    for r in &regs {
                        self.resolve(*r);
                    }
                    let err = error_message("ERROR", "40001", "pressagio: release not granted");
                    return self.abort_commit(g, err).await;
                }
            }
        }
        if !g.ends_with_ready() {
            self.seg_regs.extend(regs);
            return self.send_group(g, execs).await;
        }
        g.push_to(&mut self.up_w);
        let r = async {
            flush_reading(&mut self.up_w, &mut self.up_r).await?;
            self.relay(Mode::Forward {
                hold_z: false,
                record: false,
            })
            .await
        }
        .await;
        match r {
            Ok(o) => {
                for r in regs {
                    self.resolve(r);
                }
                self.on_status(o.status);
                Ok(())
            }
            Err(e) => {
                for r in regs {
                    self.resolve_when_gone(r);
                }
                Err(e)
            }
        }
    }

    /// An autocommit write. `BEGIN` (and the arm) went in front of the client's first group (a
    /// pipeline segment, or the whole group); with the client's `Sync`, the seal goes in the
    /// same flight. Then register, wait for the release, and `COMMIT` (hidden).
    async fn wrapped(&mut self, g: &Group, execs: &[Class], fresh: bool) -> std::io::Result<()> {
        if !g.ends_with_ready() {
            self.gate.counters.inc("wrapped_segments");
            return self.send_group(g, execs).await;
        }
        // From the first segment of a pipelined write, which ran its statements already.
        let t_start = self.wrap_started.take().unwrap_or_else(|| self.gate.now());
        // A write the Gate can predict: its predicted footprint is registered while the
        // statement runs (the registration and the flight proceed together).
        let shape = if fresh && self.gate.cfg.predict {
            self.predictable(g)
        } else {
            None
        };
        let predicted = shape.as_ref().and_then(|(st, vals, fmts)| {
            self.gate
                .predictor
                .predict(st, &predict::params(vals, fmts))
        });
        let announce = {
            let gate = self.gate.clone();
            let owner = self.owner();
            let view = self.view.clone();
            let held = self.held_lanes.clone();
            let p = predicted.clone();
            async move {
                let p = p?;
                Some(if gate.lanes.get().is_some() {
                    match view {
                        Some(v) => gate.register_quorum(p, owner, None, &held, &v).await,
                        None => Err(pressagio_core::sequencer::SeqError::LeaseExpired),
                    }
                } else {
                    gate.register(p, owner, None).await
                })
            }
        };
        let seal = self.hidden_sync(&[SEAL_SQL]);
        let run = async {
            g.push_to(&mut self.up_w);
            self.push_up(&seal);
            flush_reading(&mut self.up_w, &mut self.up_r).await?;
            self.drain().await?;
            // An error reported while draining (the client's or our BEGIN's) already reached
            // the client.
            let failed_before = self.seg_error;
            let o = self
                .relay(Mode::Forward {
                    hold_z: true,
                    record: false,
                })
                .await?;
            let s = self.relay(Mode::Capture).await?;
            Ok::<_, std::io::Error>((failed_before, o, s))
        };
        let (announced, ran) = tokio::join!(announce, run);
        let early = match announced {
            Some(Ok(r)) => {
                self.live_regs.push(r);
                Some(r)
            }
            Some(Err(_)) => {
                self.gate.counters.inc("predict_skipped");
                None
            }
            None => None,
        };
        let (failed_before, o, s) = ran?;
        if o.status == b'I' {
            // The client's group ended the transaction: nothing of it can have committed
            // without passing here (transaction statements are refused), but report loudly.
            self.gate.counters.inc("unexpected_commit");
            eprintln!("pressagio-gate: wrapped group left the transaction");
            if let Some(r) = early {
                self.resolve_when_gone(r);
            }
            self.client.push(&ready(o.status));
            self.client.flush().await?;
            self.on_status(o.status);
            return Ok(());
        }
        if failed_before || o.error.is_some() || o.status == b'E' || s.error.is_some() {
            let missing = self.note_own_missing(s.error.as_ref());
            let r = self
                .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
                .await?;
            if let Some(e) = early {
                self.resolve(e);
            }
            if !failed_before
                && o.error.is_none()
                && let Some(e) = s.error
            {
                self.client
                    .push(&if missing { own_missing_error() } else { e });
            }
            self.client.push(&ready(r.status));
            self.client.flush().await?;
            self.on_status(r.status);
            return Ok(());
        }
        let t_sealed = self.gate.now();
        let mut fp = footprint(&s);
        let xid = s.rows.first().and_then(xid_of);
        if let Some((st, vals, fmts)) = &shape {
            let judged = early.and(predicted.as_deref());
            let outcome =
                self.gate
                    .predictor
                    .observe(st, &predict::params(vals, fmts), judged, &fp);
            match outcome {
                Some(predict::Outcome::Covered) => self.gate.counters.inc("predict_covered"),
                Some(predict::Outcome::Partial) => self.gate.counters.inc("predict_partial"),
                Some(predict::Outcome::Missed) => self.gate.counters.inc("predict_missed"),
                None => {}
            }
        }
        if early.is_some()
            && let Some(p) = &predicted
        {
            // The predicted omen covers its tokens; register what it does not. A footprint
            // with nothing left needs no other omen, and an empty one (nothing tracked was
            // written) needs no wait at all.
            if fp.is_empty() {
                self.gate.counters.inc("commit_direct");
                return self
                    .commit_wrapped(Vec::new(), early, t_start, t_sealed)
                    .await;
            }
            fp.retain(|t| !p.contains(t));
        }
        let reg = if fp.is_empty() {
            if early.is_none() {
                self.gate.counters.inc("commit_direct");
            }
            None
        } else {
            match self.register(fp, self.owner(), xid).await {
                Ok(r) => Some(r),
                Err(e) => {
                    let r = self
                        .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
                        .await?;
                    if let Some(e) = early {
                        self.resolve(e);
                    }
                    self.client.push(&error_message(
                        "ERROR",
                        "57P03",
                        &format!("pressagio: register: {e:?}"),
                    ));
                    self.client.push(&ready(r.status));
                    self.client.flush().await?;
                    self.on_status(r.status);
                    return Ok(());
                }
            }
        };
        let regs: Vec<Reg> = early.into_iter().chain(reg).collect();
        if !regs.is_empty() {
            self.gate.counters.inc("commit_registered");
        }
        for r in &regs {
            if self.gate.await_release(*r).await.is_err() {
                let o = self
                    .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
                    .await?;
                for r in &regs {
                    self.resolve(*r);
                }
                self.client.push(&error_message(
                    "ERROR",
                    "40001",
                    "pressagio: release not granted",
                ));
                self.client.push(&ready(o.status));
                self.client.flush().await?;
                self.on_status(o.status);
                return Ok(());
            }
        }
        self.commit_wrapped(regs, None, t_start, t_sealed).await
    }

    /// The `COMMIT` of an autocommit write, once every omen in `regs` is released; `idle` is an
    /// omen that needs no release (its transaction wrote nothing tracked). All are resolved
    /// after the commit.
    async fn commit_wrapped(
        &mut self,
        regs: Vec<Reg>,
        idle: Option<Reg>,
        t_start: u64,
        t_sealed: u64,
    ) -> std::io::Result<()> {
        let regs: Vec<Reg> = regs.into_iter().chain(idle).collect();
        let t_released = self.gate.now();
        let c = self
            .flight(&self.hidden_sync(&[COMMIT_SQL]), Mode::Hide)
            .await;
        match c {
            Ok(c) if c.status == b'E' => {
                // The `COMMIT` did not run (its statement was dropped during the seal): the
                // transaction is still open and failed.
                let missing = self.note_own_missing(c.error.as_ref());
                let r = self
                    .flight(&self.hidden_sync(&[ROLLBACK_SQL]), Mode::Hide)
                    .await?;
                for r in regs {
                    self.resolve(r);
                }
                if missing {
                    self.client.push(&own_missing_error());
                } else if let Some(e) = c.error {
                    self.client.push(&e);
                }
                self.client.push(&ready(r.status));
                self.client.flush().await?;
                self.on_status(r.status);
                Ok(())
            }
            Ok(c) => {
                for r in regs {
                    self.resolve(r);
                }
                let t_end = self.gate.now();
                let n = &self.gate.counters;
                n.add("wrapped_execute_ns", t_sealed.saturating_sub(t_start));
                n.add("wrapped_register_ns", t_released.saturating_sub(t_sealed));
                n.add("wrapped_commit_ns", t_end.saturating_sub(t_released));
                n.add("wrapped_total_ns", t_end.saturating_sub(t_start));
                n.inc("wrapped_timed");
                if let Some(e) = c.error {
                    self.client.push(&e);
                }
                self.client.push(&ready(c.status));
                self.client.flush().await?;
                self.on_status(c.status);
                Ok(())
            }
            Err(e) => {
                for r in regs {
                    self.resolve_when_gone(r);
                }
                Err(e)
            }
        }
    }

    /// The statement and parameters of a group that runs one prepared statement once (one
    /// `Bind`, one `Execute`), if the Gate knows the statement.
    fn predictable(&self, g: &Group) -> Option<Predictable> {
        let Group::Extended { msgs, .. } = g else {
            return None;
        };
        let mut bind = None;
        let mut executes = 0;
        for m in msgs {
            match m.tag {
                b'B' => {
                    if bind.is_some() {
                        return None;
                    }
                    bind = Some(m);
                }
                b'E' => executes += 1,
                _ => {}
            }
        }
        if executes != 1 {
            return None;
        }
        let Ok(Frontend::Bind {
            statement,
            params,
            param_formats,
            ..
        }) = Frontend::decode(bind?)
        else {
            return None;
        };
        let st = self.stmts.get(&statement)?.predict.clone();
        Some((st, params, param_formats))
    }

    /// The connection broke around a `COMMIT`; resolve only once the backend is gone.
    fn resolve_when_gone(&mut self, r: Reg) {
        self.live_regs
            .retain(|x| x.id != r.id || x.epoch != r.epoch);
        self.gate.counters.inc("resolved_by_backend_gone");
        let gate = self.gate.clone();
        let control = self.control.clone();
        let b = self.backend;
        tokio::spawn(async move {
            crate::control::wait_backend_gone(&control, b).await;
            gate.resolve(r);
        });
    }

    fn finish(&mut self) {
        // Every registration still live (the coarse one, those of a pipeline segment, and
        // any abandoned by a client that went away).
        self.coarse_reg = None;
        self.seg_regs.clear();
        for r in std::mem::take(&mut self.live_regs) {
            self.resolve_when_gone(r);
        }
    }
}

/// A predictable write: its statement, its parameters and their format codes.
type Predictable = (Arc<predict::Statement>, Vec<Option<Bytes>>, Vec<i16>);

/// The transaction id (second column of the seal), `None` while none is assigned.
fn xid_of(row: &Bytes) -> Option<u64> {
    pressagio_proxy::columns_text(row)
        .get(1)
        .cloned()
        .flatten()
        .and_then(|s| s.parse().ok())
}

/// The footprint read by the seal; malformed or missing: `{ALL}` (fail closed).
fn footprint(o: &Outcome) -> Vec<Token> {
    o.rows
        .first()
        .and_then(pressagio_proxy::first_column_text)
        .and_then(|s| Token::parse_footprint(&s))
        .unwrap_or_else(|| vec![Token::all()])
}

#[cfg(test)]
mod tests {
    use super::names_pressagio;

    /// Every spelling PostgreSQL accepts for a `pressagio.*` setting is refused at startup.
    #[test]
    fn startup_parameters_naming_pressagio() {
        for s in [
            "pressagio.full_1",
            "-c pressagio.full_1=1",
            "-c PRESSAGIO.full_1=1",
            "--Pressagio.fp=",
            r"-c pr\essagio.full_1=1",
            r"-c PR\ESSAGIO.armed=on",
        ] {
            assert!(names_pressagio(s), "{s}");
        }
        for s in [
            "-c search_path=app",
            "application_name",
            "psql",
            "-c work_mem=64MB",
        ] {
            assert!(!names_pressagio(s), "{s}");
        }
    }
}
