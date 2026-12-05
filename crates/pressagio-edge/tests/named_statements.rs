//! Named prepared statements and other extended-protocol sequences through the Edge, as drivers
//! send them, compared with PostgreSQL directly:
//! - a named statement, described only at its first execution and then executed with
//!   `Bind`/`Execute` alone and binary result formats (pgjdbc past `prepareThreshold`), fills and
//!   hits like any other read, also when that first execution was answered from the cache;
//! - after a selected column changes type, executing a statement prepared before fails as on
//!   PostgreSQL ("cached plan must not change result type"), also when the Edge re-creates it on
//!   the server or holds an entry with the new type, and works again once re-prepared;
//! - a lone `Sync` is answered by the Edge when nothing of the session is on the server, and
//!   goes to the server otherwise.
//!
//! Needs a PostgreSQL with `sql/install.sql`:
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset), and the `pressagio-gate` binary next to `pressagio-edge` (built by
//! `cargo test --workspace`; skipped otherwise).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use bytes::BytesMut;
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256};
use postgres_protocol::message::frontend;

struct Kill(Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The tests of this file share one database, and a database has one Gate at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn param(url: &str, key: &str) -> Option<String> {
    url.split_whitespace()
        .find_map(|kv| kv.strip_prefix(&format!("{key}=")).map(str::to_string))
}

/// One counter of a metrics endpoint (`prefix`: `pressagio_edge` or `pressagio_gate`).
fn counter(port: u16, prefix: &str, name: &str) -> u64 {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) else {
        return 0;
    };
    let _ = s.write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n");
    let mut body = String::new();
    let _ = s.read_to_string(&mut body);
    body.lines()
        .find_map(|l| l.strip_prefix(&format!("{prefix}_{name} ")))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

/// One counter of the Edge's metrics endpoint.
fn metric(port: u16, name: &str) -> u64 {
    counter(port, "pressagio_edge", name)
}

/// Wait until fills through the Edge become entries, and keep doing so while no DDL runs: the
/// Gate's class map was loaded at its current catalog (a table the setup tracked is in it, and
/// no load is pending that would install a new map with a catalog bump, failing the catalog
/// check of the fills in flight), the Edge holds that catalog, and its `applied_through` has
/// reached its floor (it takes fill tickets).
fn wait_fillable(gate_metrics: u16, edge_metrics: u16) {
    let gate = |name| counter(gate_metrics, "pressagio_gate", name);
    let mut tries = 0;
    loop {
        let catalog = gate("catalog");
        if gate("class_map_current") == 1
            && metric(edge_metrics, "catalog") == catalog
            && metric(edge_metrics, "applied_through") >= metric(edge_metrics, "floor")
            && gate("catalog") == catalog
        {
            return;
        }
        tries += 1;
        assert!(tries < 1000, "the Edge never became able to fill");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A frontend speaking the wire protocol message by message, as a driver does.
struct Wire {
    s: TcpStream,
}

/// What a group's reply held.
#[derive(Debug, Default)]
struct Reply {
    row_descriptions: usize,
    rows: Vec<Vec<u8>>,
}

/// Every message of a reply: tag and body.
type Messages = Vec<(u8, Vec<u8>)>;

impl Wire {
    fn connect(port: u16, user: &str, password: &str, db: &str) -> Wire {
        let mut tries = 0;
        let s = loop {
            match TcpStream::connect(("127.0.0.1", port)) {
                Ok(s) => break s,
                Err(e) => {
                    tries += 1;
                    assert!(tries < 200, "cannot connect to port {port}: {e}");
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        };
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let mut w = Wire { s };
        let mut buf = BytesMut::new();
        frontend::startup_message([("user", user), ("database", db)], &mut buf).unwrap();
        w.send(&buf);
        let mut scram: Option<ScramSha256> = None;
        loop {
            let (tag, body) = w.message();
            match tag {
                b'R' => {
                    let code = i32::from_be_bytes(body[..4].try_into().unwrap());
                    let data = &body[4..];
                    let mut out = BytesMut::new();
                    match code {
                        0 => continue,
                        3 => frontend::password_message(password.as_bytes(), &mut out).unwrap(),
                        10 => {
                            let s = ScramSha256::new(
                                password.as_bytes(),
                                ChannelBinding::unsupported(),
                            );
                            frontend::sasl_initial_response("SCRAM-SHA-256", s.message(), &mut out)
                                .unwrap();
                            scram = Some(s);
                        }
                        11 => {
                            let s = scram.as_mut().expect("SASL continue without SASL");
                            s.update(data).unwrap();
                            frontend::sasl_response(s.message(), &mut out).unwrap();
                        }
                        12 => {
                            scram.as_mut().unwrap().finish(data).unwrap();
                            continue;
                        }
                        other => panic!("authentication method {other} not supported"),
                    }
                    w.send(&out);
                }
                b'E' => panic!("startup failed: {}", String::from_utf8_lossy(&body)),
                b'Z' => return w,
                _ => {}
            }
        }
    }

    fn send(&mut self, b: &[u8]) {
        self.s.write_all(b).unwrap();
    }

    fn message(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.s.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes(head[1..].try_into().unwrap()) as usize;
        let mut body = vec![0u8; len - 4];
        self.s.read_exact(&mut body).unwrap();
        (head[0], body)
    }

    /// Send `buf` and read the reply up to the first message whose tag is in `last`.
    fn until(&mut self, buf: &[u8], last: &[u8]) -> Messages {
        self.send(buf);
        let mut out = Vec::new();
        loop {
            let (tag, body) = self.message();
            out.push((tag, body));
            if last.contains(&tag) {
                return out;
            }
        }
    }

    /// Send one group and return its whole reply, up to and including `ReadyForQuery`.
    fn exchange(&mut self, buf: &[u8]) -> Messages {
        self.until(buf, b"Z")
    }

    /// Send one group and read its reply up to `ReadyForQuery`; an error fails the test.
    fn group(&mut self, buf: &[u8]) -> Reply {
        let mut r = Reply::default();
        for (tag, body) in self.exchange(buf) {
            match tag {
                b'T' => r.row_descriptions += 1,
                b'D' => r.rows.push(body),
                b'E' => panic!("server error: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
        r
    }

    fn simple(&mut self, sql: &str) {
        self.group(&simple_query(sql));
    }
}

fn simple_query(sql: &str) -> BytesMut {
    let mut buf = BytesMut::new();
    frontend::query(sql, &mut buf).unwrap();
    buf
}

fn sync() -> BytesMut {
    let mut buf = BytesMut::new();
    frontend::sync(&mut buf);
    buf
}

/// The tags of a reply, in order.
fn tags(reply: &Messages) -> String {
    reply.iter().map(|(t, _)| *t as char).collect()
}

/// The transaction status of a reply's `ReadyForQuery`.
fn status(reply: &Messages) -> u8 {
    let (tag, body) = reply.last().expect("a reply");
    assert_eq!(*tag, b'Z');
    body[0]
}

/// The fields of a reply's `ErrorResponse` a client may look at (all but the source line).
fn error_of(reply: &Messages) -> Option<BTreeMap<char, String>> {
    let (_, body) = reply.iter().find(|(t, _)| *t == b'E')?;
    let mut out = BTreeMap::new();
    let mut at = 0;
    while at < body.len() && body[at] != 0 {
        let end = at + 1 + body[at + 1..].iter().position(|&b| b == 0)?;
        if body[at] != b'L' {
            out.insert(
                body[at] as char,
                String::from_utf8_lossy(&body[at + 1..end]).into_owned(),
            );
        }
        at = end + 1;
    }
    Some(out)
}

const TABLE: &str = "prs_test_named";
const SQL: &str = "SELECT * FROM prs_test_named WHERE ycsb_key = $1";
const STMT: &str = "S_1";
const SETUP: &str = "DROP TABLE IF EXISTS prs_test_named; \
     CREATE TABLE prs_test_named (ycsb_key int PRIMARY KEY, field1 varchar(100), field2 text); \
     INSERT INTO prs_test_named SELECT g, md5(g::text), 'v-' || g FROM generate_series(1, 200) g; \
     SELECT pressagio.track('prs_test_named')";

/// One execution of the named statement as pgjdbc sends it: the first one parses and
/// describes the portal, the later ones only bind and execute. Binary `int4` parameter;
/// binary `int4` result and text `varchar`/`text` results (per-column format codes).
fn execution(first: bool, key: i32) -> BytesMut {
    let mut buf = BytesMut::new();
    if first {
        frontend::parse(STMT, SQL, [23], &mut buf).unwrap();
    }
    frontend::bind(
        "",
        STMT,
        [1],
        [key],
        |k, out| {
            out.extend_from_slice(&k.to_be_bytes());
            Ok(postgres_protocol::IsNull::No)
        },
        [1, 0, 0],
        &mut buf,
    )
    .map_err(|_| "bind")
    .unwrap();
    if first {
        frontend::describe(b'P', "", &mut buf).unwrap();
    }
    frontend::execute("", 0, &mut buf).unwrap();
    frontend::sync(&mut buf);
    buf
}

/// PostgreSQL (directly), a Gate in front of it and an Edge in front of the Gate.
struct Stack {
    // Dropped in this order: the Edge, the Gate, then the next test may start.
    _edge: Kill,
    _gate: Kill,
    _serial: MutexGuard<'static, ()>,
    pg_port: u16,
    gate_port: u16,
    gate_metrics: u16,
    edge_port: u16,
    edge_metrics: u16,
    user: String,
    password: String,
    db: String,
}

impl Stack {
    /// Start the Gate, run `setup` through it (DDL and tracked writes only go through the
    /// Gate), then the Edge, and wait until it can fill. `None`: skipped.
    fn start(setup: &str) -> Option<Stack> {
        let Ok(pg) = std::env::var("PRESSAGIO_TEST_PG") else {
            eprintln!("PRESSAGIO_TEST_PG not set: skipped");
            return None;
        };
        let edge_bin = Path::new(env!("CARGO_BIN_EXE_pressagio-edge"));
        let gate_bin = edge_bin.with_file_name("pressagio-gate");
        if !gate_bin.exists() {
            eprintln!("{} not built: skipped", gate_bin.display());
            return None;
        }
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let host = param(&pg, "host").unwrap_or("127.0.0.1".into());
        let port: u16 = param(&pg, "port").unwrap_or("5432".into()).parse().unwrap();
        let user = param(&pg, "user").unwrap_or("postgres".into());
        let password = param(&pg, "password").unwrap_or_default();
        let db = param(&pg, "dbname").unwrap_or(user.clone());
        let (gp, sp, gmp, ep, emp) = (
            free_port(),
            free_port(),
            free_port(),
            free_port(),
            free_port(),
        );
        let gate = Kill(
            Command::new(&gate_bin)
                .env("PRESSAGIO_UPSTREAM", format!("{host}:{port}"))
                .env("PRESSAGIO_CONTROL_URL", &pg)
                .env("PRESSAGIO_GATE_LISTEN", format!("127.0.0.1:{gp}"))
                .env("PRESSAGIO_STREAM_LISTEN", format!("127.0.0.1:{sp}"))
                .env("PRESSAGIO_GATE_METRICS", format!("127.0.0.1:{gmp}"))
                .env("PRESSAGIO_LEASE_MS", "200")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("gate binary"),
        );
        Wire::connect(gp, &user, &password, &db).simple(setup);
        let edge = Kill(
            Command::new(edge_bin)
                .env("PRESSAGIO_GATE", format!("127.0.0.1:{gp}"))
                .env("PRESSAGIO_STREAM", format!("127.0.0.1:{sp}"))
                .env("PRESSAGIO_EDGE_LISTEN", format!("127.0.0.1:{ep}"))
                .env("PRESSAGIO_EDGE_METRICS", format!("127.0.0.1:{emp}"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("edge binary"),
        );
        wait_fillable(gmp, emp);
        Some(Stack {
            _edge: edge,
            _gate: gate,
            _serial: serial,
            pg_port: port,
            gate_port: gp,
            gate_metrics: gmp,
            edge_port: ep,
            edge_metrics: emp,
            user,
            password,
            db,
        })
    }

    fn direct(&self) -> Wire {
        Wire::connect(self.pg_port, &self.user, &self.password, &self.db)
    }

    fn gate(&self) -> Wire {
        Wire::connect(self.gate_port, &self.user, &self.password, &self.db)
    }

    fn edge(&self) -> Wire {
        Wire::connect(self.edge_port, &self.user, &self.password, &self.db)
    }

    fn metric(&self, name: &str) -> u64 {
        metric(self.edge_metrics, name)
    }

    /// The Edge's fill rejections, by reason.
    fn rejections(&self) -> String {
        const REASONS: &[&str] = &[
            "no_ticket",
            "catalog",
            "error",
            "reply",
            "types",
            "types_unknown",
            "too_large",
            "classes",
            "ticket_stale",
        ];
        REASONS
            .iter()
            .map(|r| format!("{r}={} ", self.metric(&format!("fill_rejected_{r}"))))
            .collect()
    }

    /// A new session through the Edge whose first execution of key 1 is answered from the
    /// cache, and its rows.
    fn first_execution_hit(&self) -> (Wire, Vec<Vec<u8>>) {
        let mut tries = 0;
        loop {
            let hits = self.metric("hits");
            let mut c = self.edge();
            let r = c.group(&execution(true, 1));
            assert_eq!(r.row_descriptions, 1);
            assert_eq!(r.rows.len(), 1);
            if self.metric("hits") > hits {
                return (c, r.rows);
            }
            tries += 1;
            assert!(tries < 500, "the first execution was never a hit");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[test]
fn named_statement_described_once_fills_and_hits() {
    let Some(stack) = Stack::start(SETUP) else {
        return;
    };
    let mut admin = stack.gate();
    let mut direct = stack.direct();
    let mut direct_first = true;
    let mut expected = |key: i32| {
        let r = direct.group(&execution(direct_first, key));
        direct_first = false;
        assert_eq!(r.rows.len(), 1, "key {key}");
        r.rows
    };

    // Another session fills the entry of the first execution.
    let mut warm = stack.edge();
    let r = warm.group(&execution(true, 1));
    assert_eq!(r.row_descriptions, 1);
    assert_eq!(r.rows, expected(1));

    // The session under test: its first execution (Parse + Bind + Describe + Execute) is
    // answered from the cache, so the server never describes its statement.
    let (mut client, rows) = stack.first_execution_hit();
    assert_eq!(rows, expected(1));

    // Later executions bind and execute only: every miss fills (the first one re-creates the
    // statement on the server and checks its result type first).
    let fills = stack.metric("fills");
    let keys = 2..=60;
    for key in keys.clone() {
        let r = client.group(&execution(false, key));
        assert_eq!(r.row_descriptions, 0);
        assert_eq!(r.rows, expected(key), "key {key}");
    }
    assert_eq!(
        stack.metric("fill_rejected"),
        0,
        "a named read was not cached: {}",
        stack.rejections()
    );
    assert_eq!(stack.metric("not_cacheable"), 0);
    assert_eq!(
        stack.metric("fills") - fills,
        keys.clone().count() as u64,
        "every miss fills"
    );
    assert_eq!(stack.metric("result_type_checks"), 1);
    assert_eq!(stack.metric("result_type_changed"), 0);

    // And are then served from the cache (they may wait for the stream first).
    for key in keys {
        let hits = stack.metric("hits");
        let mut tries = 0;
        loop {
            assert_eq!(
                client.group(&execution(false, key)).rows,
                expected(key),
                "key {key}"
            );
            if stack.metric("hits") > hits {
                break;
            }
            tries += 1;
            assert!(tries < 500, "never served from the cache: key {key}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(stack.metric("fill_rejected"), 0, "{}", stack.rejections());

    // A write through the Gate is seen by the next read through the Edge.
    admin.simple("UPDATE prs_test_named SET field2 = 'changed' WHERE ycsb_key = 7");
    let r = client.group(&execution(false, 7));
    assert_eq!(r.rows, expected(7));
    assert!(
        r.rows[0].windows(7).any(|w| w == b"changed"),
        "the write is not seen"
    );

    admin.simple(&format!("DROP TABLE {TABLE}"));
}

#[test]
fn statement_prepared_before_a_result_type_change_fails_as_on_postgres() {
    let Some(stack) = Stack::start(SETUP) else {
        return;
    };
    let mut admin = stack.gate();
    // Every session prepares its statement before the change.
    let mut direct = stack.direct();
    assert_eq!(direct.group(&execution(true, 1)).rows.len(), 1);
    let mut warm = stack.edge();
    assert_eq!(warm.group(&execution(true, 1)).rows.len(), 1);
    // Prepared while answered from the cache: the server never saw it.
    let (mut cached, _) = stack.first_execution_hit();
    // Prepared on a miss: the server holds it.
    let mut held = stack.edge();
    assert_eq!(held.group(&execution(true, 150)).rows.len(), 1);

    admin.simple(&format!(
        "ALTER TABLE {TABLE} ALTER COLUMN field2 TYPE bigint USING ycsb_key * 3"
    ));

    // PostgreSQL fails every execution of the statement, and keeps the session usable.
    let expected = error_of(&direct.exchange(&execution(false, 3))).expect("PostgreSQL fails");
    assert_eq!(expected[&'C'], "0A000");
    assert_eq!(expected[&'M'], "cached plan must not change result type");
    assert_eq!(expected[&'R'], "RevalidateCachedQuery");

    // The statement the Edge re-creates on the server: the same error, at every execution,
    // and nothing cached or served.
    let (fills, hits) = (stack.metric("fills"), stack.metric("hits"));
    for _ in 0..3 {
        for (who, w) in [("direct", &mut direct), ("edge", &mut cached)] {
            let r = w.exchange(&execution(false, 3));
            assert_eq!(tags(&r), "EZ", "{who}");
            assert_eq!(status(&r), b'I', "{who}");
            assert_eq!(error_of(&r).as_ref(), Some(&expected), "{who}");
        }
    }
    assert_eq!(stack.metric("fills"), fills, "an answer was cached");
    assert_eq!(stack.metric("hits"), hits, "an answer was served");
    assert!(stack.metric("result_type_changed") >= 3);

    // Inside a transaction (on the Edge, a lazy BEGIN; the error comes from the Edge's check or
    // from the server, outside any transaction): the transaction fails as on PostgreSQL.
    for (who, w) in [
        ("direct", &mut direct),
        ("edge", &mut cached),
        ("edge, held by the server", &mut held),
    ] {
        w.simple("BEGIN");
        let r = w.exchange(&execution(false, 3));
        assert_eq!(error_of(&r).as_ref(), Some(&expected), "{who}");
        assert_eq!(status(&r), b'E', "{who}");
        let r = w.exchange(&simple_query("SELECT 1"));
        assert_eq!(error_of(&r).expect("aborted")[&'C'], "25P02", "{who}");
        assert_eq!(status(&r), b'E', "{who}");
        w.simple("ROLLBACK");
    }

    // Describing the statement fails too (after its parameter description).
    let mut describe = BytesMut::new();
    frontend::describe(b'S', STMT, &mut describe).unwrap();
    frontend::sync(&mut describe);
    let d = direct.exchange(&describe);
    let e = cached.exchange(&describe);
    assert_eq!(tags(&e), tags(&d));
    assert_eq!(e.first(), d.first());
    assert_eq!(error_of(&e), error_of(&d));

    // A statement the server holds, while the cache holds the answer with the new type
    // (another session prepared it after the change): not served, the same error. (The Edge
    // may learn the new catalog in more than one step: repeat until the entry `fresh` hits is
    // the one `held` finds.)
    let mut fresh = stack.edge();
    assert_eq!(fresh.group(&execution(true, 5)).rows.len(), 1);
    let mut rounds = 0;
    loop {
        let mut tries = 0;
        loop {
            let before = stack.metric("hits");
            assert_eq!(fresh.group(&execution(false, 5)).rows.len(), 1);
            if stack.metric("hits") > before {
                break;
            }
            tries += 1;
            assert!(tries < 500, "the new answer was never cached");
            std::thread::sleep(Duration::from_millis(5));
        }
        let not_served = stack.metric("miss_result_type");
        for (who, w) in [("direct", &mut direct), ("edge", &mut held)] {
            let r = w.exchange(&execution(false, 5));
            assert_eq!(tags(&r), "EZ", "{who}");
            assert_eq!(error_of(&r).as_ref(), Some(&expected), "{who}");
        }
        if stack.metric("miss_result_type") > not_served {
            break;
        }
        rounds += 1;
        assert!(rounds < 100, "the guard never saw the new answer");
    }

    // Re-prepared, the statement works again, with the new type.
    let mut reprepare = BytesMut::new();
    frontend::close(b'S', STMT, &mut reprepare).unwrap();
    reprepare.extend_from_slice(&execution(true, 3));
    for key in [3, 4, 5] {
        let run = |w: &mut Wire| {
            if key == 3 {
                w.group(&reprepare).rows
            } else {
                w.group(&execution(false, key)).rows
            }
        };
        let want = run(&mut direct);
        assert_eq!(want.len(), 1);
        assert_eq!(run(&mut cached), want, "key {key}");
        assert_eq!(run(&mut held), want, "key {key}");
    }

    admin.simple(&format!("DROP TABLE {TABLE}"));
}

#[test]
fn lone_sync_is_answered_without_the_server_when_nothing_is_pending() {
    let Some(stack) = Stack::start(SETUP) else {
        return;
    };
    let mut admin = stack.gate();
    let mut direct = stack.direct();
    let mut edge = stack.edge();
    let gate_groups = || counter(stack.gate_metrics, "pressagio_gate", "groups");
    let same_status = |direct: &mut Wire, edge: &mut Wire| {
        let d = direct.exchange(&sync());
        let e = edge.exchange(&sync());
        assert_eq!(tags(&e), "Z");
        assert_eq!(e, d);
        status(&e)
    };

    // Idle: answered by the Edge, nothing reaches the Gate.
    let (local, forwarded, groups) = (
        stack.metric("lone_sync_local"),
        stack.metric("forwarded"),
        gate_groups(),
    );
    for _ in 0..3 {
        assert_eq!(same_status(&mut direct, &mut edge), b'I');
    }
    // Inside a lazy BEGIN the status is the transaction's, still without the server.
    direct.simple("BEGIN");
    edge.simple("BEGIN");
    assert_eq!(same_status(&mut direct, &mut edge), b'T');
    direct.simple("ROLLBACK");
    edge.simple("ROLLBACK");
    assert_eq!(stack.metric("lone_sync_local") - local, 4);
    assert_eq!(stack.metric("forwarded"), forwarded);
    assert_eq!(gate_groups(), groups, "a lone Sync reached the Gate");

    // Each case below goes to the server.
    let local = stack.metric("lone_sync_local");
    // A real transaction (opened by a statement the Edge cannot serve).
    for w in [&mut direct, &mut edge] {
        w.simple("BEGIN");
        w.simple("SELECT now()");
    }
    assert_eq!(same_status(&mut direct, &mut edge), b'T');
    // A failed transaction.
    for w in [&mut direct, &mut edge] {
        let r = w.exchange(&simple_query("SELECT 1/0"));
        assert_eq!(error_of(&r).expect("division by zero")[&'C'], "22012");
    }
    assert_eq!(same_status(&mut direct, &mut edge), b'E');
    for w in [&mut direct, &mut edge] {
        w.simple("ROLLBACK");
    }
    // An open pipeline segment, then one whose error the server still has to clear.
    for (sql, last) in [("SELECT 1", b'C'), ("SELECT 1/0", b'E')] {
        let mut segment = BytesMut::new();
        frontend::parse("", sql, [], &mut segment).unwrap();
        frontend::bind(
            "",
            "",
            [],
            [] as [i32; 0],
            |_, _| Ok(postgres_protocol::IsNull::No),
            [],
            &mut segment,
        )
        .map_err(|_| "bind")
        .unwrap();
        frontend::execute("", 0, &mut segment).unwrap();
        frontend::flush(&mut segment);
        let d = direct.until(&segment, &[last]);
        let e = edge.until(&segment, &[last]);
        assert_eq!(tags(&e), tags(&d), "{sql}");
        assert_eq!(same_status(&mut direct, &mut edge), b'I', "{sql}");
    }
    assert_eq!(stack.metric("lone_sync_local"), local);

    admin.simple(&format!("DROP TABLE {TABLE}"));
}
