//! A named prepared statement, described only at its first execution and then executed with
//! `Bind`/`Execute` alone and binary result formats (pgjdbc past `prepareThreshold`), fills
//! and hits like any other read, also when that first execution was answered from the cache.
//! Needs a PostgreSQL with `sql/install.sql`:
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset), and the `pressagio-gate` binary next to `pressagio-edge` (built by
//! `cargo test --workspace`; skipped otherwise).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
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

/// One counter of the Edge's metrics endpoint.
fn metric(port: u16, name: &str) -> u64 {
    let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) else {
        return 0;
    };
    let _ = s.write_all(b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n");
    let mut body = String::new();
    let _ = s.read_to_string(&mut body);
    body.lines()
        .find_map(|l| l.strip_prefix(&format!("pressagio_edge_{name} ")))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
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

    /// Send one group and read its reply up to `ReadyForQuery`; an error fails the test.
    fn group(&mut self, buf: &[u8]) -> Reply {
        self.send(buf);
        let mut r = Reply::default();
        loop {
            let (tag, body) = self.message();
            match tag {
                b'T' => r.row_descriptions += 1,
                b'D' => r.rows.push(body),
                b'E' => panic!("server error: {}", String::from_utf8_lossy(&body)),
                b'Z' => return r,
                _ => {}
            }
        }
    }

    fn simple(&mut self, sql: &str) {
        let mut buf = BytesMut::new();
        frontend::query(sql, &mut buf).unwrap();
        self.group(&buf);
    }
}

const SQL: &str = "SELECT * FROM prs_test_named WHERE ycsb_key = $1";
const STMT: &str = "S_1";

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

#[test]
fn named_statement_described_once_fills_and_hits() {
    let Ok(pg) = std::env::var("PRESSAGIO_TEST_PG") else {
        eprintln!("PRESSAGIO_TEST_PG not set: skipped");
        return;
    };
    let edge_bin = Path::new(env!("CARGO_BIN_EXE_pressagio-edge"));
    let gate_bin = edge_bin.with_file_name("pressagio-gate");
    if !gate_bin.exists() {
        eprintln!("{} not built: skipped", gate_bin.display());
        return;
    }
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
    let _gate = Kill(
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
    // DDL and tracked writes only go through the Gate (YCSB's usertable, smaller).
    let mut admin = Wire::connect(gp, &user, &password, &db);
    admin.simple(
        "DROP TABLE IF EXISTS prs_test_named; \
         CREATE TABLE prs_test_named (ycsb_key int PRIMARY KEY, field1 varchar(100), field2 text); \
         INSERT INTO prs_test_named SELECT g, md5(g::text), 'v-' || g FROM generate_series(1, 200) g; \
         SELECT pressagio.track('prs_test_named')",
    );
    let _edge = Kill(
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
    let mut tries = 0;
    while metric(emp, "subscribed") != 1 {
        tries += 1;
        assert!(tries < 200, "the Edge never subscribed");
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut direct = Wire::connect(port, &user, &password, &db);
    let mut direct_first = true;
    let mut expected = |key: i32| {
        let r = direct.group(&execution(direct_first, key));
        direct_first = false;
        assert_eq!(r.rows.len(), 1, "key {key}");
        r.rows
    };

    // Another session fills the entry of the first execution.
    let mut warm = Wire::connect(ep, &user, &password, &db);
    let r = warm.group(&execution(true, 1));
    assert_eq!(r.row_descriptions, 1);
    assert_eq!(r.rows, expected(1));

    // The session under test: its first execution (Parse + Bind + Describe + Execute) is
    // answered from the cache, so the server never describes its statement.
    let (mut client, rows) = first_execution_hit(ep, emp, &user, &password, &db);
    assert_eq!(rows, expected(1));

    // Later executions bind and execute only: every miss fills.
    let fills = metric(emp, "fills");
    let keys = 2..=60;
    for key in keys.clone() {
        let r = client.group(&execution(false, key));
        assert_eq!(r.row_descriptions, 0);
        assert_eq!(r.rows, expected(key), "key {key}");
    }
    assert_eq!(
        metric(emp, "fill_rejected"),
        0,
        "a named read was not cached"
    );
    assert_eq!(metric(emp, "not_cacheable"), 0);
    assert_eq!(
        metric(emp, "fills") - fills,
        keys.clone().count() as u64,
        "every miss fills"
    );

    // And are then served from the cache (they may wait for the stream first).
    for key in keys {
        let hits = metric(emp, "hits");
        let mut tries = 0;
        loop {
            assert_eq!(
                client.group(&execution(false, key)).rows,
                expected(key),
                "key {key}"
            );
            if metric(emp, "hits") > hits {
                break;
            }
            tries += 1;
            assert!(tries < 500, "never served from the cache: key {key}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(metric(emp, "fill_rejected"), 0);

    // A write through the Gate is seen by the next read through the Edge.
    admin.simple("UPDATE prs_test_named SET field2 = 'changed' WHERE ycsb_key = 7");
    let r = client.group(&execution(false, 7));
    assert_eq!(r.rows, expected(7));
    assert!(
        r.rows[0].windows(7).any(|w| w == b"changed"),
        "the write is not seen"
    );

    // A description taken from an entry describes the statement only under that entry's
    // catalog: after a column changes type, the statement the Edge re-creates on the server
    // is described by nothing it holds, and its answer is not cached. (Until the Edge sees the
    // new catalog a fill may still be stored under the old one; the DDL touched every token
    // after its ticket, so it is never served.)
    let (mut late, _) = first_execution_hit(ep, emp, &user, &password, &db);
    admin.simple("ALTER TABLE prs_test_named ALTER COLUMN field2 TYPE float8 USING ycsb_key * 1.5");
    let (unknown, hits) = (
        metric(emp, "fill_rejected_types_unknown"),
        metric(emp, "hits"),
    );
    let mut tries = 0;
    while metric(emp, "fill_rejected_types_unknown") == unknown {
        assert_eq!(late.group(&execution(false, 3)).rows.len(), 1);
        tries += 1;
        assert!(
            tries < 500,
            "a fill used the description of another catalog"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let fills = metric(emp, "fills");
    for _ in 0..3 {
        assert_eq!(late.group(&execution(false, 3)).rows.len(), 1);
    }
    assert_eq!(
        metric(emp, "fills"),
        fills,
        "cached under an unknown row type"
    );
    assert_eq!(
        metric(emp, "hits"),
        hits,
        "served under an unknown row type"
    );

    admin.simple("DROP TABLE prs_test_named");
}

/// A new session whose first execution of key 1 is answered from the cache, and its rows.
fn first_execution_hit(
    ep: u16,
    emp: u16,
    user: &str,
    password: &str,
    db: &str,
) -> (Wire, Vec<Vec<u8>>) {
    let mut tries = 0;
    loop {
        let hits = metric(emp, "hits");
        let mut c = Wire::connect(ep, user, password, db);
        let r = c.group(&execution(true, 1));
        assert_eq!(r.row_descriptions, 1);
        assert_eq!(r.rows.len(), 1);
        if metric(emp, "hits") > hits {
            return (c, r.rows);
        }
        tries += 1;
        assert!(tries < 500, "the first execution was never a hit");
        std::thread::sleep(Duration::from_millis(5));
    }
}
