//! Reads sent with the simple query protocol and literal values (what `psql`, sysbench with
//! `--db-ps-mode=disable` and many drivers send) fill the cache and are then served from it,
//! like prepared statements: statements that differ only in their literals share one `ANALYZE`
//! (their literal shape), `character(n)` results are cacheable, and a write is seen by the next
//! read, including a write of more rows than the capture trigger names. Needs a PostgreSQL with `sql/install.sql`:
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset), and the `pressagio-gate` binary next to `pressagio-edge` (built by
//! `cargo test --workspace`; skipped otherwise).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio_postgres::{NoTls, SimpleQueryMessage};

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

/// The Edge's fill rejections, by reason.
fn rejections(edge_metrics: u16) -> String {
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
        .map(|r| {
            format!(
                "{r}={} ",
                metric(edge_metrics, &format!("fill_rejected_{r}"))
            )
        })
        .collect()
}

/// Wait until fills through the Edge become entries, and keep doing so while no DDL runs: the
/// Gate's class map was loaded at its current catalog (a table the setup tracked is in it, and
/// no load is pending that would install a new map with a catalog bump, failing the catalog
/// check of the fills in flight), the Edge holds that catalog, and its `applied_through` has
/// reached its floor (it takes fill tickets).
async fn wait_fillable(gate_metrics: u16, edge_metrics: u16) {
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The rows of a simple-protocol query, as text.
async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<Vec<Option<String>>> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect())
            }
            _ => None,
        })
        .collect()
}

async fn connect(url: &str) -> tokio_postgres::Client {
    for _ in 0..200 {
        if let Ok((c, conn)) = tokio_postgres::connect(url, NoTls).await {
            tokio::spawn(conn);
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("cannot connect to {url}");
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_protocol_literal_reads_fill_and_hit() {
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
    let port = param(&pg, "port").unwrap_or("5432".into());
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
    let with_port = |p: u16| {
        pg.replace(&format!("port={port}"), &format!("port={p}"))
            .replace(&format!("host={host}"), "host=127.0.0.1")
    };
    // DDL and tracked writes only go through the Gate.
    let admin = connect(&with_port(gp)).await;
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS prs_test_simple; \
             CREATE TABLE prs_test_simple (id int PRIMARY KEY, k int NOT NULL, c char(12) NOT NULL); \
             INSERT INTO prs_test_simple SELECT g, g % 7, 'row-' || g FROM generate_series(1, 200) g; \
             CREATE OR REPLACE FUNCTION prs_test_simple_truncate() RETURNS void \
                 LANGUAGE sql AS 'TRUNCATE prs_test_simple'; \
             SELECT pressagio.track('prs_test_simple')",
        )
        .await
        .unwrap();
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
    wait_fillable(gmp, emp).await;
    let edge = connect(&with_port(ep)).await;
    let (direct, dconn) = tokio_postgres::connect(&pg, NoTls).await.unwrap();
    tokio::spawn(dconn);

    // Three shapes, many literal values each (the sysbench read-only statements).
    let mut queries = Vec::new();
    for id in [3, 17, 42, 99, 150] {
        queries.push(format!("SELECT c FROM prs_test_simple WHERE id={id}"));
    }
    for (a, b) in [(1, 10), (20, 29), (100, 140)] {
        queries.push(format!(
            "SELECT c FROM prs_test_simple WHERE id BETWEEN {a} AND {b} ORDER BY c"
        ));
        queries.push(format!(
            "SELECT SUM(k) FROM prs_test_simple WHERE id BETWEEN {a} AND {b}"
        ));
    }
    let analyses_before = metric(emp, "analyze_requests");
    for q in &queries {
        assert_eq!(rows(&edge, q).await, rows(&direct, q).await, "{q}");
    }
    assert_eq!(
        metric(emp, "fill_rejected"),
        0,
        "a literal read was not cached: {}",
        rejections(emp)
    );
    assert_eq!(metric(emp, "not_cacheable"), 0);
    assert!(
        metric(emp, "fills") >= queries.len() as u64,
        "every literal read fills"
    );
    // One analysis per shape, not per literal statement.
    assert!(
        metric(emp, "analyze_requests") - analyses_before <= 3,
        "{} analyses for 3 shapes",
        metric(emp, "analyze_requests") - analyses_before
    );
    assert!(metric(emp, "analyze_by_shape") >= queries.len() as u64);

    // Read again: each one is served from the cache (it may wait for the stream first).
    for q in &queries {
        let before = metric(emp, "hits");
        let mut tries = 0;
        loop {
            assert_eq!(rows(&edge, q).await, rows(&direct, q).await, "{q}");
            if metric(emp, "hits") > before {
                break;
            }
            tries += 1;
            assert!(tries < 500, "never served from the cache: {q}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    // A write through the Gate is seen by the next read through the Edge.
    admin
        .batch_execute("UPDATE prs_test_simple SET c = 'changed' WHERE id = 42")
        .await
        .unwrap();
    let q = "SELECT c FROM prs_test_simple WHERE id=42";
    assert_eq!(
        rows(&edge, q).await,
        vec![vec![Some("changed     ".to_string())]]
    );

    // So is a write of more rows than the capture trigger names (64 per table and
    // transaction). Past the cap its footprint is coarse, and the entries above are pinned by
    // primary key (`PK(R, v)`, not `TABLE(R)`): each must be invalidated all the same.
    for q in &queries[..5] {
        let before = metric(emp, "hits");
        let mut tries = 0;
        while metric(emp, "hits") == before {
            rows(&edge, q).await;
            tries += 1;
            assert!(tries < 500, "never served from the cache again: {q}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    admin
        .batch_execute("UPDATE prs_test_simple SET c = 'bulk' WHERE id <= 160")
        .await
        .unwrap();
    for q in &queries[..5] {
        assert_eq!(
            rows(&edge, q).await,
            vec![vec![Some("bulk        ".to_string())]],
            "stale after a write past the trigger's row cap: {q}"
        );
    }

    // A session may not set `pressagio.*` at startup however it spells it: PostgreSQL compares
    // setting names without case and unescapes `\` in `options`. `pressagio.full_<id>` would
    // switch the capture trigger off for the session, whose writes then commit with no
    // footprint (an entry of the row served stale until something else touched it).
    let rid: i32 = direct
        .query_one(
            "SELECT id FROM pressagio.tracked WHERE root = 'prs_test_simple'::regclass",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    for opts in [
        format!("-c PRESSAGIO.full_{rid}=1"),
        format!(r"-c pr\essagio.full_{rid}=1"),
    ] {
        let mut cfg: tokio_postgres::Config = with_port(gp).parse().unwrap();
        cfg.options(&opts);
        match cfg.connect(NoTls).await {
            Ok(_) => panic!("startup option accepted: {opts}"),
            Err(e) => assert_eq!(
                e.code(),
                Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
                "{opts}: {e}"
            ),
        }
    }

    // A `TRUNCATE` sent by the client takes the coarse path (`ALL`); one run by a function
    // inside a write statement is seen only by the truncate trigger, and must invalidate the
    // entries pinned by primary key as well.
    for q in &queries[..5] {
        let before = metric(emp, "hits");
        let mut tries = 0;
        while metric(emp, "hits") == before {
            rows(&edge, q).await;
            tries += 1;
            assert!(tries < 500, "never served from the cache again: {q}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    admin
        .batch_execute("SELECT prs_test_simple_truncate()")
        .await
        .unwrap();
    for q in &queries[..5] {
        assert_eq!(
            rows(&edge, q).await,
            Vec::<Vec<Option<String>>>::new(),
            "stale after a TRUNCATE inside a function: {q}"
        );
    }

    admin
        .batch_execute("DROP TABLE prs_test_simple; DROP FUNCTION prs_test_simple_truncate()")
        .await
        .unwrap();
}
