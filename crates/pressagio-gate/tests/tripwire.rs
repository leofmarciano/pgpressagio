//! Tripwire: commits through the Gate never trip it; a write that bypasses the Gate with a
//! forged session mark does, and the Gate starts a new epoch. Needs a PostgreSQL with
//! `wal_level = logical` and `sql/install.sql` (deploy/dev/compose.yml):
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio_postgres::{Client, NoTls};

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

fn metric(port: u16, name: &str) -> u64 {
    let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).unwrap();
    body.lines()
        .find_map(|l| l.strip_prefix(&format!("{name} ")))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

async fn connect(url: &str) -> Client {
    for _ in 0..200 {
        if let Ok((c, conn)) = tokio_postgres::connect(url, NoTls).await {
            tokio::spawn(conn);
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("cannot connect to {url}");
}

async fn wait_for(port: u16, name: &str, at_least: u64) -> u64 {
    let mut v = 0;
    for _ in 0..100 {
        v = metric(port, name);
        if v >= at_least {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    v
}

#[tokio::test(flavor = "multi_thread")]
async fn bypass_with_forged_mark_trips_the_wire() {
    let Ok(pg) = std::env::var("PRESSAGIO_TEST_PG") else {
        eprintln!("PRESSAGIO_TEST_PG not set: skipped");
        return;
    };
    let host = param(&pg, "host").unwrap_or("127.0.0.1".into());
    let port = param(&pg, "port").unwrap_or("5432".into());
    let direct = connect(&pg).await;
    let wal: String = direct
        .query_one("SHOW wal_level", &[])
        .await
        .unwrap()
        .get(0);
    if wal != "logical" {
        eprintln!("wal_level = {wal}: skipped");
        return;
    }
    let (gp, sp, mp) = (free_port(), free_port(), free_port());
    let slot = format!("prs_tw_test_{gp}");
    // Slots of earlier runs that died before cleaning up.
    direct
        .execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
             WHERE slot_name LIKE 'prs_tw_test_%' AND NOT active",
            &[],
        )
        .await
        .unwrap();
    let gate = Kill(
        Command::new(env!("CARGO_BIN_EXE_pressagio-gate"))
            .env("PRESSAGIO_UPSTREAM", format!("{host}:{port}"))
            .env("PRESSAGIO_CONTROL_URL", &pg)
            .env("PRESSAGIO_GATE_LISTEN", format!("127.0.0.1:{gp}"))
            .env("PRESSAGIO_STREAM_LISTEN", format!("127.0.0.1:{sp}"))
            .env("PRESSAGIO_GATE_METRICS", format!("127.0.0.1:{mp}"))
            .env("PRESSAGIO_LEASE_MS", "200")
            .env("PRESSAGIO_TRIPWIRE", "on")
            .env("PRESSAGIO_TRIPWIRE_MS", "20")
            .env("PRESSAGIO_TRIPWIRE_SLOT", &slot)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("gate binary"),
    );
    let gate_url = pg
        .replace(&format!("port={port}"), &format!("port={gp}"))
        .replace(&format!("host={host}"), "host=127.0.0.1");
    let g = connect(&gate_url).await;
    // DDL and tracking go through the Gate (coarse path: WAL windows).
    g.batch_execute(
        "DROP TABLE IF EXISTS tw_kv; CREATE TABLE tw_kv (k int PRIMARY KEY, v int NOT NULL); \
         SELECT pressagio.track('tw_kv'); INSERT INTO tw_kv SELECT i, 0 FROM generate_series(1, 10) i",
    )
    .await
    .unwrap();
    // Ordinary commits: autocommit, explicit with first touch, several statements.
    for i in 1..=10 {
        g.execute("UPDATE tw_kv SET v = v + 1 WHERE k = $1", &[&i])
            .await
            .unwrap();
    }
    for i in 1..=5 {
        g.batch_execute(&format!(
            "BEGIN; UPDATE tw_kv SET v = v + 1 WHERE k = {i}; \
             UPDATE tw_kv SET v = v + 1 WHERE k = {}; COMMIT",
            i + 5
        ))
        .await
        .unwrap();
        g.batch_execute("BEGIN").await.unwrap();
        g.execute("UPDATE tw_kv SET v = v + 1 WHERE k = $1", &[&i])
            .await
            .unwrap();
        g.execute("UPDATE tw_kv SET v = v + 1 WHERE k = $1", &[&(i + 1)])
            .await
            .unwrap();
        g.batch_execute("COMMIT").await.unwrap();
    }
    let checked = wait_for(mp, "pressagio_gate_tripwire_commits_checked", 21).await;
    assert!(checked >= 21, "tripwire checked {checked} commits");
    assert_eq!(metric(mp, "pressagio_gate_tripwire_alarms"), 0);
    assert!(metric(mp, "pressagio_gate_first_touch_announced") >= 5);
    let epoch_before = metric(mp, "pressagio_gate_epoch");

    // session_replication_role does not switch the footprint trigger off (ENABLE ALWAYS):
    // without the Gate's mark the write is still refused.
    let abuse = connect(&pg).await;
    let r = abuse
        .batch_execute(
            "SET session_replication_role = replica; UPDATE tw_kv SET v = 99 WHERE k = 1",
        )
        .await;
    assert!(r.is_err(), "replica role bypassed the trigger");

    // A superuser forges the Gate's mark and arm and commits directly, bypassing the Gate.
    let forged = connect(&pg).await;
    forged
        .batch_execute(
            "SELECT set_config('pressagio.gate', 'forged', false); BEGIN; \
             SELECT set_config('pressagio.armed', 'on', true); \
             UPDATE tw_kv SET v = v + 100 WHERE k = 2; COMMIT",
        )
        .await
        .unwrap();
    let alarms = wait_for(mp, "pressagio_gate_tripwire_alarms", 1).await;
    assert_eq!(alarms, 1, "the bypass did not trip the wire");
    let mut epoch_after = epoch_before;
    for _ in 0..100 {
        epoch_after = metric(mp, "pressagio_gate_epoch");
        if epoch_after > epoch_before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        epoch_after > epoch_before,
        "no new epoch after the alarm ({epoch_before} -> {epoch_after})"
    );
    drop(gate);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = direct
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
}
