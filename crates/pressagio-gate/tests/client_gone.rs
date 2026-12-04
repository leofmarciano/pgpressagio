//! A client that disconnects while its statement waits on a lock gets its backend terminated,
//! so the lock queue moves on. Needs a PostgreSQL with `sql/install.sql`:
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset).

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio_postgres::NoTls;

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

async fn backend_of(c: &tokio_postgres::Client, marker: &str) -> Option<i32> {
    c.query_opt(
        "SELECT pid FROM pg_stat_activity WHERE query LIKE $1 AND pid <> pg_backend_pid() \
         AND wait_event_type = 'Lock'",
        &[&format!("%{marker}%")],
    )
    .await
    .unwrap()
    .map(|r| r.get(0))
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnect_while_waiting_terminates_the_backend() {
    let Ok(pg) = std::env::var("PRESSAGIO_TEST_PG") else {
        eprintln!("PRESSAGIO_TEST_PG not set: skipped");
        return;
    };
    let host = param(&pg, "host").unwrap_or("127.0.0.1".into());
    let port = param(&pg, "port").unwrap_or("5432".into());
    let (gp, sp, mp) = (free_port(), free_port(), free_port());
    let _gate = Kill(
        Command::new(env!("CARGO_BIN_EXE_pressagio-gate"))
            .env("PRESSAGIO_UPSTREAM", format!("{host}:{port}"))
            .env("PRESSAGIO_CONTROL_URL", &pg)
            .env("PRESSAGIO_GATE_LISTEN", format!("127.0.0.1:{gp}"))
            .env("PRESSAGIO_STREAM_LISTEN", format!("127.0.0.1:{sp}"))
            .env("PRESSAGIO_GATE_METRICS", format!("127.0.0.1:{mp}"))
            .env("PRESSAGIO_LEASE_MS", "200")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("gate binary"),
    );
    let (direct, conn) = tokio_postgres::connect(&pg, NoTls).await.unwrap();
    tokio::spawn(conn);
    // Wait for the Gate.
    let gate_url = pg.replace(&format!("port={port}"), &format!("port={gp}"));
    let gate_url = gate_url.replace(&format!("host={host}"), "host=127.0.0.1");
    let mut client = None;
    for _ in 0..200 {
        if let Ok(c) = tokio_postgres::connect(&gate_url, NoTls).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (through_gate, gate_conn) = client.expect("gate up");
    let gate_conn = tokio::spawn(gate_conn);
    // DDL and tracked writes only go through the Gate.
    let (admin, aconn) = tokio_postgres::connect(&gate_url, NoTls).await.unwrap();
    tokio::spawn(aconn);
    admin
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS prs_test_client_gone (id int PRIMARY KEY, v int); \
             INSERT INTO prs_test_client_gone VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET v = 0",
        )
        .await
        .unwrap();

    // A direct transaction holds the row lock (a locking read, not a write).
    let (holder, hconn) = tokio_postgres::connect(&pg, NoTls).await.unwrap();
    tokio::spawn(hconn);
    holder.batch_execute("BEGIN").await.unwrap();
    holder
        .execute(
            "SELECT v FROM prs_test_client_gone WHERE id = 1 FOR UPDATE",
            &[],
        )
        .await
        .unwrap();

    // Through the Gate, an UPDATE queues behind it.
    let marker = "client_gone_marker";
    let blocked = tokio::spawn(async move {
        let sql = format!("UPDATE prs_test_client_gone SET v = v + 10 WHERE id = 1 /* {marker} */");
        through_gate.execute(sql.as_str(), &[]).await
    });
    let mut pid = None;
    for _ in 0..200 {
        pid = backend_of(&direct, marker).await;
        if pid.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let pid = pid.expect("the gated UPDATE waits on the lock");

    // The client vanishes (no Terminate: the socket is just dropped).
    gate_conn.abort();
    blocked.abort();

    // Its backend is terminated while the holder still holds the lock.
    let mut gone = false;
    for _ in 0..150 {
        let alive = direct
            .query_opt("SELECT 1 FROM pg_stat_activity WHERE pid = $1", &[&pid])
            .await
            .unwrap()
            .is_some();
        if !alive {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        gone,
        "backend {pid} still alive 3 s after its client went away"
    );
    holder.batch_execute("COMMIT").await.unwrap();
    let v: i32 = direct
        .query_one("SELECT v FROM prs_test_client_gone WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(v, 0, "the abandoned UPDATE must not have run");
    admin
        .batch_execute("DROP TABLE prs_test_client_gone")
        .await
        .unwrap();
}
