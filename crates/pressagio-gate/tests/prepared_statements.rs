//! The Gate prepares the statements it runs around writes once per session. A client that drops
//! prepared statements (`DEALLOCATE ALL`, `DISCARD ALL`), even in the same message flight as a
//! write, must not break the write, and the Gate prepares them again. A function that drops them
//! during a write rolls the write back with an error the client can retry. Needs a PostgreSQL with
//! `sql/install.sql`:
//! `PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"`
//! (skipped when unset).

use std::net::TcpListener;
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

/// The Gate's prepared statements in the session of `c`.
async fn own_prepared(c: &Client) -> i64 {
    c.query_one(
        "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE '\\_\\_prs\\_o\\_%'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

async fn value(direct: &Client) -> i32 {
    direct
        .query_one("SELECT v FROM prs_test_prepared WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_survive_dropped_prepared_statements() {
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
    let (c, gate_conn) = client.expect("gate up");
    tokio::spawn(gate_conn);
    c.batch_execute(
        "CREATE TABLE IF NOT EXISTS prs_test_prepared (id int PRIMARY KEY, v int NOT NULL); \
         INSERT INTO prs_test_prepared VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET v = 0",
    )
    .await
    .unwrap();
    c.query_one("SELECT pressagio.track('prs_test_prepared')", &[])
        .await
        .unwrap();
    let update = "UPDATE prs_test_prepared SET v = v + 1 WHERE id = 1";

    // An autocommit write through the Gate; its statements are prepared in the session.
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 1);
    assert_eq!(
        own_prepared(&c).await,
        7,
        "the Gate's statements are prepared"
    );

    // Dropped in the same flight as an autocommit write: the seal and the commit after the
    // client's statements still run.
    c.batch_execute(&format!("DEALLOCATE ALL; {update}"))
        .await
        .unwrap();
    assert_eq!(value(&direct).await, 2);
    // The next write prepares them again.
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 3);
    assert_eq!(
        own_prepared(&c).await,
        7,
        "prepared again after DEALLOCATE ALL"
    );

    // DISCARD ALL (outside a transaction), then a write.
    c.batch_execute("DISCARD ALL").await.unwrap();
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 4);
    assert_eq!(
        own_prepared(&c).await,
        7,
        "prepared again after DISCARD ALL"
    );

    // Inside a transaction: dropped before the write, then the client's COMMIT is sealed.
    c.batch_execute("BEGIN").await.unwrap();
    c.batch_execute("DEALLOCATE ALL").await.unwrap();
    c.execute(update, &[]).await.unwrap();
    c.batch_execute("COMMIT").await.unwrap();
    assert_eq!(value(&direct).await, 5);

    // And dropped in the same flight as the client's COMMIT.
    c.batch_execute("BEGIN").await.unwrap();
    c.execute(update, &[]).await.unwrap();
    c.batch_execute("DEALLOCATE ALL; COMMIT").await.unwrap();
    assert_eq!(value(&direct).await, 6);
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 7);
    assert_eq!(own_prepared(&c).await, 7);

    // Dropped by a function, where the Gate cannot see it: the write is rolled back with a
    // serialization failure the client can retry, and the session goes on.
    c.batch_execute(
        "CREATE OR REPLACE FUNCTION prs_test_dealloc() RETURNS int LANGUAGE plpgsql AS $$ \
         BEGIN UPDATE prs_test_prepared SET v = v + 1 WHERE id = 1; \
         EXECUTE 'DEALLOCATE ALL'; RETURN 1; END $$",
    )
    .await
    .unwrap();
    let err = c
        .query_one("SELECT prs_test_dealloc()", &[])
        .await
        .expect_err("rolled back");
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE)
    );
    assert_eq!(value(&direct).await, 7);
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 8);
    assert_eq!(
        own_prepared(&c).await,
        7,
        "prepared again after the failure"
    );

    // The same inside a transaction, as its first write: the footprint read behind it reports
    // the failure, and the transaction can only roll back.
    c.batch_execute("BEGIN").await.unwrap();
    let err = c
        .query_one("SELECT prs_test_dealloc()", &[])
        .await
        .expect_err("aborted");
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE)
    );
    c.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(value(&direct).await, 8);
    // After a first write, the client's COMMIT reports it.
    c.batch_execute("BEGIN").await.unwrap();
    c.execute(update, &[]).await.unwrap();
    c.query_one("SELECT prs_test_dealloc()", &[]).await.unwrap();
    let err = c.batch_execute("COMMIT").await.expect_err("rolled back");
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE)
    );
    assert_eq!(value(&direct).await, 8);
    c.execute(update, &[]).await.unwrap();
    assert_eq!(value(&direct).await, 9);
}
