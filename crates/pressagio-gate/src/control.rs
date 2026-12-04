//! Control connection: epoch takeover and fence, the Sequencer lease, backend checks and the
//! `ANALYZE` RPC.

use std::time::Duration;

use pressagio_core::fence::{lane_lock_key, lock_namespace, session_lock_key};
use pressagio_core::types::{BackendId, Epoch};
use pressagio_proto::{Column, Relation};
use tokio_postgres::{Client, NoTls};

/// Open a control connection. The Gate cannot work without them (fence, lease, backend
/// checks), so losing one is fatal: the process exits with code 4 and a supervisor restarts
/// it, which takes a new epoch.
pub async fn connect(url: &str) -> Result<Client, tokio_postgres::Error> {
    let mut cfg: tokio_postgres::Config = url.parse()?;
    cfg.application_name("pressagio-gate-control");
    let (client, conn) = cfg.connect(NoTls).await?;
    tokio::spawn(async move {
        match conn.await {
            Err(e) => eprintln!("pressagio-gate: control connection ended: {e}; exiting"),
            Ok(()) => eprintln!("pressagio-gate: control connection closed; exiting"),
        }
        std::process::exit(4);
    });
    Ok(client)
}

/// `(root id, lead class)` of every tracked table.
pub async fn tracked_classes(c: &Client) -> Result<Vec<(u32, u32)>, tokio_postgres::Error> {
    Ok(c.query("SELECT id, lead_class FROM pressagio.tracked", &[])
        .await?
        .iter()
        .map(|r| (r.get::<_, i32>(0) as u32, r.get::<_, i32>(1).max(0) as u32))
        .collect())
}

/// First step of the epoch fence for a new Sequencer: commit `current = current + 1`
/// (autocommit). Returns the new epoch.
pub async fn bump_epoch(c: &Client, lane: Option<u32>) -> Result<Epoch, tokio_postgres::Error> {
    let row = match lane {
        None => {
            c.query_one(
                "UPDATE pressagio.epoch SET current = current + 1, lease_renewals = 0 RETURNING current",
                &[],
            )
            .await?
        }
        Some(l) => {
            c.query_one(
                "UPDATE pressagio.lane_epoch SET current = current + 1, lease_renewals = 0 \
                 WHERE lane = $1 RETURNING current",
                &[&(l as i32)],
            )
            .await?
        }
    };
    Ok(Epoch(row.get::<_, i64>(0) as u64))
}

/// `(current, lease_renewals)` of the epoch row (of `lane` in quorum mode).
pub async fn read_epoch(
    c: &Client,
    lane: Option<u32>,
) -> Result<(i64, i64), tokio_postgres::Error> {
    let r = match lane {
        None => {
            c.query_one("SELECT current, lease_renewals FROM pressagio.epoch", &[])
                .await?
        }
        Some(l) => {
            c.query_one(
                "SELECT current, lease_renewals FROM pressagio.lane_epoch WHERE lane = $1",
                &[&(l as i32)],
            )
            .await?
        }
    };
    Ok((r.get(0), r.get(1)))
}

/// Standby takeover: bump only if the row is still `(current, renewals)` as observed (so
/// one standby wins and a Sequencer that renewed meanwhile is not deposed). `None`: it moved.
pub async fn bump_epoch_if(
    c: &Client,
    lane: Option<u32>,
    current: i64,
    renewals: i64,
) -> Result<Option<Epoch>, tokio_postgres::Error> {
    let row = match lane {
        None => {
            c.query_opt(
                "UPDATE pressagio.epoch SET current = current + 1, lease_renewals = 0 \
                 WHERE current = $1 AND lease_renewals = $2 RETURNING current",
                &[&current, &renewals],
            )
            .await?
        }
        Some(l) => {
            c.query_opt(
                "UPDATE pressagio.lane_epoch SET current = current + 1, lease_renewals = 0 \
                 WHERE lane = $3 AND current = $1 AND lease_renewals = $2 RETURNING current",
                &[&current, &renewals, &(l as i32)],
            )
            .await?
        }
    };
    Ok(row.map(|r| Epoch(r.get::<_, i64>(0) as u64)))
}

/// Fences every older epoch whose session lock is still held: terminate the
/// holders, then take the lock exclusively (which waits until they are really gone), then
/// release it.
pub async fn fence_older(
    c: &Client,
    lane: Option<u32>,
    new: Epoch,
) -> Result<(), tokio_postgres::Error> {
    // A lane fences only its own epochs (the session locks of its namespace).
    let ns: i64 = lock_namespace(lane);
    let held = c
        .query(
            "SELECT DISTINCT ((l.classid::bigint << 32) | l.objid::bigint) AS key \
             FROM pg_locks l WHERE l.locktype = 'advisory' AND l.objsubid = 1 \
               AND l.classid::bigint = $1",
            &[&ns],
        )
        .await?;
    let new_key = match lane {
        None => session_lock_key(new),
        Some(l) => lane_lock_key(l, new),
    };
    for row in held {
        let key: i64 = row.get(0);
        if key == new_key {
            continue;
        }
        c.execute(
            "SELECT pg_terminate_backend(l.pid) FROM pg_locks l \
             WHERE l.locktype = 'advisory' AND l.pid <> pg_backend_pid() \
               AND ((l.classid::bigint << 32) | l.objid::bigint) = $1 AND l.objsubid = 1",
            &[&key],
        )
        .await?;
        c.execute("SELECT pg_advisory_lock($1)", &[&key]).await?;
        c.execute("SELECT pg_advisory_unlock($1)", &[&key]).await?;
    }
    Ok(())
}

/// Renews the lease of `epoch`. `Ok(false)`: deposed (the epoch moved on).
pub async fn renew(
    c: &Client,
    lane: Option<u32>,
    epoch: Epoch,
) -> Result<bool, tokio_postgres::Error> {
    let n = match lane {
        None => {
            c.execute(
                "UPDATE pressagio.epoch SET lease_renewals = lease_renewals + 1 WHERE current = $1",
                &[&(epoch.0 as i64)],
            )
            .await?
        }
        Some(l) => {
            c.execute(
                "UPDATE pressagio.lane_epoch SET lease_renewals = lease_renewals + 1 \
                 WHERE lane = $2 AND current = $1",
                &[&(epoch.0 as i64), &(l as i32)],
            )
            .await?
        }
    };
    Ok(n == 1)
}

/// Waits until backend `b` no longer exists, terminating it if needed: the omen of a
/// connection dropped mid-commit is resolved only after that.
pub async fn wait_backend_gone(c: &Client, b: BackendId) {
    loop {
        let r = c
            .query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE pid = $1 AND (extract(epoch from backend_start) * 1000000)::int8 = $2",
                &[&(b.pid as i32), &(b.backend_start as i64)],
            )
            .await;
        match r {
            Ok(rows) if rows.is_empty() => return,
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

const ALLOWED_PLAN_NODES: &[&str] = &[
    "Seq Scan",
    "Index Scan",
    "Index Only Scan",
    "Bitmap Heap Scan",
    "Bitmap Index Scan",
    "Sort",
    "Incremental Sort",
    "Limit",
    "Append",
    "Merge Append",
    "Result",
    "Gather",
    "Gather Merge",
    // Inner joins and the aggregates of the target list read nothing by themselves; the relations
    // under them are checked like any other.
    "Nested Loop",
    "Hash Join",
    "Merge Join",
    "Hash",
    "Materialize",
    "Memoize",
    "Aggregate",
    "Group",
    "BitmapAnd",
    "BitmapOr",
];

fn walk_plan(p: &serde_json::Value, rels: &mut Vec<(String, String)>, bad: &mut Option<String>) {
    let node = p.get("Node Type").and_then(|v| v.as_str()).unwrap_or("?");
    if !ALLOWED_PLAN_NODES.contains(&node) {
        *bad = Some(format!("plan node {node}"));
    }
    if let (Some(r), Some(s)) = (
        p.get("Relation Name").and_then(|v| v.as_str()),
        p.get("Schema").and_then(|v| v.as_str()),
    ) {
        rels.push((s.to_string(), r.to_string()));
    }
    if p.get("Subplan Name").is_some() {
        *bad = Some("subplan".into());
    }
    if let Some(children) = p.get("Plans").and_then(|v| v.as_array()) {
        for c in children {
            walk_plan(c, rels, bad);
        }
    }
}

/// `ANALYZE`: resolve the relations of a cacheable query on the server, one per table of its
/// `FROM`, in order.
pub async fn analyze(
    c: &Client,
    sql: &str,
    search_path: &str,
    catalog: u64,
) -> Result<Vec<Relation>, String> {
    let q = pressagio_sql::recognize(sql).ok_or("not a cacheable query")?;
    let err = |e: tokio_postgres::Error| e.to_string();
    // Operators and aggregates must be the built-in ones: `pg_catalog` searched first
    // (implicitly, or named first).
    let explicit_catalog = search_path
        .split(',')
        .map(|s| s.trim().trim_matches('"'))
        .position(|s| s == "pg_catalog");
    if explicit_catalog.is_some_and(|i| i > 0) {
        return Err("pg_catalog is not first in search_path".into());
    }
    c.execute(
        "SELECT set_config('search_path', $1, false)",
        &[&search_path],
    )
    .await
    .map_err(err)?;
    let mut roots = Vec::new();
    for t in &q.tables {
        let from = match &t.schema {
            Some(s) => format!("{}.{}", quote_ident(s), quote_ident(&t.relation)),
            None => quote_ident(&t.relation),
        };
        let row = c
            .query_opt(
                "SELECT c.oid::int8, c.relkind::text, c.relrowsecurity, \
                        coalesce(pg_partition_root(c.oid), c.oid)::int8 \
                 FROM pg_class c WHERE c.oid = to_regclass($1)",
                &[&from],
            )
            .await
            .map_err(err)?
            .ok_or("relation not found")?;
        let relkind: String = row.get(1);
        let rls: bool = row.get(2);
        let root: i64 = row.get(3);
        if relkind != "r" && relkind != "p" {
            return Err(format!("relkind {relkind}"));
        }
        if rls {
            return Err("row-level security".into());
        }
        if root != row.get::<_, i64>(0) {
            return Err("query names a partition, not the tracked root".into());
        }
        roots.push(root);
    }
    // Simple protocol: GENERIC_PLAN accepts `$n` placeholders only when the statement is not
    // itself prepared with parameters. `recognize` above guarantees a single SELECT.
    let mut text = None;
    for m in c
        .simple_query(&format!(
            "EXPLAIN (GENERIC_PLAN, VERBOSE, FORMAT JSON) {sql}"
        ))
        .await
        .map_err(err)?
    {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            text = r.get(0).map(str::to_string);
        }
    }
    let json: serde_json::Value =
        serde_json::from_str(&text.ok_or("no plan")?).map_err(|e| e.to_string())?;
    let top = json.get(0).and_then(|v| v.get("Plan")).ok_or("no plan")?;
    let mut rels = Vec::new();
    let mut bad = None;
    walk_plan(top, &mut rels, &mut bad);
    if let Some(b) = bad {
        return Err(b);
    }
    // Every relation the plan reads is (a partition of) one of the query's tables.
    for (s, r) in &rels {
        let rr = c
            .query_one(
                "SELECT coalesce(pg_partition_root(c.oid), c.oid)::int8, c.relrowsecurity \
                 FROM pg_class c WHERE c.oid = to_regclass(format('%I.%I', $1::text, $2::text))",
                &[s, r],
            )
            .await
            .map_err(err)?;
        if !roots.contains(&rr.get::<_, i64>(0)) || rr.get::<_, bool>(1) {
            return Err(format!("plan reads {s}.{r}"));
        }
    }
    let mut out = Vec::with_capacity(roots.len());
    for root in roots {
        let tracked = c
            .query_opt(
                "SELECT id, pk_column::text, pk_fine, columns::text[], ranges::text[] \
                 FROM pressagio.tracked WHERE root = $1::int8::oid::regclass",
                &[&root],
            )
            .await
            .map_err(err)?
            .ok_or("table not tracked")?;
        let root_id: i32 = tracked.get(0);
        let pk: Option<String> = tracked.get(1);
        let pk_fine: bool = tracked.get(2);
        let cols: Vec<String> = tracked.get(3);
        let ranges: Vec<String> = tracked.get(4);
        let attrs = c
            .query(
                "SELECT a.attname::text, a.atttypid::int8, coalesce(co.collisdeterministic, true) \
                 FROM pg_attribute a LEFT JOIN pg_collation co ON co.oid = a.attcollation \
                 WHERE a.attrelid = $1::int8::oid AND a.attnum > 0 AND NOT a.attisdropped",
                &[&root],
            )
            .await
            .map_err(err)?;
        let columns = attrs
            .iter()
            .map(|a| {
                let name: String = a.get(0);
                Column {
                    is_pk: pk_fine && pk.as_deref() == Some(name.as_str()),
                    tracked: cols.contains(&name),
                    range: ranges.contains(&name),
                    type_oid: a.get::<_, i64>(1) as u32,
                    deterministic: a.get(2),
                    name,
                }
            })
            .collect();
        out.push(Relation {
            root_id: root_id as u32,
            catalog,
            // Filled in from the Gate's class map of `catalog` by the caller.
            class: 0,
            columns,
        });
    }
    Ok(out)
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
