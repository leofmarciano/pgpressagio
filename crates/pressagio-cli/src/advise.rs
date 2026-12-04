//! `pressagio advise`: track a table when the database time its cached reads
//! save exceeds the time its writes lose waiting for their release:
//!
//! `λ_r · p · (RTT + s_q) > λ_w · H`, with `p = λ_r / (λ_r + λ_w)` per key and
//! `H = L·τ + RTT_gd`. Rates come from two samples of `pg_stat_user_tables`;
//! when `pg_stat_statements` is loaded, reads and their mean time come from the `SELECT`s that
//! reference the table instead of from scan counters.

use std::collections::HashMap;

use tokio_postgres::{Client, NoTls};

#[derive(Clone, Debug)]
pub struct Options {
    pub url: String,
    pub interval_s: f64,
    /// Client ↔ database round trip a cached read saves (ms).
    pub rtt_ms: f64,
    /// Gate ↔ database round trip every tracked write pays (ms).
    pub gate_rtt_ms: f64,
    pub tau_us: f64,
    pub lead: u32,
    /// Read query time when `pg_stat_statements` is not available (ms).
    pub query_ms: f64,
}

impl Options {
    pub fn parse(args: &[String]) -> Result<Options, String> {
        let mut o = Options {
            url: String::new(),
            interval_s: 10.0,
            rtt_ms: 1.0,
            gate_rtt_ms: 0.3,
            tau_us: 250.0,
            lead: 8,
            query_ms: 0.2,
        };
        let mut it = args.iter();
        while let Some(flag) = it.next() {
            let v = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
            let num = || v.parse::<f64>().map_err(|e| format!("{flag}: {e}"));
            match flag.as_str() {
                "--url" => o.url = v.clone(),
                "--interval-s" => o.interval_s = num()?,
                "--rtt-ms" => o.rtt_ms = num()?,
                "--gate-rtt-ms" => o.gate_rtt_ms = num()?,
                "--tau-us" => o.tau_us = num()?,
                "--lead" => o.lead = num()? as u32,
                "--query-ms" => o.query_ms = num()?,
                _ => return Err(format!("unknown option {flag}")),
            }
        }
        if o.url.is_empty() {
            return Err("--url is required".into());
        }
        if o.interval_s <= 0.0 {
            return Err("--interval-s must be positive".into());
        }
        Ok(o)
    }
}

/// What to do with a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Advice {
    TrackDefault,
    TrackLeadZero,
    DoNotTrack,
    NoReads,
    NoPrimaryKey,
}

impl Advice {
    fn text(self, lead: u32) -> String {
        match self {
            Advice::TrackDefault => format!("track (class L = {lead})"),
            Advice::TrackLeadZero => "track (class L = 0)".into(),
            Advice::DoNotTrack => "do not track".into(),
            Advice::NoReads => "do not track (no reads)".into(),
            Advice::NoPrimaryKey => "cannot track (no primary key)".into(),
        }
    }
}

/// Inputs of the rule for one table (rates per second, times in ms).
#[derive(Clone, Copy, Debug)]
pub struct Load {
    pub reads: f64,
    pub writes: f64,
    pub rows: f64,
    pub query_ms: f64,
    pub has_pk: bool,
}

/// Saving and cost (ms of latency per second) and the advice.
pub fn recommend(l: Load, o: &Options) -> (f64, f64, Advice) {
    let p = if l.reads + l.writes > 0.0 {
        l.reads / (l.reads + l.writes)
    } else {
        0.0
    };
    let saving = l.reads * p * (o.rtt_ms + l.query_ms);
    let h = |lead: u32| lead as f64 * o.tau_us / 1000.0 + o.gate_rtt_ms;
    let cost_default = l.writes * h(o.lead);
    let cost_zero = l.writes * h(0);
    let advice = if !l.has_pk {
        Advice::NoPrimaryKey
    } else if l.reads <= 0.0 {
        Advice::NoReads
    } else if saving > cost_default && !hot(l, h(o.lead)) {
        Advice::TrackDefault
    } else if saving > cost_zero {
        // A hot row accepts at most 1 / (s_w + H) writes per second; the class L = 0
        // keeps H at the seal alone.
        Advice::TrackLeadZero
    } else {
        Advice::DoNotTrack
    };
    (saving, cost_default, advice)
}

/// Writes per row so frequent that waiting `h` ms per write would queue them: judged
/// on the average row, so a skewed table can be hot without being flagged.
fn hot(l: Load, h_ms: f64) -> bool {
    let per_row = l.writes / l.rows.max(1.0);
    per_row * h_ms / 1000.0 > 0.1
}

#[derive(Clone, Debug, Default)]
struct TableSample {
    schema: String,
    name: String,
    scans: f64,
    writes: f64,
    rows: f64,
    has_pk: bool,
}

struct Sample {
    at: f64,
    tables: HashMap<i64, TableSample>,
    /// queryid → (query, calls, total time ms).
    statements: Option<HashMap<i64, (String, f64, f64)>>,
}

// Scans also count those of UPDATE and DELETE: one per changed row is subtracted.
const TABLES_SQL: &str = "SELECT c.oid::int8, n.nspname::text, c.relname::text, \
    (coalesce(s.seq_scan, 0) + coalesce(s.idx_scan, 0) \
     - coalesce(s.n_tup_upd, 0) - coalesce(s.n_tup_del, 0))::float8, \
    (coalesce(s.n_tup_ins, 0) + coalesce(s.n_tup_upd, 0) + coalesce(s.n_tup_del, 0))::float8, \
    coalesce(s.n_live_tup, 0)::float8, \
    EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary), \
    extract(epoch FROM clock_timestamp())::float8 \
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
    LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid \
    WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition \
      AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pressagio') \
      AND n.nspname NOT LIKE 'pg_toast%' AND n.nspname NOT LIKE 'pg_temp%'";

const STATEMENTS_SQL: &str = "SELECT queryid, query, calls::float8, total_exec_time \
    FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database \
    WHERE datname = current_database()) AND queryid IS NOT NULL";

async fn sample(c: &Client) -> Result<Sample, tokio_postgres::Error> {
    let mut tables = HashMap::new();
    let mut at = 0.0;
    for r in c.query(TABLES_SQL, &[]).await? {
        at = r.get(7);
        tables.insert(
            r.get::<_, i64>(0),
            TableSample {
                schema: r.get(1),
                name: r.get(2),
                scans: r.get(3),
                writes: r.get(4),
                rows: r.get(5),
                has_pk: r.get(6),
            },
        );
    }
    // Absent, or installed but not in shared_preload_libraries: scan counters instead.
    let statements = match c.query(STATEMENTS_SQL, &[]).await {
        Ok(rows) => Some(
            rows.iter()
                .map(|r| (r.get(0), (r.get(1), r.get(2), r.get(3))))
                .collect(),
        ),
        Err(_) => None,
    };
    Ok(Sample {
        at,
        tables,
        statements,
    })
}

/// Tables a read-only statement references, as `(schema or "", name)`.
fn read_tables(sql: &str) -> Option<Vec<(String, String)>> {
    let parsed = pg_query::parse(sql, pg_query::ParserOptions::DEFAULT).ok()?;
    let classes = pressagio_like_read(&parsed)?;
    if !classes {
        return None;
    }
    // `select_tables` comes from a hash set: sort for a stable order.
    let mut tables: Vec<(String, String)> = parsed
        .select_tables()
        .into_iter()
        .map(|t| match t.rsplit_once('.') {
            Some((s, n)) => (s.to_string(), n.to_string()),
            None => (String::new(), t),
        })
        .collect();
    tables.sort();
    Some(tables)
}

/// A statement that only reads: every statement is a `SELECT` and no table is written.
fn pressagio_like_read(p: &pg_query::ParseResult) -> Option<bool> {
    let only_selects = p.protobuf.stmts.iter().all(|s| {
        matches!(
            s.stmt.as_ref().and_then(|n| n.node.as_ref()),
            Some(pg_query::NodeEnum::SelectStmt(_))
        )
    });
    Some(only_selects && p.dml_tables().is_empty() && p.ddl_tables().is_empty())
}

pub async fn run(o: &Options) -> Result<(), String> {
    let (c, conn) = o
        .url
        .parse::<tokio_postgres::Config>()
        .map_err(|e| e.to_string())?
        .connect(NoTls)
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(conn);
    let tracked: HashMap<i64, i32> = match c
        .query(
            "SELECT root::oid::int8, lead_class FROM pressagio.tracked",
            &[],
        )
        .await
    {
        Ok(rows) => rows.iter().map(|r| (r.get(0), r.get(1))).collect(),
        Err(_) => HashMap::new(),
    };
    let a = sample(&c).await.map_err(|e| e.to_string())?;
    tokio::time::sleep(std::time::Duration::from_secs_f64(o.interval_s)).await;
    let b = sample(&c).await.map_err(|e| e.to_string())?;
    let dt = (b.at - a.at).max(1e-3);

    // Reads per table from pg_stat_statements: (calls/s, total ms/s).
    let mut stmt_reads: HashMap<i64, (f64, f64)> = HashMap::new();
    let source = match (&a.statements, &b.statements) {
        (Some(sa), Some(sb)) => {
            for (id, (query, calls, total)) in sb {
                let (c0, t0) = sa.get(id).map(|(_, c, t)| (*c, *t)).unwrap_or((0.0, 0.0));
                let (dc, dtime) = (calls - c0, total - t0);
                if dc <= 0.0 {
                    continue;
                }
                let Some(refs) = read_tables(query) else {
                    continue;
                };
                for (schema, name) in refs {
                    for (oid, t) in &b.tables {
                        if t.name == name && (schema.is_empty() || t.schema == schema) {
                            let e = stmt_reads.entry(*oid).or_default();
                            e.0 += dc / dt;
                            e.1 += dtime / dt;
                        }
                    }
                }
            }
            "pg_stat_statements"
        }
        _ => "scan counters (pg_stat_statements not loaded)",
    };

    println!(
        "pressagio advise: {dt:.1} s sample; reads from {source}; RTT {} ms, Gate-DB RTT {} ms, \
         tau {} us, default lead {}",
        o.rtt_ms, o.gate_rtt_ms, o.tau_us, o.lead
    );
    println!(
        "{:<40} {:>10} {:>10} {:>10} {:>10} {:>10}  {:<16} advice",
        "table", "reads/s", "writes/s", "rows", "save ms/s", "cost ms/s", "now"
    );
    let mut rows: Vec<_> = b.tables.iter().collect();
    rows.sort_by(|x, y| (&x.1.schema, &x.1.name).cmp(&(&y.1.schema, &y.1.name)));
    for (oid, t) in rows {
        let before = a.tables.get(oid).cloned().unwrap_or_default();
        let writes = ((t.writes - before.writes) / dt).max(0.0);
        let (reads, query_ms) = match stmt_reads.get(oid) {
            Some((calls, ms)) if *calls > 0.0 => (*calls, ms / calls),
            _ if source == "pg_stat_statements" => (0.0, o.query_ms),
            _ => (((t.scans - before.scans) / dt).max(0.0), o.query_ms),
        };
        let (saving, cost, advice) = recommend(
            Load {
                reads,
                writes,
                rows: t.rows,
                query_ms,
                has_pk: t.has_pk,
            },
            o,
        );
        let now = match tracked.get(oid) {
            Some(class) => format!("tracked, class #{class}"),
            None => "not tracked".into(),
        };
        println!(
            "{:<40} {:>10.1} {:>10.1} {:>10.0} {:>10.2} {:>10.2}  {:<16} {}",
            format!("{}.{}", t.schema, t.name),
            reads,
            writes,
            t.rows,
            saving,
            cost,
            now,
            advice.text(o.lead)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> Options {
        Options::parse(&["--url".into(), "x".into()]).expect("options")
    }

    fn load(reads: f64, writes: f64, rows: f64) -> Load {
        Load {
            reads,
            writes,
            rows,
            query_ms: 0.2,
            has_pk: true,
        }
    }

    #[test]
    fn admission_rule() {
        let o = opts();
        // Read-mostly: saving 1000·(1000/1001)·1.2 ≈ 1199 ms/s against 1·2.3 ms/s.
        assert_eq!(
            recommend(load(1000.0, 1.0, 1e5), &o).2,
            Advice::TrackDefault
        );
        // Write-heavy: never worth it.
        assert_eq!(recommend(load(10.0, 500.0, 1e5), &o).2, Advice::DoNotTrack);
        // Saving between cost(L = 0) and cost(L = 8): 100·0.5·1.2 = 60 ms/s; cost 100·2.3 =
        // 230 at L = 8, 100·0.3 = 30 at L = 0.
        assert_eq!(
            recommend(load(100.0, 100.0, 1e5), &o).2,
            Advice::TrackLeadZero
        );
        // A small hot table: worth tracking, but only without the lead.
        assert_eq!(
            recommend(load(5000.0, 200.0, 4.0), &o).2,
            Advice::TrackLeadZero
        );
        assert_eq!(recommend(load(0.0, 1.0, 10.0), &o).2, Advice::NoReads);
        let mut no_pk = load(1000.0, 1.0, 1e5);
        no_pk.has_pk = false;
        assert_eq!(recommend(no_pk, &o).2, Advice::NoPrimaryKey);
    }

    #[test]
    fn read_tables_of_statements() {
        assert_eq!(
            read_tables("SELECT * FROM a JOIN s.b ON a.x = b.y WHERE a.id = $1"),
            Some(vec![(String::new(), "a".into()), ("s".into(), "b".into())])
        );
        assert_eq!(read_tables("UPDATE a SET x = 1"), None);
        assert_eq!(
            read_tables("WITH d AS (DELETE FROM a RETURNING *) SELECT * FROM d"),
            None
        );
    }
}
