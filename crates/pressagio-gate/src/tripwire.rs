//! Tripwire: detect commits that changed tracked tables without an announced omen.
//!
//! Mandatory passage (every visible change of a tracked table comes from a `COMMIT` a Gate
//! forwarded after registering its footprint) is enforced by the database (`pg_hba`, the footprint
//! trigger refusing unmarked or unarmed writes, the epoch lock), but a superuser can forge the
//! Gate's session mark. The tripwire is the independent check: it decodes the committed changes
//! from a logical replication slot (`test_decoding`) and compares each committed transaction that
//! touched a tracked table with the omens announced for its transaction id. A commit whose tables
//! are not covered by its omens (no omen, or an omen without `TABLE(R)` / `ALL` for a table it
//! changed) trips the wire: alarm metric, log, and a **new epoch** (every Edge zeroes, so whatever
//! was cached from before the unannounced change is dropped).
//!
//! It is a detector, not part of the safety argument, which still assumes mandatory passage.
//! Between the commit and its decoding (one poll period plus decoding time) an Edge may serve
//! the value the unannounced commit overwrote; the new epoch bounds how long.
//!
//! Matching: the seal reads `pg_current_xact_id_if_assigned()` with the footprint, and the
//! registration carries it. Coarse groups register `ALL` before running, when their
//! transaction ids are not known yet; they are matched by WAL position instead: the Gate reads
//! the WAL insert position after the release and again after the group's `ReadyForQuery`, and
//! commits inside that window are covered (any change inside it is covered by `ALL`; an
//! unannounced commit that happens to fall inside the window of a coarse group is missed).

use std::collections::HashMap;

use pressagio_core::token::Token;
use pressagio_core::types::Nanos;
use tokio_postgres::Client;

/// How long an announcement or a closed coarse window is kept (a commit is decoded within a
/// poll period of being made; this only bounds memory).
const KEEP_NS: Nanos = 600 * 1_000_000_000;

/// Omens announced per transaction id, and the WAL windows of coarse groups.
#[derive(Default)]
pub struct Ledger {
    /// Low 32 bits of the transaction id → (tokens of every omen announced for it, when).
    announced: HashMap<u32, (Vec<Token>, Nanos)>,
    /// Coarse groups: `(key, open, close, closing, when)`: WAL positions (`close = None`
    /// while running); `closing` once the `ALL` omen was resolved (closed at the next poll,
    /// with a WAL position read after the resolution).
    coarse: Vec<(u64, u64, Option<u64>, bool, Nanos)>,
}

/// Outcome of checking one decoded commit.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Covered,
    /// The tracked tables the commit changed without an announced omen covering them.
    Unannounced(Vec<String>),
}

impl Ledger {
    pub fn announce(&mut self, xid: u64, tokens: &[Token], now: Nanos) {
        let e = self
            .announced
            .entry(xid as u32)
            .or_insert_with(|| (Vec::new(), now));
        e.0.extend_from_slice(tokens);
        e.1 = now;
    }

    /// The coarse group of omen `key` was released and is about to run; `lsn` was read after
    /// the release.
    pub fn open_coarse(&mut self, key: u64, lsn: u64, now: Nanos) {
        self.coarse.push((key, lsn, None, false, now));
    }

    /// The `ALL` omen `key` was resolved: its window closes at the next poll.
    pub fn closing_coarse(&mut self, key: u64) {
        for w in self.coarse.iter_mut().filter(|w| w.0 == key) {
            w.3 = true;
        }
    }

    /// Close the windows whose omen was resolved, at `lsn` (read after their resolution).
    pub fn close_resolved(&mut self, lsn: u64, now: Nanos) {
        for w in self.coarse.iter_mut().filter(|w| w.3 && w.2.is_none()) {
            w.2 = Some(lsn);
            w.4 = now;
        }
    }

    /// Check a commit of `xid` at WAL position `lsn` that changed the tracked tables `tables`
    /// (by name); `ids` gives every root id each name has had (a table dropped and created
    /// again under the same name between a commit and its check keeps its old id too).
    pub fn check(
        &mut self,
        xid: u32,
        lsn: u64,
        tables: &[String],
        ids: &HashMap<String, Vec<u32>>,
    ) -> Verdict {
        let tracked: Vec<&String> = tables.iter().filter(|t| ids.contains_key(*t)).collect();
        if tracked.is_empty() {
            return Verdict::Covered;
        }
        if self
            .coarse
            .iter()
            .any(|(_, o, c, _, _)| *o <= lsn && c.is_none_or(|c| lsn <= c))
        {
            return Verdict::Covered;
        }
        let Some((tokens, _)) = self.announced.remove(&xid) else {
            return Verdict::Unannounced(tracked.into_iter().cloned().collect());
        };
        if tokens.contains(&Token::all()) {
            return Verdict::Covered;
        }
        let missing: Vec<String> = tracked
            .into_iter()
            .filter(|t| !ids[*t].iter().any(|r| tokens.contains(&Token::table(*r))))
            .cloned()
            .collect();
        if missing.is_empty() {
            Verdict::Covered
        } else {
            Verdict::Unannounced(missing)
        }
    }

    pub fn prune(&mut self, now: Nanos) {
        self.announced
            .retain(|_, (_, t)| now.saturating_sub(*t) < KEEP_NS);
        self.coarse
            .retain(|(_, _, c, _, t)| c.is_none() || now.saturating_sub(*t) < KEEP_NS);
    }
}

/// Parse a `pg_lsn` text (`16/B374D848`).
pub fn parse_lsn(s: &str) -> Option<u64> {
    let (hi, lo) = s.split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

/// The current WAL insert position.
pub async fn wal_lsn(c: &Client) -> Result<u64, tokio_postgres::Error> {
    let row = c
        .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
        .await?;
    Ok(parse_lsn(row.get::<_, &str>(0)).unwrap_or(0))
}

/// Create the slot if missing, then skip everything before now: commits of older epochs were
/// checked (or not) by the previous Sequencer, and the epoch fence made them visible or
/// aborted already.
pub async fn start(c: &Client, slot: &str) -> Result<(), tokio_postgres::Error> {
    c.execute(
        "SELECT pg_create_logical_replication_slot($1, 'test_decoding') \
         WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
        &[&slot],
    )
    .await?;
    c.execute(
        "SELECT pg_replication_slot_advance($1, pg_current_wal_lsn())",
        &[&slot],
    )
    .await?;
    Ok(())
}

/// Every relation whose changes count: tracked roots and their partitions, by the name
/// `test_decoding` prints (`schema.table`, quoted as needed), merged into `ids` (name → every
/// root id it has had).
pub async fn load_names(
    c: &Client,
    ids: &mut HashMap<String, Vec<u32>>,
) -> Result<(), tokio_postgres::Error> {
    for r in c
        .query(
            "SELECT quote_ident(n.nspname) || '.' || quote_ident(r.relname), t.id \
             FROM pressagio.tracked t \
             JOIN pg_class r ON r.oid = t.root OR coalesce(pg_partition_root(r.oid), 0) = t.root::oid \
             JOIN pg_namespace n ON n.oid = r.relnamespace",
            &[],
        )
        .await?
    {
        let v = ids.entry(r.get::<_, String>(0)).or_default();
        let id = r.get::<_, i32>(1) as u32;
        if !v.contains(&id) {
            v.push(id);
            if v.len() > 16 {
                v.remove(0);
            }
        }
    }
    Ok(())
}

/// One decoded commit: transaction id, commit WAL position, tables it changed.
#[derive(Debug, PartialEq, Eq)]
pub struct Commit {
    pub xid: u32,
    pub lsn: u64,
    pub tables: Vec<String>,
}

/// Fold `test_decoding` rows `(lsn, xid, data)` into commits with the tables they changed.
/// `open` carries the tables of transactions whose `COMMIT` is in a later batch.
pub fn fold(rows: &[(String, u32, String)], open: &mut HashMap<u32, Vec<String>>) -> Vec<Commit> {
    let mut out = Vec::new();
    for (lsn, xid, data) in rows {
        if let Some(rest) = data.strip_prefix("table ") {
            // `table public.kv: UPDATE: ...`
            let Some((name, _)) = rest.split_once(": ") else {
                continue;
            };
            let v = open.entry(*xid).or_default();
            if !v.iter().any(|t| t == name) {
                v.push(name.to_string());
            }
        } else if data.starts_with("COMMIT")
            && let Some(tables) = open.remove(xid)
        {
            out.push(Commit {
                xid: *xid,
                lsn: parse_lsn(lsn).unwrap_or(0),
                tables,
            });
        }
    }
    out
}

/// Consume what the slot has decoded since the last call.
pub async fn poll(
    c: &Client,
    slot: &str,
) -> Result<Vec<(String, u32, String)>, tokio_postgres::Error> {
    Ok(c.query(
        "SELECT lsn::text, xid::text::int8, data FROM pg_logical_slot_get_changes($1, NULL, 50000, \
         'include-xids', '1', 'skip-empty-xacts', '1')",
        &[&slot],
    )
    .await?
    .iter()
    .map(|r| {
        (
            r.get::<_, String>(0),
            r.get::<_, i64>(1) as u32,
            r.get::<_, String>(2),
        )
    })
    .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covered_unannounced_and_coarse() {
        let ids: HashMap<String, Vec<u32>> =
            [("a".to_string(), vec![1]), ("b".to_string(), vec![2, 3])].into();
        let t = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut l = Ledger::default();
        l.announce(7, &[Token::table(1), Token::pk(1, "3")], 0);
        assert_eq!(l.check(7, 100, &t(&["a"]), &ids), Verdict::Covered);
        // Consumed: the same xid again is not covered.
        assert_eq!(
            l.check(7, 101, &t(&["a"]), &ids),
            Verdict::Unannounced(t(&["a"]))
        );
        l.announce(8, &[Token::table(1)], 0);
        assert_eq!(
            l.check(8, 102, &t(&["a", "b"]), &ids),
            Verdict::Unannounced(t(&["b"]))
        );
        // An old id of a name still covers it; untracked tables never count.
        l.announce(10, &[Token::table(2)], 0);
        assert_eq!(l.check(10, 103, &t(&["b", "zz"]), &ids), Verdict::Covered);
        assert_eq!(l.check(11, 104, &t(&["zz"]), &ids), Verdict::Covered);
        l.announce(9, &[Token::all()], 0);
        assert_eq!(l.check(9, 103, &t(&["a", "b"]), &ids), Verdict::Covered);
        l.open_coarse(42, 200, 0);
        assert_eq!(l.check(50, 250, &t(&["a"]), &ids), Verdict::Covered);
        l.closing_coarse(42);
        l.close_resolved(300, 0);
        assert_eq!(l.check(51, 299, &t(&["a"]), &ids), Verdict::Covered);
        assert_eq!(
            l.check(52, 301, &t(&["a"]), &ids),
            Verdict::Unannounced(t(&["a"]))
        );
    }

    #[test]
    fn fold_test_decoding_rows() {
        let mut open = HashMap::new();
        let rows = vec![
            ("0/10".into(), 5, "BEGIN 5".into()),
            (
                "0/11".into(),
                5,
                "table public.kv: UPDATE: k[integer]:1 v[integer]:2".into(),
            ),
            (
                "0/12".into(),
                5,
                "table public.other: INSERT: a[integer]:1".into(),
            ),
        ];
        assert!(fold(&rows, &mut open).is_empty());
        let rows = vec![("0/20".into(), 5, "COMMIT 5".into())];
        assert_eq!(
            fold(&rows, &mut open),
            vec![Commit {
                xid: 5,
                lsn: 0x20,
                tables: vec!["public.kv".into(), "public.other".into()]
            }]
        );
        assert_eq!(parse_lsn("16/B374D848"), Some((0x16 << 32) | 0xB374_D848));
    }
}
