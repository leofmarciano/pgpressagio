//! Statement classification and the recognizer of the cacheable query class, on the PostgreSQL
//! parser.
//!
//! Everything here fails closed: a statement this module does not understand is classified as
//! [`Class::Coarse`] (or as a write when it is DML-like), and a query it cannot prove to be in
//! the cacheable class is never cached.

use pg_query::protobuf::{self, a_const, node::Node as N};

mod cacheable;
pub mod footprint_check;
pub use cacheable::{
    Bound, BoundOp, CacheableQuery, CanonInput, ColRef, ColumnInfo, Cond, Family, MAX_RANGE_TOKENS,
    MAX_VALUES, Param, QueryValue, RelationInfo, TableRef, TokenError, canonical_value,
    range_cover, recognize,
};

/// Classification of one statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Class {
    /// Provably read-only: a `SELECT` without writing CTE, `INTO` or functions outside the
    /// allowlist; `SHOW`; `EXPLAIN` without `ANALYZE`; `COPY ... TO STDOUT`.
    Read,
    /// Changes no data and needs no wrapping (`SET`, `LISTEN`, `LOCK`, `PREPARE`, cursors
    /// without `WITH HOLD`, ...). `redo_setup`: the statement may drop the Gate's session lock or
    /// prepared statements (`DISCARD`, `DEALLOCATE ALL`), so the Gate must redo its session setup.
    Harmless { redo_setup: bool },
    /// DML, or a `SELECT` that may write: in autocommit the Gate wraps it in a transaction.
    Write { redo_setup: bool },
    /// Transaction control.
    Txn { kind: TxnKind, has_options: bool },
    /// Coarse path (the whole database is the footprint): DDL, `CALL`, `DO`, `TRUNCATE`, 2PC, `COMMIT AND CHAIN`, SQL-level
    /// `EXECUTE`, `EXPLAIN ANALYZE`, `SELECT INTO`, cursors `WITH HOLD`, `COPY FROM`, and every statement
    /// this module does not know.
    Coarse,
    /// Refused: `SET`/`RESET` of `pressagio.*` or a `set_config` that could touch it.
    Forbidden(&'static str),
}

impl Class {
    /// Statements after which the Edge cannot prove the session state unchanged.
    pub fn may_change_session(&self) -> bool {
        !matches!(self, Class::Read | Class::Txn { .. })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnKind {
    Begin,
    Commit,
    Rollback,
    /// `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`.
    Savepoint,
}

/// Classify every statement of a query string. A string that does not parse is classified as
/// a single [`Class::Coarse`] statement (the server rejects it anyway). A statement that would
/// need a parameter check at `Bind` (see [`classify_with_guards`]) is [`Class::Forbidden`]
/// here: callers that cannot check parameters fail closed.
pub fn classify(sql: &str) -> Vec<Class> {
    let (classes, guards) = classify_with_guards(sql);
    if guards.is_empty() {
        return classes;
    }
    vec![Class::Forbidden("set_config with a non-literal name"); classes.len().max(1)]
}

/// Like [`classify`], and also the 0-based indexes of the parameters used as `set_config`
/// setting names. The caller must refuse the `Bind` if any of them is NULL or names a
/// `pressagio.*` setting ([`guarded_param_ok`]).
pub fn classify_with_guards(sql: &str) -> (Vec<Class>, Vec<usize>) {
    let Ok(parsed) = pg_query::parse(sql, pg_query::ParserOptions::DEFAULT) else {
        return (vec![Class::Coarse], vec![]);
    };
    let mut guards = Vec::new();
    let classes = parsed
        .protobuf
        .stmts
        .iter()
        .map(
            |raw| match raw.stmt.as_ref().and_then(|n| n.node.as_ref()) {
                Some(node) => match forbidden_anywhere(node) {
                    Some(why) => Class::Forbidden(why),
                    None => classify_node(node, &mut guards),
                },
                None => Class::Coarse,
            },
        )
        .collect();
    guards.sort_unstable();
    guards.dedup();
    (classes, guards)
}

/// A setting name the clients may not touch.
fn is_pressagio_setting(name: &str) -> bool {
    name.trim().to_ascii_lowercase().starts_with("pressagio")
}

/// Check a bound value of a guarded parameter (see [`classify_with_guards`]). Text and binary
/// formats of `text` are the same bytes.
pub fn guarded_param_ok(value: Option<&[u8]>) -> bool {
    match value {
        None => false,
        Some(v) => match std::str::from_utf8(v) {
            Ok(s) => !is_pressagio_setting(s),
            Err(_) => false,
        },
    }
}

/// Refusals that apply wherever the node appears in a statement: a
/// `SET`/`RESET` of a `pressagio.*` setting (also inside `CREATE FUNCTION ... SET`, `ALTER ROLE ... SET`,
/// `ALTER SYSTEM`), and prepared statement or cursor names with the proxies' reserved prefix.
fn forbidden_anywhere(node: &N) -> Option<&'static str> {
    for (r, _, _, _) in node.nodes() {
        match r {
            pg_query::NodeRef::VariableSetStmt(v) if is_pressagio_setting(&v.name) => {
                return Some("SET/RESET of a pressagio.* setting");
            }
            pg_query::NodeRef::PrepareStmt(p) if p.name.starts_with(RESERVED_PREFIX) => {
                return Some("prepared statement names starting with __prs_ are reserved");
            }
            pg_query::NodeRef::DeclareCursorStmt(d)
                if d.portalname.starts_with(RESERVED_PREFIX) =>
            {
                return Some("cursor names starting with __prs_ are reserved");
            }
            pg_query::NodeRef::ExecuteStmt(e) if e.name.starts_with(RESERVED_PREFIX) => {
                return Some("prepared statement names starting with __prs_ are reserved");
            }
            pg_query::NodeRef::DeallocateStmt(d) if d.name.starts_with(RESERVED_PREFIX) => {
                return Some("prepared statement names starting with __prs_ are reserved");
            }
            pg_query::NodeRef::FetchStmt(f) if f.portalname.starts_with(RESERVED_PREFIX) => {
                return Some("cursor names starting with __prs_ are reserved");
            }
            pg_query::NodeRef::ClosePortalStmt(c) if c.portalname.starts_with(RESERVED_PREFIX) => {
                return Some("cursor names starting with __prs_ are reserved");
            }
            _ => {}
        }
    }
    // The walker is cross-checked against the full dump (as for function calls): a setting
    // name under pressagio in a node the walker missed is refused as well.
    let dump = format!("{node:?}").to_ascii_lowercase();
    if dump.contains("variablesetstmt") && dump.contains("name: \"pressagio") {
        return Some("SET/RESET of a pressagio.* setting");
    }
    None
}

/// Builtin functions that never write data: every overload in `pg_catalog` is stable or
/// immutable (generated from PostgreSQL 18, see the file header), plus
/// [`VOLATILE_READ_FUNCTIONS`]. Any other function in a `SELECT` makes it a write for the Gate:
/// the allow-list fails closed.
const STABLE_FUNCTIONS: &str = include_str!("read_functions.txt");

/// Volatile builtins that have no effect on data (time, randomness, sleeping, sizes, WAL and
/// lock introspection, sequence reads).
const VOLATILE_READ_FUNCTIONS: &[&str] = &[
    "array_sample",
    "array_shuffle",
    "clock_timestamp",
    "currval",
    "gen_random_uuid",
    "lastval",
    "pg_blocking_pids",
    "pg_current_wal_flush_lsn",
    "pg_current_wal_insert_lsn",
    "pg_current_wal_lsn",
    "pg_database_size",
    "pg_get_wal_replay_pause_state",
    "pg_indexes_size",
    "pg_is_in_recovery",
    "pg_is_wal_replay_paused",
    "pg_jit_available",
    "pg_last_wal_receive_lsn",
    "pg_last_wal_replay_lsn",
    "pg_last_xact_replay_timestamp",
    "pg_lock_status",
    "pg_notification_queue_usage",
    "pg_partition_ancestors",
    "pg_partition_tree",
    "pg_relation_size",
    "pg_safe_snapshot_blocking_pids",
    "pg_sequence_last_value",
    "pg_sleep",
    "pg_sleep_for",
    "pg_sleep_until",
    "pg_table_size",
    "pg_tablespace_size",
    "pg_total_relation_size",
    "pg_xact_commit_timestamp",
    "pg_xact_status",
    "random",
    "random_normal",
    "timeofday",
    "txid_status",
    "uuidv4",
    "uuidv7",
];

/// Whether `name` (lower case, without schema) is a builtin that never writes data.
pub fn is_read_function(name: &str) -> bool {
    use std::sync::OnceLock;
    static SET: OnceLock<std::collections::HashSet<&'static str>> = OnceLock::new();
    let set = SET.get_or_init(|| {
        STABLE_FUNCTIONS
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .chain(VOLATILE_READ_FUNCTIONS.iter().copied())
            .collect()
    });
    set.contains(name)
}

/// Prefix of the statement and portal names the proxies use for their own statements. Clients
/// may not use it (the proxies create and close such names inside their own message flights).
pub const RESERVED_PREFIX: &str = "__prs_";

/// Functions that drop the Gate's session lock (the Gate must redo its session setup
/// afterwards).
const UNLOCK_FUNCTIONS: &[&str] = &[
    "pg_advisory_unlock",
    "pg_advisory_unlock_shared",
    "pg_advisory_unlock_all",
];

fn func_name(f: &protobuf::FuncCall) -> Option<String> {
    let parts: Vec<&str> = f
        .funcname
        .iter()
        .filter_map(|n| match n.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect();
    match parts.as_slice() {
        // Case-sensitive: the parser folds unquoted names; a quoted "LOWER" is another function.
        [name] => Some(name.to_string()),
        ["pg_catalog", name] => Some(name.to_string()),
        _ => None,
    }
}

struct FnScan {
    read_only: bool,
    unlocks: bool,
    forbidden: Option<&'static str>,
    /// `set_config($n, ...)`: 0-based indexes of the parameters used as setting names. They
    /// must be checked at `Bind` (a name under `pressagio.` is refused).
    name_params: Vec<usize>,
}

/// `$n` or `$n::text`-like casts of it: the parameter index (0-based).
fn param_index(n: &N) -> Option<usize> {
    match n {
        N::ParamRef(p) if p.number >= 1 => Some(p.number as usize - 1),
        N::TypeCast(tc) => param_index(tc.arg.as_ref()?.node.as_ref()?),
        _ => None,
    }
}

/// Scan a statement subtree for function calls. The node walker of `pg_query` is
/// cross-checked against a count of `FuncCall` nodes in the full tree dump; any mismatch is
/// treated as an unknown, possibly writing and unlocking, function (fail closed).
fn scan_functions(node: &N) -> FnScan {
    let dump = format!("{node:?}");
    let expected = dump.matches("FuncCall {").count();
    let mut seen = 0usize;
    let mut s = FnScan {
        read_only: true,
        unlocks: false,
        forbidden: None,
        name_params: Vec::new(),
    };
    for (r, _, _, _) in node.nodes() {
        if let pg_query::NodeRef::FuncCall(f) = r {
            seen += 1;
            match func_name(f) {
                Some(name) if name == "set_config" => {
                    s.read_only = false;
                    match f.args.first().and_then(|a| a.node.as_ref()) {
                        Some(N::AConst(c)) => match &c.val {
                            Some(a_const::Val::Sval(v)) if !is_pressagio_setting(&v.sval) => {}
                            _ => s.forbidden = Some("set_config of a pressagio.* setting"),
                        },
                        Some(n) => match param_index(n) {
                            Some(i) => s.name_params.push(i),
                            None => s.forbidden = Some("set_config with a non-literal name"),
                        },
                        None => s.forbidden = Some("set_config with a non-literal name"),
                    }
                }
                Some(name) if UNLOCK_FUNCTIONS.contains(&name.as_str()) => {
                    s.read_only = false;
                    s.unlocks = true;
                }
                Some(name) if is_read_function(&name) => {}
                _ => s.read_only = false,
            }
        }
    }
    if seen != expected {
        s.read_only = false;
        s.unlocks = true;
    }
    s
}

fn dump_has(node: &N, needles: &[&str]) -> bool {
    let dump = format!("{node:?}");
    needles.iter().any(|k| dump.contains(k))
}

const WRITING_NODES: &[&str] = &["InsertStmt(", "UpdateStmt(", "DeleteStmt(", "MergeStmt("];

fn classify_node(node: &N, guards: &mut Vec<usize>) -> Class {
    match node {
        N::SelectStmt(_) => {
            let s = scan_functions(node);
            if let Some(f) = s.forbidden {
                return Class::Forbidden(f);
            }
            guards.extend(&s.name_params);
            if dump_has(node, &["into_clause: Some("]) {
                return Class::Coarse;
            }
            if dump_has(node, WRITING_NODES) || !s.read_only {
                return Class::Write {
                    redo_setup: s.unlocks,
                };
            }
            Class::Read
        }
        N::InsertStmt(_) | N::UpdateStmt(_) | N::DeleteStmt(_) | N::MergeStmt(_) => {
            let s = scan_functions(node);
            if let Some(f) = s.forbidden {
                return Class::Forbidden(f);
            }
            guards.extend(&s.name_params);
            if dump_has(node, &["into_clause: Some("]) {
                return Class::Coarse;
            }
            Class::Write {
                redo_setup: s.unlocks,
            }
        }
        N::TransactionStmt(t) => {
            use protobuf::TransactionStmtKind as K;
            let has_options = !t.options.is_empty();
            let kind = match K::try_from(t.kind).unwrap_or(K::Undefined) {
                K::TransStmtBegin | K::TransStmtStart => TxnKind::Begin,
                K::TransStmtCommit if !t.chain => TxnKind::Commit,
                K::TransStmtRollback if !t.chain => TxnKind::Rollback,
                K::TransStmtSavepoint | K::TransStmtRelease | K::TransStmtRollbackTo => {
                    TxnKind::Savepoint
                }
                // COMMIT/ROLLBACK AND CHAIN, 2PC and anything unknown.
                _ => return Class::Coarse,
            };
            Class::Txn { kind, has_options }
        }
        N::VariableSetStmt(v) => {
            use protobuf::VariableSetKind as K;
            match K::try_from(v.kind).unwrap_or(K::Undefined) {
                K::Undefined => Class::Coarse,
                // RESET ALL restores the Gate's mark from the startup packet.
                _ => Class::Harmless { redo_setup: false },
            }
        }
        N::VariableShowStmt(_) => Class::Read,
        // DISCARD ALL releases advisory locks and prepared statements.
        N::DiscardStmt(_) => Class::Harmless { redo_setup: true },
        N::DeallocateStmt(d) => Class::Harmless {
            redo_setup: d.isall || d.name.is_empty(),
        },
        N::PrepareStmt(p) => match p.query.as_ref().and_then(|q| q.node.as_ref()) {
            // PREPARE only plans; the statement runs on EXECUTE, which is coarse.
            Some(inner) => match classify_node(inner, guards) {
                Class::Forbidden(f) => Class::Forbidden(f),
                _ => Class::Harmless { redo_setup: false },
            },
            None => Class::Coarse,
        },
        N::ListenStmt(_) | N::UnlistenStmt(_) | N::NotifyStmt(_) | N::LockStmt(_) => {
            Class::Harmless { redo_setup: false }
        }
        N::DeclareCursorStmt(d) => {
            const CURSOR_OPT_HOLD: i32 = 0x0020;
            if d.options & CURSOR_OPT_HOLD != 0 {
                return Class::Coarse;
            }
            match d.query.as_ref().and_then(|q| q.node.as_ref()) {
                Some(inner) => match classify_node(inner, guards) {
                    Class::Read => Class::Harmless { redo_setup: false },
                    other => other,
                },
                None => Class::Coarse,
            }
        }
        N::FetchStmt(_) | N::ClosePortalStmt(_) => Class::Harmless { redo_setup: false },
        N::ExplainStmt(e) => {
            let analyze = e.options.iter().any(|o| match o.node.as_ref() {
                Some(N::DefElem(d)) => d.defname.eq_ignore_ascii_case("analyze"),
                _ => false,
            });
            if analyze {
                return Class::Coarse;
            }
            match e.query.as_ref().and_then(|q| q.node.as_ref()) {
                Some(inner) => match classify_node(inner, guards) {
                    Class::Forbidden(f) => Class::Forbidden(f),
                    _ => Class::Read,
                },
                None => Class::Coarse,
            }
        }
        N::CopyStmt(c) => {
            if c.is_from {
                // Coarse, not Write: the autocommit wrap pipelines its seal after the
                // client's group, which would land inside the server's CopyIn state.
                return Class::Coarse;
            }
            match c.query.as_ref().and_then(|q| q.node.as_ref()) {
                None => Class::Read,
                Some(inner) => match classify_node(inner, guards) {
                    Class::Read => Class::Read,
                    Class::Forbidden(f) => Class::Forbidden(f),
                    Class::Write { redo_setup } => Class::Write { redo_setup },
                    _ => Class::Coarse,
                },
            }
        }
        _ => Class::Coarse,
    }
}

/// The statement with its literal constants replaced by parameters (`$n`, numbered after any
/// parameter it already has), or `None` when it has no constant or does not parse. Statements
/// that differ only in their constants have the same shape, and the same tables: the Edge
/// resolves a literal statement's relations (`ANALYZE`) through its shape, once for every
/// literal value, as it does for a prepared statement and all its parameter values. The cache
/// key and the tokens still come from the statement itself.
pub fn literal_shape(sql: &str) -> Option<String> {
    let shape = pg_query::normalize(sql).ok()?;
    (shape != sql).then_some(shape)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_shapes() {
        let shape = |q: &str| literal_shape(q);
        assert_eq!(
            shape("SELECT c FROM sbtest1 WHERE id=5032").as_deref(),
            Some("SELECT c FROM sbtest1 WHERE id=$1")
        );
        // Two statements that differ only in their constants share a shape.
        assert_eq!(
            shape("SELECT c FROM sbtest1 WHERE id BETWEEN 1 AND 100 ORDER BY c"),
            shape("SELECT c FROM sbtest1 WHERE id BETWEEN 7 AND 9 ORDER BY c"),
        );
        // Parameters already present keep their numbers; new ones come after them.
        assert_eq!(
            shape("SELECT c FROM t WHERE id = $1 AND k = 7").as_deref(),
            Some("SELECT c FROM t WHERE id = $1 AND k = $2")
        );
        // An ordinal `ORDER BY` is not a constant.
        assert_eq!(
            shape("SELECT a FROM t WHERE s = 'x' ORDER BY 1").as_deref(),
            Some("SELECT a FROM t WHERE s = $1 ORDER BY 1")
        );
        assert_eq!(shape("SELECT c FROM t WHERE id = $1"), None);
        assert_eq!(shape("SELECT c FROM t WHERE"), None);
        // Same tables as the statement itself.
        let q = "SELECT a.c FROM s.t a JOIN u ON u.id = a.id WHERE a.k = 3 AND u.s = 'v'";
        let tables = |q: &str| recognize(q).map(|r| r.tables);
        assert_eq!(tables(&shape(q).unwrap()), tables(q));
        assert!(tables(q).is_some());
    }

    fn one(sql: &str) -> Class {
        let v = classify(sql);
        assert_eq!(v.len(), 1, "{sql}");
        v.into_iter().next().unwrap()
    }

    const W: Class = Class::Write { redo_setup: false };

    #[test]
    fn classification() {
        assert_eq!(one("select * from t where id = $1"), Class::Read);
        assert_eq!(one("select count(*) from t"), Class::Read);
        assert_eq!(one("select * from t for update"), Class::Read);
        assert_eq!(one("select nextval('s')"), W);
        assert_eq!(one("select f(x) from t"), W);
        assert_eq!(one("select * from generate_series(1, f(2))"), W);
        assert_eq!(
            one("with x as (insert into t values (1) returning *) select * from x"),
            W
        );
        assert_eq!(one("select * from t where id in (select g(1))"), W);
        assert_eq!(one("select * into t2 from t"), Class::Coarse);
        assert_eq!(one("update t set a = 1"), W);
        assert_eq!(one("insert into t select * from u"), W);
        assert_eq!(one("copy t from stdin"), Class::Coarse);
        assert_eq!(one("copy t to stdout"), Class::Read);
        assert_eq!(
            one("begin"),
            Class::Txn {
                kind: TxnKind::Begin,
                has_options: false
            }
        );
        assert_eq!(
            one("start transaction isolation level serializable"),
            Class::Txn {
                kind: TxnKind::Begin,
                has_options: true
            }
        );
        assert_eq!(
            one("end"),
            Class::Txn {
                kind: TxnKind::Commit,
                has_options: false
            }
        );
        assert_eq!(one("commit and chain"), Class::Coarse);
        assert_eq!(one("prepare transaction 'x'"), Class::Coarse);
        assert_eq!(one("commit prepared 'x'"), Class::Coarse);
        assert_eq!(one("create table x (a int)"), Class::Coarse);
        assert_eq!(one("truncate t"), Class::Coarse);
        assert_eq!(one("call p()"), Class::Coarse);
        assert_eq!(one("do $$ begin end $$"), Class::Coarse);
        assert_eq!(one("execute s(1)"), Class::Coarse);
        assert_eq!(one("explain analyze select 1"), Class::Coarse);
        assert_eq!(one("explain select 1"), Class::Read);
        assert!(matches!(one("set pressagio.fp = ''"), Class::Forbidden(_)));
        assert!(matches!(one("reset pressagio.gate"), Class::Forbidden(_)));
        assert!(matches!(
            one("select set_config('pressagio.fp', '', true)"),
            Class::Forbidden(_)
        ));
        assert!(matches!(
            one("select set_config($1, '', true)"),
            Class::Forbidden(_)
        ));
        assert_eq!(one("select set_config('search_path', 'x', false)"), W);
        assert_eq!(
            one("select pg_advisory_unlock_all()"),
            Class::Write { redo_setup: true }
        );
        assert_eq!(one("discard all"), Class::Harmless { redo_setup: true });
        assert_eq!(one("deallocate all"), Class::Harmless { redo_setup: true });
        assert_eq!(
            one("set search_path = x"),
            Class::Harmless { redo_setup: false }
        );
        assert_eq!(
            one("declare c cursor with hold for select 1"),
            Class::Coarse
        );
        assert_eq!(one("not sql at all"), Class::Coarse);
        assert_eq!(classify("begin; update t set a = 1; commit").len(), 3);
        // Read-only builtins (generated allow-list) are reads; unknown functions are writes.
        assert_eq!(one("select repeat('xyz', 12)"), Class::Read);
        assert_eq!(one("select pg_sleep(0.1)"), Class::Read);
        assert_eq!(
            one("select pg_catalog.lower(name), now() from t"),
            Class::Read
        );
        assert_eq!(one("select \"LOWER\"(name) from t"), W);
        assert_eq!(one("select public.lower(name) from t"), W);
        assert_eq!(one("select nextval('s')"), W);
        assert_eq!(
            one("select query_to_xml('delete from t', true, true, '')"),
            W
        );
        // Parameterized set_config: refused by `classify`, guarded by `classify_with_guards`.
        assert_eq!(
            classify_with_guards("select set_config($1, $2, false)"),
            (vec![W], vec![0])
        );
        assert_eq!(
            classify_with_guards("select set_config($2::text, 'x', true)"),
            (vec![W], vec![1])
        );
        assert!(guarded_param_ok(Some(b"search_path")));
        assert!(!guarded_param_ok(Some(b"pressagio.fp")));
        assert!(!guarded_param_ok(Some(b" PRESSAGIO.armed")));
        assert!(!guarded_param_ok(None));
        assert!(matches!(
            one("select set_config('a' || $1, 'x', true)"),
            Class::Forbidden(_)
        ));
        // pressagio.* in any SET clause, and the proxies' reserved names.
        for sql in [
            "create function f() returns void language sql set pressagio.fp = '' as 'select 1'",
            "alter function f() set pressagio.armed = 'on'",
            "alter role r set pressagio.gate = '1'",
            "alter database d set pressagio.gate = '1'",
            "alter system set pressagio.armed = 'on'",
            "set local PRESSAGIO.armed = 'on'",
            "prepare __prs_seal as select 1",
            "declare __prs_p cursor for select 1",
            "execute __prs_o",
            "deallocate __prs_o",
            "fetch 1 from __prs_o",
            "close __prs_o",
        ] {
            assert!(matches!(one(sql), Class::Forbidden(_)), "{sql}");
        }
        assert_eq!(
            one("prepare s1 as select 1"),
            Class::Harmless { redo_setup: false }
        );
        assert_eq!(
            one("select pg_my_temp_schema()::int8, current_setting('search_path'), current_user"),
            Class::Read
        );
    }
}
