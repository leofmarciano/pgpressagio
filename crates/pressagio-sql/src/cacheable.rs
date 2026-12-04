//! The cacheable query class: one `SELECT` over tracked tables joined by inner joins, with columns, `*` and the
//! aggregates `count/sum/min/max/avg` in the target list, a `WHERE` made of comparisons
//! between columns and parameters or literals, optional `GROUP BY`/`ORDER BY` columns and
//! `LIMIT`/`OFFSET`. Tokens, per table of the query:
//!
//! * `PK(R, v)` for every `v` when the primary key is compared with `=` or `IN`;
//! * else `COL(R, c, v)` for a tracked column (the scope column, e.g. `tenant_id`), again with
//!   `=` or `IN`;
//! * where those values come through an inner-join equality `R.a = S.b` from a constant on
//!   the other side, they are propagated;
//! * else, for a range column (`pressagio.track(..., ranges => ...)`) bounded by `<`, `<=`,
//!   `>`, `>=` or `BETWEEN`, the base-16 dyadic blocks covering the interval (at most 64
//!   tokens, widened level by level);
//! * else `TABLE(R)`.
//!
//! Every other conjunct (including `OR`, `NOT`, `<>`, `NOT IN`, `IS NULL`) is a filter: it may
//! only make the result depend on fewer rows, so it never adds tokens; its values are still
//! checked. Anything else is outside the class and is never cached. Outer joins, subqueries,
//! `DISTINCT`, `HAVING`, window functions and set operations are outside it.
//!
//! The relations themselves are resolved by the Gate (`ANALYZE` RPC, `EXPLAIN (GENERIC_PLAN)`):
//! this module only sees names.

use std::collections::HashMap;

use pg_query::protobuf::{self, a_const, node::Node as N};
use pressagio_core::token::{Token, canonical_bool, canonical_int, canonical_uuid, range_image};

use crate::footprint_check::{Mutation, mutated};

/// Largest `IN` list (and propagated value set) that yields fine tokens; longer lists fall
/// back to the next rule.
pub const MAX_VALUES: usize = 64;
/// Largest dyadic cover; an interval that needs more tokens is widened to the next level.
pub const MAX_RANGE_TOKENS: u64 = 64;

/// A recognized query of the cacheable class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheableQuery {
    /// The tables of `FROM`, in order; `ANALYZE` resolves them in the same order.
    pub tables: Vec<TableRef>,
    /// `column = value` and `column IN (values)` conjuncts of the top-level `WHERE`.
    pub conds: Vec<Cond>,
    /// Bounds of top-level conjuncts (`<`, `<=`, `>`, `>=`, `BETWEEN`).
    pub bounds: Vec<Bound>,
    /// Inner-join equalities `a = b` between columns (from `ON` or `WHERE`).
    pub joins: Vec<(ColRef, ColRef)>,
    /// Every column compared with a value anywhere in the `WHERE` (its value is checked).
    pub filters: Vec<(ColRef, QueryValue)>,
    /// Every column named anywhere in the query (must exist).
    pub columns: Vec<ColRef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRef {
    pub schema: Option<String>,
    pub relation: String,
    pub alias: Option<String>,
}

impl TableRef {
    /// The name the query uses for it.
    fn visible(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.relation)
    }
}

/// A column; `table` is `None` when unqualified in a query with several tables (resolved
/// against the relations: it must belong to exactly one).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColRef {
    pub table: Option<usize>,
    pub column: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cond {
    pub col: ColRef,
    pub values: Vec<QueryValue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundOp {
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    pub col: ColRef,
    pub op: BoundOp,
    pub value: QueryValue,
}

/// A value compared with a column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryValue {
    /// `$n` (0-based index), with the family of an explicit cast, if any.
    Param(usize, Option<Family>),
    Int(i64, Option<Family>),
    Str(String, Option<Family>),
}

/// Type families with fine-grained tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Family {
    Int,
    Text,
    Uuid,
    Bool,
}

impl Family {
    pub fn of_oid(oid: u32) -> Option<Family> {
        match oid {
            20 | 21 | 23 => Some(Family::Int),
            25 | 1043 => Some(Family::Text),
            2950 => Some(Family::Uuid),
            16 => Some(Family::Bool),
            _ => None,
        }
    }
    fn of_type_name(t: &protobuf::TypeName) -> Option<Family> {
        if !t.typmods.is_empty() || !t.array_bounds.is_empty() || t.setof || t.pct_type {
            return None;
        }
        let last = t.names.last().and_then(|n| match n.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })?;
        match last {
            "int2" | "int4" | "int8" | "smallint" | "integer" | "int" | "bigint" => {
                Some(Family::Int)
            }
            "text" | "varchar" => Some(Family::Text),
            "uuid" => Some(Family::Uuid),
            "bool" | "boolean" => Some(Family::Bool),
            _ => None,
        }
    }
}

/// Date and time types: their text input accepts relative values (`now`, `today`, ...),
/// so their meaning depends on when they are evaluated: they are refused.
fn is_datetime(oid: u32) -> bool {
    matches!(oid, 1082 | 1083 | 1114 | 1184 | 1266)
}

/// What the Gate reports about one relation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelationInfo {
    /// Logical id of the tracked root (`pressagio.tracked.id`).
    pub root_id: u32,
    pub columns: Vec<ColumnInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnInfo {
    pub name: String,
    pub type_oid: u32,
    /// The single-column primary key with a fine type.
    pub is_pk: bool,
    /// Declared with `pressagio.track(..., columns => ...)`.
    pub tracked: bool,
    /// Deterministic collation (text columns).
    pub deterministic: bool,
    /// Declared with `pressagio.track(..., ranges => ...)` (integer columns).
    pub range: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokenError {
    UnknownColumn(String),
    AmbiguousColumn(String),
    NullParam,
    MissingParam,
    NotCanonical,
    /// `ANALYZE` returned a different number of relations than the query has tables.
    Relations,
}

fn names(c: &protobuf::ColumnRef) -> Option<Vec<&str>> {
    c.fields
        .iter()
        .map(|f| match f.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect()
}

fn value(n: &N) -> Option<QueryValue> {
    match n {
        N::ParamRef(p) if p.number >= 1 => Some(QueryValue::Param(p.number as usize - 1, None)),
        N::AConst(c) => match c.val.as_ref()? {
            a_const::Val::Ival(i) => Some(QueryValue::Int(i.ival as i64, None)),
            // Integer literals beyond 32 bits arrive as `Fval`.
            a_const::Val::Fval(f) if f.fval.bytes().all(|b| b.is_ascii_digit()) => {
                Some(QueryValue::Int(f.fval.parse().ok()?, None))
            }
            a_const::Val::Sval(s) => Some(QueryValue::Str(s.sval.clone(), None)),
            _ => None,
        },
        N::TypeCast(tc) => {
            let fam = Family::of_type_name(tc.type_name.as_ref()?)?;
            match value(tc.arg.as_ref()?.node.as_ref()?)? {
                QueryValue::Param(i, None) => Some(QueryValue::Param(i, Some(fam))),
                QueryValue::Int(v, None) => Some(QueryValue::Int(v, Some(fam))),
                QueryValue::Str(v, None) => Some(QueryValue::Str(v, Some(fam))),
                _ => None,
            }
        }
        _ => None,
    }
}

fn limit_ok(n: &Option<Box<protobuf::Node>>) -> bool {
    match n.as_ref().and_then(|b| b.node.as_ref()) {
        None => true,
        Some(N::ParamRef(_)) => true,
        Some(N::AConst(c)) => matches!(c.val, Some(a_const::Val::Ival(_))),
        _ => false,
    }
}

struct Ctx {
    tables: Vec<TableRef>,
    conds: Vec<Cond>,
    bounds: Vec<Bound>,
    joins: Vec<(ColRef, ColRef)>,
    filters: Vec<(ColRef, QueryValue)>,
    columns: Vec<ColRef>,
}

impl Ctx {
    fn table_of(&self, name: &str) -> Option<usize> {
        let mut it = self
            .tables
            .iter()
            .enumerate()
            .filter(|(_, t)| t.visible() == name);
        let (i, _) = it.next()?;
        it.next().is_none().then_some(i)
    }

    fn col(&mut self, c: &protobuf::ColumnRef) -> Option<ColRef> {
        let r = match names(c)?.as_slice() {
            [col] => ColRef {
                table: (self.tables.len() == 1).then_some(0),
                column: col.to_string(),
            },
            [q, col] => ColRef {
                table: Some(self.table_of(q)?),
                column: col.to_string(),
            },
            _ => return None,
        };
        self.columns.push(r.clone());
        Some(r)
    }

    /// `FROM` items: tables and inner joins (their `ON` conditions are queued as conjuncts).
    fn add_from_item<'a>(&mut self, n: &'a N, quals: &mut Vec<&'a N>) -> Option<()> {
        match n {
            N::RangeVar(rv) => {
                if !rv.catalogname.is_empty() || !rv.inh || rv.relpersistence != "p" {
                    return None;
                }
                if rv.alias.as_ref().is_some_and(|a| !a.colnames.is_empty()) {
                    return None;
                }
                let t = TableRef {
                    schema: (!rv.schemaname.is_empty()).then(|| rv.schemaname.clone()),
                    relation: rv.relname.clone(),
                    alias: rv.alias.as_ref().map(|a| a.aliasname.clone()),
                };
                // The same visible name twice is an error on the server; refuse it here.
                if self.tables.iter().any(|x| x.visible() == t.visible()) {
                    return None;
                }
                self.tables.push(t);
                Some(())
            }
            N::JoinExpr(j) => {
                if j.jointype != protobuf::JoinType::JoinInner as i32
                    || j.is_natural
                    || !j.using_clause.is_empty()
                    || j.alias.is_some()
                    || j.join_using_alias.is_some()
                {
                    return None;
                }
                self.add_from_item(j.larg.as_ref()?.node.as_ref()?, quals)?;
                self.add_from_item(j.rarg.as_ref()?.node.as_ref()?, quals)?;
                if let Some(q) = j.quals.as_ref() {
                    quals.push(q.node.as_ref()?);
                }
                Some(())
            }
            _ => None,
        }
    }

    /// One side of a comparison: a column or a value.
    fn side(&mut self, n: &N) -> Option<Side> {
        match n {
            N::ColumnRef(c) => Some(Side::Col(self.col(c)?)),
            v => Some(Side::Val(value(v)?)),
        }
    }

    /// A conjunct of the top-level `WHERE` (or of a join's `ON`).
    fn conjunct(&mut self, n: &N) -> Option<()> {
        match n {
            N::BoolExpr(b) if b.boolop == protobuf::BoolExprType::AndExpr as i32 => {
                for a in &b.args {
                    self.conjunct(a.node.as_ref()?)?;
                }
                Some(())
            }
            N::AExpr(a) if a.kind == protobuf::AExprKind::AexprOp as i32 => {
                let op = op_name(a)?;
                if !matches!(op, "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=") {
                    return None;
                }
                let l = self.side(a.lexpr.as_ref()?.node.as_ref()?)?;
                let r = self.side(a.rexpr.as_ref()?.node.as_ref()?)?;
                match (l, r) {
                    (Side::Col(x), Side::Col(y)) => {
                        if op == "=" {
                            self.joins.push((x, y));
                        }
                    }
                    (Side::Col(c), Side::Val(v)) => self.compare(c, op, v, false),
                    (Side::Val(v), Side::Col(c)) => self.compare(c, op, v, true),
                    (Side::Val(_), Side::Val(_)) => return None,
                }
                Some(())
            }
            N::AExpr(a) if a.kind == protobuf::AExprKind::AexprIn as i32 => {
                let op = op_name(a)?;
                let N::ColumnRef(c) = a.lexpr.as_ref()?.node.as_ref()? else {
                    return None;
                };
                let col = self.col(c)?;
                let N::List(list) = a.rexpr.as_ref()?.node.as_ref()? else {
                    return None;
                };
                let mut values = Vec::new();
                for item in &list.items {
                    let v = value(item.node.as_ref()?)?;
                    self.filters.push((col.clone(), v.clone()));
                    values.push(v);
                }
                match op {
                    "=" => self.conds.push(Cond { col, values }),
                    "<>" => {}
                    _ => return None,
                }
                Some(())
            }
            N::AExpr(a)
                if a.kind == protobuf::AExprKind::AexprBetween as i32
                    || a.kind == protobuf::AExprKind::AexprNotBetween as i32 =>
            {
                let N::ColumnRef(c) = a.lexpr.as_ref()?.node.as_ref()? else {
                    return None;
                };
                let col = self.col(c)?;
                let N::List(list) = a.rexpr.as_ref()?.node.as_ref()? else {
                    return None;
                };
                let [lo, hi] = list.items.as_slice() else {
                    return None;
                };
                let (lo, hi) = (value(lo.node.as_ref()?)?, value(hi.node.as_ref()?)?);
                self.filters.push((col.clone(), lo.clone()));
                self.filters.push((col.clone(), hi.clone()));
                if a.kind == protobuf::AExprKind::AexprBetween as i32 {
                    self.bounds.push(Bound {
                        col: col.clone(),
                        op: BoundOp::Ge,
                        value: lo,
                    });
                    self.bounds.push(Bound {
                        col,
                        op: BoundOp::Le,
                        value: hi,
                    });
                }
                Some(())
            }
            // OR / NOT and nested comparisons: a filter only.
            N::BoolExpr(_) | N::NullTest(_) => self.filter(n),
            _ => None,
        }
    }

    fn compare(&mut self, c: ColRef, op: &str, v: QueryValue, flipped: bool) {
        self.filters.push((c.clone(), v.clone()));
        let op = match (op, flipped) {
            ("=", _) => {
                self.conds.push(Cond {
                    col: c,
                    values: vec![v],
                });
                return;
            }
            (">", false) | ("<", true) => BoundOp::Gt,
            (">=", false) | ("<=", true) => BoundOp::Ge,
            ("<", false) | (">", true) => BoundOp::Lt,
            ("<=", false) | (">=", true) => BoundOp::Le,
            _ => return,
        };
        self.bounds.push(Bound {
            col: c,
            op,
            value: v,
        });
    }

    /// A subtree that only filters rows: boolean combinations of comparisons between columns
    /// and values, and null tests. Its values are still checked.
    fn filter(&mut self, n: &N) -> Option<()> {
        match n {
            N::BoolExpr(b) => {
                for a in &b.args {
                    self.filter(a.node.as_ref()?)?;
                }
                Some(())
            }
            N::NullTest(t) => match t.arg.as_ref()?.node.as_ref()? {
                N::ColumnRef(c) => self.col(c).map(|_| ()),
                _ => None,
            },
            N::AExpr(a)
                if a.kind == protobuf::AExprKind::AexprOp as i32
                    || a.kind == protobuf::AExprKind::AexprIn as i32 =>
            {
                let op = op_name(a)?;
                if !matches!(op, "=" | "<" | ">" | "<=" | ">=" | "<>" | "!=") {
                    return None;
                }
                let mut sides = Vec::new();
                for e in [a.lexpr.as_ref(), a.rexpr.as_ref()] {
                    match e?.node.as_ref()? {
                        N::List(l) => {
                            for i in &l.items {
                                sides.push(Side::Val(value(i.node.as_ref()?)?));
                            }
                        }
                        other => sides.push(self.side(other)?),
                    }
                }
                let cols: Vec<ColRef> = sides
                    .iter()
                    .filter_map(|s| match s {
                        Side::Col(c) => Some(c.clone()),
                        Side::Val(_) => None,
                    })
                    .collect();
                let [col] = cols.as_slice() else {
                    // Column against column, or values only: comparisons between columns are
                    // fine; values only are not.
                    return (cols.len() == 2 && sides.len() == 2).then_some(());
                };
                for s in sides {
                    if let Side::Val(v) = s {
                        self.filters.push((col.clone(), v));
                    }
                }
                Some(())
            }
            _ => None,
        }
    }
}

enum Side {
    Col(ColRef),
    Val(QueryValue),
}

fn op_name(a: &protobuf::AExpr) -> Option<&str> {
    match a.name.as_slice() {
        [n] => match n.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// An aggregate allowed in the target list: `count(*)`, or `count/sum/min/max/avg` of one
/// column, without `DISTINCT`, `FILTER`, `ORDER BY` or `OVER`.
fn aggregate(cx: &mut Ctx, f: &protobuf::FuncCall) -> Option<()> {
    let name: Vec<&str> = f
        .funcname
        .iter()
        .map(|n| match n.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect::<Option<_>>()?;
    let name = match name.as_slice() {
        [n] | ["pg_catalog", n] => *n,
        _ => return None,
    };
    if !matches!(name, "count" | "sum" | "min" | "max" | "avg")
        || !f.agg_order.is_empty()
        || f.agg_filter.is_some()
        || f.over.is_some()
        || f.agg_within_group
        || f.agg_distinct
        || f.func_variadic
    {
        return None;
    }
    if f.agg_star {
        return (name == "count" && f.args.is_empty()).then_some(());
    }
    let [arg] = f.args.as_slice() else {
        return None;
    };
    let N::ColumnRef(c) = arg.node.as_ref()? else {
        return None;
    };
    if matches!(
        c.fields.last().and_then(|f| f.node.as_ref()),
        Some(N::AStar(_))
    ) {
        return None;
    }
    cx.col(c).map(|_| ())
}

/// Recognize a query of the cacheable class. `None`: outside the class (never cached).
pub fn recognize(sql: &str) -> Option<CacheableQuery> {
    let parsed = pg_query::parse(sql, pg_query::ParserOptions::DEFAULT).ok()?;
    let [raw] = parsed.protobuf.stmts.as_slice() else {
        return None;
    };
    let Some(N::SelectStmt(s)) = raw.stmt.as_ref()?.node.as_ref() else {
        return None;
    };
    if s.op != protobuf::SetOperation::SetopNone as i32
        || s.larg.is_some()
        || s.rarg.is_some()
        || s.into_clause.is_some()
        || s.with_clause.is_some()
        || !s.locking_clause.is_empty()
        || !s.values_lists.is_empty()
        || !s.distinct_clause.is_empty()
        || s.group_distinct
        || s.having_clause.is_some()
        || !s.window_clause.is_empty()
        || s.limit_option > protobuf::LimitOption::Count as i32
        || !limit_ok(&s.limit_count)
        || !limit_ok(&s.limit_offset)
        || s.from_clause.is_empty()
    {
        return None;
    }
    let mut cx = Ctx {
        tables: Vec::new(),
        conds: Vec::new(),
        bounds: Vec::new(),
        joins: Vec::new(),
        filters: Vec::new(),
        columns: Vec::new(),
    };
    let mut quals = Vec::new();
    for f in &s.from_clause {
        cx.add_from_item(f.node.as_ref()?, &mut quals)?;
    }
    for t in &s.target_list {
        let Some(N::ResTarget(rt)) = t.node.as_ref() else {
            return None;
        };
        if !rt.indirection.is_empty() {
            return None;
        }
        match rt.val.as_ref()?.node.as_ref()? {
            N::ColumnRef(c) => {
                if matches!(
                    c.fields.last().and_then(|f| f.node.as_ref()),
                    Some(N::AStar(_))
                ) {
                    match names_before_star(c)?.as_slice() {
                        [] => {}
                        [q] => {
                            cx.table_of(q)?;
                        }
                        _ => return None,
                    }
                } else {
                    cx.col(c)?;
                }
            }
            N::FuncCall(f) => aggregate(&mut cx, f)?,
            _ => return None,
        }
    }
    for g in &s.group_clause {
        let Some(N::ColumnRef(c)) = g.node.as_ref() else {
            return None;
        };
        cx.col(c)?;
    }
    for o in &s.sort_clause {
        let Some(N::SortBy(sb)) = o.node.as_ref() else {
            return None;
        };
        if !sb.use_op.is_empty() {
            return None;
        }
        let Some(N::ColumnRef(c)) = sb.node.as_ref()?.node.as_ref() else {
            return None;
        };
        cx.col(c)?;
    }
    for q in quals {
        cx.conjunct(q)?;
    }
    if let Some(w) = s.where_clause.as_ref() {
        cx.conjunct(w.node.as_ref()?)?;
    }
    Some(CacheableQuery {
        tables: cx.tables,
        conds: cx.conds,
        bounds: cx.bounds,
        joins: cx.joins,
        filters: cx.filters,
        columns: cx.columns,
    })
}

/// The qualifiers in front of a `*`.
fn names_before_star(c: &protobuf::ColumnRef) -> Option<Vec<&str>> {
    let (_, init) = c.fields.split_last()?;
    init.iter()
        .map(|f| match f.node.as_ref() {
            Some(N::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .collect()
}

/// Canonical text of a value compared with a column of family `fam`. `None` when the
/// value is not in a form whose meaning to PostgreSQL we can reproduce exactly.
pub fn canonical_value(fam: Family, v: &CanonInput) -> Option<String> {
    match (fam, v) {
        (Family::Int, CanonInput::Text(s)) => {
            let b = s.as_bytes();
            let digits = b.strip_prefix(b"-").unwrap_or(b);
            if digits.is_empty() || digits.len() > 19 || !digits.iter().all(u8::is_ascii_digit) {
                return None;
            }
            s.parse::<i64>().ok().map(canonical_int)
        }
        (Family::Int, CanonInput::Int(i)) => Some(canonical_int(*i)),
        (Family::Int, CanonInput::Binary(b)) => match b.len() {
            2 => Some(canonical_int(i16::from_be_bytes([b[0], b[1]]) as i64)),
            4 => Some(canonical_int(
                i32::from_be_bytes([b[0], b[1], b[2], b[3]]) as i64
            )),
            8 => Some(canonical_int(i64::from_be_bytes(b[..8].try_into().ok()?))),
            _ => None,
        },
        (Family::Text, CanonInput::Text(s)) => Some(s.clone()),
        (Family::Text, CanonInput::Binary(b)) => String::from_utf8(b.clone()).ok(),
        (Family::Uuid, CanonInput::Text(s)) => {
            let b = s.as_bytes();
            if b.len() != 36 {
                return None;
            }
            let mut raw = [0u8; 16];
            let mut j = 0;
            for (i, c) in b.iter().enumerate() {
                if matches!(i, 8 | 13 | 18 | 23) {
                    if *c != b'-' {
                        return None;
                    }
                    continue;
                }
                let d = (*c as char).to_digit(16)? as u8;
                raw[j / 2] |= if j % 2 == 0 { d << 4 } else { d };
                j += 1;
            }
            Some(canonical_uuid(&raw))
        }
        (Family::Uuid, CanonInput::Binary(b)) => {
            let raw: [u8; 16] = b.as_slice().try_into().ok()?;
            Some(canonical_uuid(&raw))
        }
        (Family::Bool, CanonInput::Text(s)) => match s.to_ascii_lowercase().as_str() {
            "t" | "true" => Some(canonical_bool(true).to_string()),
            "f" | "false" => Some(canonical_bool(false).to_string()),
            _ => None,
        },
        (Family::Bool, CanonInput::Binary(b)) => match b.as_slice() {
            [0] => Some(canonical_bool(false).to_string()),
            [1] => Some(canonical_bool(true).to_string()),
            _ => None,
        },
        _ => None,
    }
}

/// A value as received: a literal, or a parameter in text or binary format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CanonInput {
    Int(i64),
    Text(String),
    Binary(Vec<u8>),
}

/// A bound parameter: value (`None` = NULL), format code, declared type OID (0 = inferred).
pub struct Param<'a> {
    pub value: Option<&'a [u8]>,
    pub binary: bool,
    pub declared_oid: u32,
}

/// The text form of a value, if it has one (literal, or text parameter).
fn input_of(v: &QueryValue, params: &[Param]) -> Result<(CanonInput, Option<Family>), TokenError> {
    Ok(match v {
        QueryValue::Int(i, cast) => (CanonInput::Int(*i), *cast),
        QueryValue::Str(s, cast) => (CanonInput::Text(s.clone()), *cast),
        QueryValue::Param(i, cast) => {
            let p = params.get(*i).ok_or(TokenError::MissingParam)?;
            let val = p.value.ok_or(TokenError::NullParam)?;
            let input = if p.binary {
                CanonInput::Binary(val.to_vec())
            } else {
                CanonInput::Text(
                    String::from_utf8(val.to_vec()).map_err(|_| TokenError::NotCanonical)?,
                )
            };
            (input, *cast)
        }
    })
}

impl CacheableQuery {
    /// The column a reference names: `(table index, column)`.
    fn resolve<'r>(
        &self,
        c: &ColRef,
        rels: &'r [RelationInfo],
    ) -> Result<(usize, &'r ColumnInfo), TokenError> {
        let find = |i: usize| rels[i].columns.iter().find(|x| x.name == c.column);
        match c.table {
            Some(i) => find(i)
                .map(|col| (i, col))
                .ok_or_else(|| TokenError::UnknownColumn(c.column.clone())),
            None => {
                let mut hits = (0..rels.len()).filter_map(|i| find(i).map(|col| (i, col)));
                let first = hits
                    .next()
                    .ok_or_else(|| TokenError::UnknownColumn(c.column.clone()))?;
                if hits.next().is_some() {
                    return Err(TokenError::AmbiguousColumn(c.column.clone()));
                }
                Ok(first)
            }
        }
    }

    /// Canonical value of `v` compared with `col` (fine families only).
    fn canonical(col: &ColumnInfo, v: &QueryValue, params: &[Param]) -> Result<String, TokenError> {
        let fam = Family::of_oid(col.type_oid).ok_or(TokenError::NotCanonical)?;
        if let QueryValue::Param(i, _) = v {
            let p = params.get(*i).ok_or(TokenError::MissingParam)?;
            // A declared parameter type must be in the column's family: a `bpchar` or
            // `name` parameter would change the comparison semantics.
            if p.declared_oid != 0 && Family::of_oid(p.declared_oid) != Some(fam) {
                return Err(TokenError::NotCanonical);
            }
        }
        let (input, cast) = input_of(v, params)?;
        if cast.is_some_and(|c| c != fam) {
            return Err(TokenError::NotCanonical);
        }
        canonical_value(fam, &input).ok_or(TokenError::NotCanonical)
    }

    /// Check a value that only filters: fine columns need a canonical value, date and
    /// time columns an absolute ISO form (no `now`, `today`, ...), NULL parameters are refused.
    fn check_filter(col: &ColumnInfo, v: &QueryValue, params: &[Param]) -> Result<(), TokenError> {
        if Family::of_oid(col.type_oid).is_some() {
            return Self::canonical(col, v, params).map(|_| ());
        }
        let (input, _) = input_of(v, params)?;
        if is_datetime(col.type_oid)
            && let CanonInput::Text(s) = &input
            && !s
                .bytes()
                .all(|b| b.is_ascii_digit() || b" -:.+T".contains(&b))
        {
            return Err(TokenError::NotCanonical);
        }
        Ok(())
    }

    /// Tokens `T(q)` for given parameters; `rels[i]` describes `tables[i]`. Errors mean
    /// "do not cache".
    pub fn tokens(
        &self,
        rels: &[RelationInfo],
        params: &[Param],
    ) -> Result<Vec<Token>, TokenError> {
        if rels.len() != self.tables.len() {
            return Err(TokenError::Relations);
        }
        for c in &self.columns {
            self.resolve(c, rels)?;
        }
        for (c, v) in &self.filters {
            let (_, col) = self.resolve(c, rels)?;
            Self::check_filter(col, v, params)?;
        }
        // Value sets per (table, column): from `=`/`IN`, the smallest set per column.
        let mut sets: HashMap<(usize, String), Vec<String>> = HashMap::new();
        let usable = |col: &ColumnInfo| {
            Family::of_oid(col.type_oid).is_some()
                && (col.deterministic || Family::of_oid(col.type_oid) != Some(Family::Text))
        };
        for cond in &self.conds {
            let (t, col) = self.resolve(&cond.col, rels)?;
            if !usable(col) {
                continue;
            }
            let values = if mutated(Mutation::InListFirstOnly) {
                &cond.values[..1]
            } else {
                &cond.values[..]
            };
            let mut vals = values
                .iter()
                .map(|v| Self::canonical(col, v, params))
                .collect::<Result<Vec<_>, _>>()?;
            vals.sort();
            vals.dedup();
            if vals.len() > MAX_VALUES {
                continue;
            }
            let e = sets
                .entry((t, col.name.clone()))
                .or_insert_with(|| vals.clone());
            if vals.len() < e.len() {
                *e = vals;
            }
        }
        // Constant propagation through inner-join equalities between columns of the same
        // family (the canonical forms then coincide).
        let propagate = !mutated(Mutation::JoinWithoutPropagation);
        for _ in 0..(self.joins.len() + 1) * propagate as usize {
            let mut changed = false;
            for (a, b) in &self.joins {
                let (ta, ca) = self.resolve(a, rels)?;
                let (tb, cb) = self.resolve(b, rels)?;
                if !usable(ca)
                    || !usable(cb)
                    || Family::of_oid(ca.type_oid) != Family::of_oid(cb.type_oid)
                {
                    continue;
                }
                let ka = (ta, ca.name.clone());
                let kb = (tb, cb.name.clone());
                for (from, to) in [(&ka, &kb), (&kb, &ka)] {
                    let Some(v) = sets.get(from).cloned() else {
                        continue;
                    };
                    if sets.get(to).is_none_or(|w| v.len() < w.len()) {
                        sets.insert(to.clone(), v);
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
        // Bounds of range columns: `[lo, hi]` per (table, column).
        let mut ranges: HashMap<(usize, String), (i64, i64)> = HashMap::new();
        for b in &self.bounds {
            let (t, col) = self.resolve(&b.col, rels)?;
            if !col.range || Family::of_oid(col.type_oid) != Some(Family::Int) {
                continue;
            }
            let v: i64 = Self::canonical(col, &b.value, params)?
                .parse()
                .map_err(|_| TokenError::NotCanonical)?;
            let r = ranges
                .entry((t, col.name.clone()))
                .or_insert((i64::MIN, i64::MAX));
            match b.op {
                BoundOp::Ge => r.0 = r.0.max(v),
                BoundOp::Gt => r.0 = r.0.max(v.checked_add(1).ok_or(TokenError::NotCanonical)?),
                BoundOp::Le => r.1 = r.1.min(v),
                BoundOp::Lt => r.1 = r.1.min(v.checked_sub(1).ok_or(TokenError::NotCanonical)?),
            }
        }
        let mut out = Vec::new();
        for (i, rel) in rels.iter().enumerate() {
            if !propagate {
                // The mutation: a table joined to a constrained one is taken as constrained.
                let joined = self.joins.iter().any(|(a, b)| {
                    let (ta, tb) = (self.resolve(a, rels), self.resolve(b, rels));
                    matches!((ta, tb), (Ok((x, _)), Ok((y, _))) if (x == i) != (y == i))
                });
                let own = sets.keys().any(|(t, _)| *t == i) || ranges.keys().any(|(t, _)| *t == i);
                if joined && !own && !sets.is_empty() {
                    continue;
                }
            }
            out.extend(Self::table_tokens(i, rel, &sets, &ranges));
        }
        out.sort_unstable();
        out.dedup();
        Ok(out)
    }

    /// Tokens of one table: its primary key's values, else a tracked column's, else a range
    /// cover, else `TABLE(R)`.
    fn table_tokens(
        i: usize,
        rel: &RelationInfo,
        sets: &HashMap<(usize, String), Vec<String>>,
        ranges: &HashMap<(usize, String), (i64, i64)>,
    ) -> Vec<Token> {
        let get = |c: &ColumnInfo| sets.get(&(i, c.name.clone()));
        if let Some(vals) = rel.columns.iter().filter(|c| c.is_pk).find_map(get) {
            return vals.iter().map(|v| Token::pk(rel.root_id, v)).collect();
        }
        let best = rel
            .columns
            .iter()
            .filter(|c| c.tracked)
            .filter_map(|c| get(c).map(|v| (c, v)))
            .min_by_key(|(_, v)| v.len());
        if let Some((c, vals)) = best {
            return vals
                .iter()
                .map(|v| Token::col(rel.root_id, &c.name, v))
                .collect();
        }
        let cover = rel
            .columns
            .iter()
            .filter(|c| c.range)
            .filter_map(|c| {
                let &(lo, hi) = ranges.get(&(i, c.name.clone()))?;
                range_cover(rel.root_id, &c.name, lo, hi)
            })
            .min_by_key(Vec::len);
        cover.unwrap_or_else(|| vec![Token::table(rel.root_id)])
    }
}

/// The dyadic cover of `[lo, hi]`: the lowest level whose blocks cover the interval with at
/// most [`MAX_RANGE_TOKENS`] tokens. `None` for an empty interval.
pub fn range_cover(root: u32, column: &str, lo: i64, hi: i64) -> Option<Vec<Token>> {
    if lo > hi {
        return None;
    }
    let hi = if mutated(Mutation::RangeCoverDropsUpperBound) && hi > lo {
        hi - 1
    } else {
        hi
    };
    let (ulo, uhi) = (range_image(lo), range_image(hi));
    for l in 0..16u32 {
        let (a, b) = (ulo >> (4 * l), uhi >> (4 * l));
        if b - a < MAX_RANGE_TOKENS {
            return Some((a..=b).map(|p| Token::range(root, column, l, p)).collect());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rel() -> RelationInfo {
        RelationInfo {
            root_id: 1,
            columns: vec![
                ColumnInfo {
                    name: "id".into(),
                    type_oid: 20,
                    is_pk: true,
                    tracked: false,
                    deterministic: true,
                    range: false,
                },
                ColumnInfo {
                    name: "tenant_id".into(),
                    type_oid: 23,
                    is_pk: false,
                    tracked: true,
                    deterministic: true,
                    range: false,
                },
                ColumnInfo {
                    name: "name".into(),
                    type_oid: 25,
                    is_pk: false,
                    tracked: false,
                    deterministic: true,
                    range: false,
                },
            ],
        }
    }

    fn text(s: &str) -> Param<'_> {
        Param {
            value: Some(s.as_bytes()),
            binary: false,
            declared_oid: 0,
        }
    }

    #[test]
    fn recognizes_basic_cacheable_queries() {
        let q = recognize("select id, name from accounts a where a.id = $1").unwrap();
        assert_eq!(q.tables[0].relation, "accounts");
        assert_eq!(
            q.tokens(&[rel()], &[text("42")]).unwrap(),
            vec![Token::pk(1, "42")]
        );
        let q = recognize(
            "SELECT * FROM public.accounts WHERE tenant_id = $1 AND name <> 'x' ORDER BY id LIMIT 10",
        )
        .unwrap();
        assert_eq!(q.tables[0].schema.as_deref(), Some("public"));
        assert_eq!(
            q.tokens(&[rel()], &[text("7")]).unwrap(),
            vec![Token::col(1, "tenant_id", "7")]
        );
        let q = recognize("select * from accounts where name = 'x'").unwrap();
        assert_eq!(q.tokens(&[rel()], &[]).unwrap(), vec![Token::table(1)]);
        let q = recognize("select * from accounts").unwrap();
        assert_eq!(q.tokens(&[rel()], &[]).unwrap(), vec![Token::table(1)]);
        let q = recognize("select * from accounts where id = 042").unwrap();
        assert_eq!(q.tokens(&[rel()], &[]).unwrap(), vec![Token::pk(1, "42")]);
        let q = recognize("select * from accounts where id = '17'::int8").unwrap();
        assert_eq!(q.tokens(&[rel()], &[]).unwrap(), vec![Token::pk(1, "17")]);
    }

    #[test]
    fn rejects_everything_else() {
        for sql in [
            "select * from accounts a left join accounts b on a.id = b.id",
            "select * from accounts where id in ($1, now())",
            "select count(distinct name) from accounts",
            "select sum(id) over () from accounts",
            "select * from accounts a, accounts a",
            "select * from accounts where id between symmetric 1 and 2",
            "select lower(name) from accounts",
            "select * from accounts a join b on true",
            "select * from accounts where id in (select 1)",
            "select * from accounts for update",
            "select * from only accounts",
            "select * from accounts where id = $1 union select * from accounts",
            "with x as (select 1) select * from accounts",
            "select * from accounts where name = $1 collate \"C\"",
            "select * from accounts where id = now()",
            "select distinct name from accounts",
            "select * from f()",
            "select 1",
            "update accounts set name = 'x'",
            "select * from accounts; select 1",
        ] {
            assert!(recognize(sql).is_none(), "{sql}");
        }
    }

    fn events() -> RelationInfo {
        RelationInfo {
            root_id: 2,
            columns: vec![
                ColumnInfo {
                    name: "id".into(),
                    type_oid: 20,
                    is_pk: true,
                    tracked: false,
                    deterministic: true,
                    range: false,
                },
                ColumnInfo {
                    name: "account_id".into(),
                    type_oid: 20,
                    is_pk: false,
                    tracked: true,
                    deterministic: true,
                    range: false,
                },
                ColumnInfo {
                    name: "amount".into(),
                    type_oid: 20,
                    is_pk: false,
                    tracked: false,
                    deterministic: true,
                    range: true,
                },
                ColumnInfo {
                    name: "at".into(),
                    type_oid: 1184,
                    is_pk: false,
                    tracked: false,
                    deterministic: true,
                    range: false,
                },
            ],
        }
    }

    #[test]
    fn full_cacheable_class() {
        // IN lists on the primary key and on a tracked (scope) column.
        let q = recognize("select * from accounts where id in (1, $1, 1)").unwrap();
        assert_eq!(
            q.tokens(&[rel()], &[text("2")]).unwrap(),
            sorted(vec![Token::pk(1, "1"), Token::pk(1, "2")])
        );
        let q = recognize("select count(*), max(name) from accounts where tenant_id in ($1, $2)")
            .unwrap();
        assert_eq!(
            q.tokens(&[rel()], &[text("7"), text("8")]).unwrap(),
            sorted(vec![
                Token::col(1, "tenant_id", "7"),
                Token::col(1, "tenant_id", "8")
            ])
        );
        // A top-level OR is only a filter.
        let q = recognize("select * from accounts where id = $1 or id = $2").unwrap();
        assert_eq!(
            q.tokens(&[rel()], &[text("1"), text("2")]).unwrap(),
            vec![Token::table(1)]
        );
        let q = recognize("select * from accounts where (id = $1 or name = 'x') and tenant_id = 3")
            .unwrap();
        assert_eq!(
            q.tokens(&[rel()], &[text("1")]).unwrap(),
            vec![Token::col(1, "tenant_id", "3")]
        );
        // Constant propagation through an inner join (both directions, ON or WHERE).
        let q = recognize(
            "select a.name, e.amount from accounts a join events e on e.account_id = a.id \
             where a.id = $1",
        )
        .unwrap();
        assert_eq!(
            q.tokens(&[rel(), events()], &[text("5")]).unwrap(),
            sorted(vec![Token::pk(1, "5"), Token::col(2, "account_id", "5")])
        );
        let q = recognize(
            "select a.name from accounts a, events e where a.id = e.account_id \
             and e.account_id in (5, 6) group by a.name order by a.name",
        )
        .unwrap();
        assert_eq!(
            q.tokens(&[rel(), events()], &[]).unwrap(),
            sorted(vec![
                Token::pk(1, "5"),
                Token::pk(1, "6"),
                Token::col(2, "account_id", "5"),
                Token::col(2, "account_id", "6")
            ])
        );
        // Without a constant, the joined table is TABLE.
        let q = recognize("select * from accounts a join events e on e.account_id = a.id").unwrap();
        assert_eq!(
            q.tokens(&[rel(), events()], &[]).unwrap(),
            sorted(vec![Token::table(1), Token::table(2)])
        );
        // Dyadic range on a range column.
        let q =
            recognize("select sum(amount) from events where amount between $1 and 300").unwrap();
        assert_eq!(
            q.tokens(&[events()], &[text("100")]).unwrap(),
            sorted(range_cover(2, "amount", 100, 300).unwrap())
        );
        let q = recognize("select * from events where amount > 10 and amount <= 20").unwrap();
        assert_eq!(
            q.tokens(&[events()], &[]).unwrap(),
            sorted(
                (11..=20)
                    .map(|v| Token::range(2, "amount", 0, range_image(v)))
                    .collect()
            )
        );
        // Unqualified columns resolve against the relations; ambiguity fails closed.
        let q = recognize(
            "select * from accounts a join events e on e.account_id = a.id where name = 'x'",
        )
        .unwrap();
        assert!(q.tokens(&[rel(), events()], &[]).is_ok());
        let q =
            recognize("select * from accounts a join events e on e.account_id = a.id where id = 1")
                .unwrap();
        assert!(matches!(
            q.tokens(&[rel(), events()], &[]),
            Err(TokenError::AmbiguousColumn(_))
        ));
        // Relative dates are refused, absolute ones accepted.
        let q = recognize("select * from events where at > $1").unwrap();
        assert_eq!(
            q.tokens(&[events()], &[text("today")]),
            Err(TokenError::NotCanonical)
        );
        assert!(
            q.tokens(&[events()], &[text("2026-01-02 03:04:05+00")])
                .is_ok()
        );
        let q = recognize("select * from events where at > 'now'").unwrap();
        assert_eq!(q.tokens(&[events()], &[]), Err(TokenError::NotCanonical));
    }

    #[test]
    fn range_cover_widens() {
        // 64 values fit at level 0; 65 need level 1.
        assert_eq!(range_cover(1, "c", 0, 63).unwrap().len(), 64);
        let w = range_cover(1, "c", 0, 64).unwrap();
        assert!(w.len() <= 64 && w.contains(&Token::range(1, "c", 1, range_image(0) >> 4)));
        assert!(range_cover(1, "c", i64::MIN, i64::MAX).unwrap().len() <= 16);
        assert_eq!(range_cover(1, "c", 5, 4), None);
        // Every value of the interval is covered by the block a row with that value emits.
        for (lo, hi) in [(-1000i64, 2000i64), (-5, 5), (1 << 40, (1 << 40) + 100_000)] {
            let cover = range_cover(1, "c", lo, hi).unwrap();
            for v in [lo, hi, (lo + hi) / 2] {
                let row = pressagio_core::token::range_tokens(1, "c", v);
                assert!(row.iter().any(|t| cover.contains(t)), "{v} in [{lo}, {hi}]");
            }
        }
    }

    fn sorted(mut v: Vec<Token>) -> Vec<Token> {
        v.sort_unstable();
        v.dedup();
        v
    }

    #[test]
    fn token_errors_fail_closed() {
        let q = recognize("select * from accounts where id = $1").unwrap();
        let null = Param {
            value: None,
            binary: false,
            declared_oid: 0,
        };
        assert_eq!(q.tokens(&[rel()], &[null]), Err(TokenError::NullParam));
        assert_eq!(
            q.tokens(&[rel()], &[text("4e1")]),
            Err(TokenError::NotCanonical)
        );
        let bpchar = Param {
            value: Some(b"1"),
            binary: false,
            declared_oid: 1042,
        };
        assert_eq!(q.tokens(&[rel()], &[bpchar]), Err(TokenError::NotCanonical));
        let bin = Param {
            value: Some(&[0, 0, 0, 0, 0, 0, 0, 42]),
            binary: true,
            declared_oid: 20,
        };
        assert_eq!(
            q.tokens(&[rel()], &[bin]).unwrap(),
            vec![Token::pk(1, "42")]
        );
        let q = recognize("select * from accounts where nope = $1").unwrap();
        assert!(matches!(
            q.tokens(&[rel()], &[text("1")]),
            Err(TokenError::UnknownColumn(_))
        ));
        let q = recognize("select * from accounts where id = 'x'::text").unwrap();
        assert_eq!(q.tokens(&[rel()], &[]), Err(TokenError::NotCanonical));
    }

    #[test]
    fn uuid_and_bool_canonical() {
        assert_eq!(
            canonical_value(
                Family::Uuid,
                &CanonInput::Text("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11".into())
            )
            .as_deref(),
            Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
        );
        assert!(
            canonical_value(
                Family::Uuid,
                &CanonInput::Text("{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}".into())
            )
            .is_none()
        );
        assert_eq!(
            canonical_value(Family::Bool, &CanonInput::Text("TRUE".into())).as_deref(),
            Some("true")
        );
        assert!(canonical_value(Family::Bool, &CanonInput::Text("yes".into())).is_none());
    }
}
