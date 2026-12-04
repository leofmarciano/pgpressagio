//! Randomized check that the token rules of the cacheable query class give a correct footprint:
//! for every query shape the
//! recognizer accepts here, every row version the query depends on emits (through the
//! trigger's rules, `sql/install.sql`, mirrored by `pressagio_core::token`) a token of `T(q)`.
//! Then `F_W ∩ T(q) = ∅ ⇒ q(S ∪ {W}) = q(S)`: a write whose footprint misses `T(q)` cannot
//! change the result of `q`.
//!
//! With the `mutations` feature, [`Mutation`] breaks one token rule at a time; the mutation
//! tests (`pressagio-model/tests/mutations.rs`) require this check to find a counterexample.

use pressagio_core::token::{Token, range_tokens};

use crate::cacheable::{ColumnInfo, Param, RelationInfo, recognize};

/// Deliberately broken token rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    /// The dyadic cover of `[lo, hi]` leaves out `hi`.
    RangeCoverDropsUpperBound,
    /// `IN (v1, ..., vn)` yields the token of `v1` only.
    InListFirstOnly,
    /// A constant reaching a table through a join equality is not propagated: that table gets
    /// the tokens of the *other* table's column instead of `TABLE(R)`.
    JoinWithoutPropagation,
}

#[cfg(feature = "mutations")]
thread_local! {
    static ACTIVE: std::cell::Cell<Option<Mutation>> = const { std::cell::Cell::new(None) };
}

/// Run `f` with mutation `m` active on this thread (tests only).
#[cfg(feature = "mutations")]
pub fn with_mutation<R>(m: Mutation, f: impl FnOnce() -> R) -> R {
    ACTIVE.with(|a| a.set(Some(m)));
    let r = f();
    ACTIVE.with(|a| a.set(None));
    r
}

/// Whether mutation `m` is active on this thread.
#[inline]
pub(crate) fn mutated(_m: Mutation) -> bool {
    #[cfg(feature = "mutations")]
    {
        ACTIVE.with(|a| a.get() == Some(_m))
    }
    #[cfg(not(feature = "mutations"))]
    {
        false
    }
}

/// One row of the test table `t(id int8 primary key, tenant int8 tracked, amount int8 range)`.
#[derive(Clone, Copy, Debug)]
struct Row {
    id: i64,
    tenant: i64,
    amount: i64,
}

const ROOT: u32 = 3;

/// What the trigger emits for one row version.
fn row_tokens(r: Row) -> Vec<Token> {
    let mut t = vec![
        Token::table(ROOT),
        Token::pk(ROOT, &r.id.to_string()),
        Token::col(ROOT, "tenant", &r.tenant.to_string()),
    ];
    t.extend(range_tokens(ROOT, "amount", r.amount));
    t
}

fn relation() -> RelationInfo {
    let col = |name: &str, is_pk, tracked, range| ColumnInfo {
        name: name.into(),
        type_oid: 20,
        is_pk,
        tracked,
        deterministic: true,
        range,
    };
    RelationInfo {
        root_id: ROOT,
        columns: vec![
            col("id", true, false, false),
            col("tenant", false, true, false),
            col("amount", false, false, true),
        ],
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % (hi - lo + 1) as u64) as i64
    }
}

/// A query, and which row versions it depends on for each of its tables (by position).
type Relevant = Box<dyn Fn(usize, Row) -> bool>;

fn case(rng: &mut Rng) -> (String, Relevant) {
    let (a, b, c) = (rng.range(-40, 40), rng.range(-40, 40), rng.range(-40, 40));
    let (lo, hi) = (a.min(b), a.max(b) + rng.range(0, 300));
    match rng.next() % 6 {
        0 => (
            format!("select * from t where id in ({a}, {b}, {c})"),
            Box::new(move |_, r: Row| [a, b, c].contains(&r.id)),
        ),
        1 => (
            format!("select count(*) from t where tenant in ({a}, {b}) and amount > {c}"),
            Box::new(move |_, r: Row| [a, b].contains(&r.tenant) && r.amount > c),
        ),
        2 => (
            format!("select sum(amount) from t where amount between {lo} and {hi}"),
            Box::new(move |_, r: Row| (lo..=hi).contains(&r.amount)),
        ),
        3 => (
            format!("select * from t where amount > {lo} and amount <= {hi} order by id"),
            Box::new(move |_, r: Row| r.amount > lo && r.amount <= hi),
        ),
        // Self-join: `x` rows with `id = a`, `y` rows whose tenant is that id.
        4 => (
            format!("select * from t x join t y on y.tenant = x.id where x.id = {a}"),
            Box::new(move |pos, r: Row| if pos == 0 { r.id == a } else { r.tenant == a }),
        ),
        _ => (
            format!(
                "select x.id from t x, t y where x.tenant = y.id and y.id in ({a}, {b}) \
                 and x.amount >= {lo}"
            ),
            Box::new(move |pos, r: Row| {
                if pos == 0 {
                    [a, b].contains(&r.tenant) && r.amount >= lo
                } else {
                    [a, b].contains(&r.id)
                }
            }),
        ),
    }
}

/// Check the footprint property on `cases` random queries with `rows` random row versions each. `Err` describes
/// the first counterexample: a row version the query depends on that emits no token of `T(q)`.
pub fn check(seed: u64, cases: usize, rows: usize) -> Result<(), String> {
    let mut rng = Rng(seed | 1);
    let rel = relation();
    for _ in 0..cases {
        let (sql, relevant) = case(&mut rng);
        let q = recognize(&sql).ok_or_else(|| format!("not cacheable: {sql}"))?;
        let rels = vec![rel.clone(); q.tables.len()];
        let t = q
            .tokens(&rels, &[] as &[Param])
            .map_err(|e| format!("{sql}: {e:?}"))?;
        for _ in 0..rows {
            let r = Row {
                id: rng.range(-50, 50),
                tenant: rng.range(-50, 50),
                amount: rng.range(-60, 400),
            };
            for pos in 0..q.tables.len() {
                if relevant(pos, r) && !row_tokens(r).iter().any(|x| t.contains(x)) {
                    return Err(format!(
                        "footprint correctness violated: {sql}: row {r:?} (table #{pos}) is relevant but emits no token of T(q)"
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn footprint_holds_for_full_cacheable_class() {
        super::check(11, 3_000, 200).unwrap();
    }
}
