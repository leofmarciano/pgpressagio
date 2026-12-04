//! Statement classification and the cacheable-query recognizer on a cold statement (PostgreSQL parser via
//! pg_query), and token derivation for a recognized statement (per fill).

use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_sql::{ColumnInfo, Param, RelationInfo};
use std::hint::black_box;

const READ: &str = "SELECT id, ver, tenant_id FROM kv WHERE id = $1";
const WRITE: &str = "UPDATE kv SET ver = ver + 1 WHERE id = $1 RETURNING ver";

fn bench(c: &mut Criterion) {
    c.bench_function("sql/classify_cold_read", |b| {
        b.iter(|| black_box(pressagio_sql::classify(black_box(READ))))
    });
    c.bench_function("sql/classify_cold_write", |b| {
        b.iter(|| black_box(pressagio_sql::classify(black_box(WRITE))))
    });
    c.bench_function("sql/recognize_cold", |b| {
        b.iter(|| black_box(pressagio_sql::recognize(black_box(READ))))
    });
    let query = pressagio_sql::recognize(READ).expect("cacheable");
    let col = |name: &str, oid: u32, is_pk: bool, tracked: bool| ColumnInfo {
        name: name.into(),
        type_oid: oid,
        is_pk,
        tracked,
        deterministic: true,
        range: false,
    };
    let rels = vec![RelationInfo {
        root_id: 15,
        columns: vec![
            col("id", 23, true, false),
            col("ver", 20, false, false),
            col("tenant_id", 23, false, true),
            col("payload", 25, false, false),
        ],
    }];
    let v = 42i32.to_be_bytes();
    let params = [Param {
        value: Some(&v),
        binary: true,
        declared_oid: 23,
    }];
    assert!(query.tokens(&rels, &params).is_ok());
    c.bench_function("sql/cacheable_tokens", |b| {
        b.iter(|| black_box(query.tokens(black_box(&rels), black_box(&params)).unwrap()))
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
