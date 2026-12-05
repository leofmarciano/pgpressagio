//! The Edge's per-request work on a cache hit, without the sockets: cache key derivation and the
//! decision path (statement memo, context, cache lookup, the serve rule under the core's lock), which is
//! also what the in-process Edge (`pressagio-node`) runs per lookup.

use std::sync::Arc;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_core::edge::{Entry, ServeDecision};
use pressagio_core::frame::Frame;
use pressagio_core::token::Token;
use pressagio_core::types::{ClassId, ClassSet, Epoch, Tick};
use pressagio_edge::config::Config;
use pressagio_edge::session::{cache_key, push_bytes};
use pressagio_edge::state::{Cached, EdgeState};
use std::hint::black_box;

const SQL: &str = "SELECT ver FROM kv WHERE id = $1";

/// Key material of a session as the proxy builds it: user, search path and the parameters the
/// server reported (PostgreSQL 18 sends 14 at startup), then the statement and its parameter.
fn session_material() -> Vec<u8> {
    let mut m = Vec::new();
    push_bytes(&mut m, b"postgres");
    push_bytes(&mut m, b"\"$user\", public");
    for (k, v) in [
        ("DateStyle", "ISO, MDY"),
        ("IntervalStyle", "postgres"),
        ("TimeZone", "UTC"),
        ("application_name", ""),
        ("client_encoding", "UTF8"),
        ("default_transaction_read_only", "off"),
        ("in_hot_standby", "off"),
        ("integer_datetimes", "on"),
        ("is_superuser", "on"),
        ("scram_iterations", "4096"),
        ("search_path", "\"$user\", public"),
        ("server_encoding", "UTF8"),
        ("server_version", "18.1 (Debian 18.1-1.pgdg13+1)"),
        ("session_authorization", "postgres"),
        ("standard_conforming_strings", "on"),
    ] {
        push_bytes(&mut m, k.as_bytes());
        push_bytes(&mut m, v.as_bytes());
    }
    m
}

fn request_material() -> Vec<u8> {
    let mut m = Vec::new();
    m.push(b'B');
    push_bytes(&mut m, SQL.as_bytes());
    m.extend_from_slice(&23u32.to_be_bytes());
    m.extend_from_slice(&1i16.to_be_bytes());
    m.push(1);
    push_bytes(&mut m, &42i32.to_be_bytes());
    m.extend_from_slice(&1i16.to_be_bytes());
    m.push(b'E');
    m.push(b'S');
    m
}

fn bench(c: &mut Criterion) {
    let mut full = session_material();
    full.extend_from_slice(&request_material());
    c.bench_function("edge/cache_key_full_material", |b| {
        b.iter(|| black_box(cache_key(black_box(&full), 1, 7)))
    });

    let mut cfg = Config::from_env();
    // The time bound stays valid for the whole run (one ping at setup).
    cfg.p_max = std::time::Duration::from_secs(3600);
    let st: Arc<EdgeState> = EdgeState::new(cfg);
    st.bench_feed(
        Epoch(1),
        1 << 50,
        &[
            Frame::Heartbeat {
                seq: 0,
                g: 1,
                closed: Tick(1 << 50),
                class_closed: vec![Tick(1 << 50)],
                applied_through: Tick(1 << 40),
                horizon: Tick(1),
                catalog: 7,
                wall: None,
            },
            Frame::Omen {
                seq: 1,
                id: pressagio_core::RegId(1),
                k: Tick(5),
                classes: ClassSet::single(ClassId(0)),
                footprint: vec![Token::pk(15, "41")],
            },
        ],
    );
    let entry = Entry {
        tokens: vec![Token::table(15), Token::pk(15, "42")],
        classes: ClassSet::single(ClassId(0)),
        c: Tick(1 << 40),
        epoch: Epoch(1),
        catalog: 7,
        generation: Some(st.bench_generation()),
        lanes: None,
    };
    let (epoch, catalog) = st.epoch_catalog().expect("subscribed");
    let key = cache_key(&full, epoch.0, catalog);
    st.store(
        key,
        Cached {
            entry: entry.clone(),
            bytes: Bytes::from(vec![0u8; 64]),
            fill_ns: 0,
            imported: false,
            hits: Default::default(),
            replay: None,
            row_desc: None,
        },
    );
    assert!(matches!(st.check(&entry), ServeDecision::Hit { .. }));
    st.cacheable(SQL).expect("cacheable");
    c.bench_function("edge/check", |b| {
        b.iter(|| black_box(st.check(black_box(&entry))))
    });
    c.bench_function("edge/cacheable_memo_hit", |b| {
        b.iter(|| black_box(st.cacheable(black_box(SQL))))
    });
    c.bench_function("edge/hit_decision", |b| {
        b.iter(|| {
            let q = st.cacheable(SQL).expect("cacheable");
            let (epoch, catalog) = st.epoch_catalog().expect("subscribed");
            let key = cache_key(&full, epoch.0, catalog);
            let hit = st.lookup(&key).expect("cached");
            st.sample_slack(hit.entry.classes);
            black_box((q, st.check(&hit.entry)))
        })
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
