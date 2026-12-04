//! The node agent's shared memory as a pod reads it: the max-sketch in the mapped file and the
//! full serve check (marks under the sequence lock, then the touches).

use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_core::clock::ClockReading;
use pressagio_core::edge::{Entry, ServeDecision};
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::TouchTable;
use pressagio_core::types::{ClassId, ClassSet, Epoch, MAX_CLASSES, Tick};
use std::hint::black_box;

fn bench(c: &mut Criterion) {
    let path = std::env::temp_dir().join(format!("pressagio-shm-bench-{}", std::process::id()));
    let time = TimeConfig {
        rho_num: 500,
        rho_den: 1_000_000,
        p_max: u64::MAX / 4,
        boot_jump_max: 0,
    };
    let w = pressagio_shm::Writer::create(&path, 1 << 20, 2, 250_000, time).unwrap();
    let mut t = w.touch();
    let xs: Vec<Token> = (0..100_000u64)
        .map(|i| Token(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
        .collect();
    for (i, x) in xs.iter().enumerate() {
        t.bump(*x, Tick(10 + i as u64 % 100));
    }
    let mut cc = [None; MAX_CLASSES];
    cc[0] = Some(Tick(1_000_000));
    w.publish(&pressagio_shm::Published {
        epoch: Some(Epoch(1)),
        catalog: Some(7),
        generation: 1,
        floor: Some(Tick(1)),
        closed: Some(Tick(1_000_000)),
        class_closed: cc,
        applied_through: Some(Tick(1_000_000)),
    });
    w.set_anchor(Some((1_000_000_000, ClockReading::raw(0))));
    let r = pressagio_shm::Reader::open(&path).unwrap();
    let mut i = 0usize;
    c.bench_function("shm/touch_get", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            black_box(r.touch(xs[i]))
        })
    });
    c.bench_function("shm/touch_bump", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            t.bump(xs[i], Tick(200));
        })
    });
    let e = Entry {
        tokens: (0..4).map(|i| Token(1_000 + i)).collect(),
        classes: ClassSet::single(ClassId(0)),
        c: Tick(999_000),
        epoch: Epoch(1),
        catalog: 7,
        generation: None,
        lanes: None,
    };
    let t0 = ClockReading::raw(10);
    assert!(
        matches!(r.check(&e, t0), ServeDecision::Hit { .. }),
        "{:?}",
        r.check(&e, t0)
    );
    c.bench_function("shm/check_4_tokens", |b| {
        b.iter(|| black_box(r.check(black_box(&e), t0)))
    });
    let _ = std::fs::remove_file(&path);
}

criterion_group!(benches, bench);
criterion_main!(benches);
