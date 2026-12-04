//! Hot units of the protocol core: token derivation, touch tables, the serve check,
//! certification, and the Sequencer's register/heartbeat critical section.

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use pressagio_core::clock::{ClockReading, FixedClock};
use pressagio_core::edge::{Edge, EdgeConfig, Entry};
use pressagio_core::frame::Frame;
use pressagio_core::sequencer::{Sequencer, SequencerConfig};
use pressagio_core::time_bound::TimeConfig;
use pressagio_core::token::Token;
use pressagio_core::touch::{ExactTouch, MaxSketch, TouchTable};
use pressagio_core::types::{BackendId, ClassId, ClassSet, Epoch, Owner, Tick};
use std::hint::black_box;

/// A subscribed Edge whose time bound is anchored at 0, with `n` touched tokens, and an entry
/// over `tokens` filled at the current `applied_through`.
fn edge_and_entry(n_touched: u64, tokens: usize) -> (Edge<ExactTouch>, Entry) {
    let mut e = Edge::new(
        EdgeConfig {
            tau: 250_000,
            time: TimeConfig {
                rho_num: 500,
                rho_den: 1_000_000,
                p_max: u64::MAX / 4,
                boot_jump_max: 0,
            },
        },
        ExactTouch::new(),
    );
    let nonce = e.time_mut().start_ping(ClockReading::raw(0));
    e.time_mut().on_pong(nonce, 1_000_000);
    e.subscribe(0, Epoch(1));
    let mut seq = 0;
    let hb = |seq: u64, closed: u64| Frame::Heartbeat {
        seq,
        g: 1_000_000,
        closed: Tick(closed),
        class_closed: vec![Tick(closed)],
        applied_through: Tick(closed),
        horizon: Tick(1),
        catalog: 7,
        wall: None,
    };
    e.on_frame(&hb(seq, 2), ClockReading::raw(0)).unwrap();
    seq += 1;
    for i in 0..n_touched {
        e.on_frame(
            &Frame::Omen {
                seq,
                id: pressagio_core::RegId(i),
                k: Tick(3),
                classes: ClassSet::single(ClassId(0)),
                footprint: vec![Token::pk(1, &i.to_string())],
            },
            ClockReading::raw(0),
        )
        .unwrap();
        seq += 1;
    }
    e.on_frame(&hb(seq, 1_000_000), ClockReading::raw(0))
        .unwrap();
    let t = e.begin_fill().unwrap();
    let toks = (0..tokens)
        .map(|i| Token::pk(1, &(1_000_000 + i).to_string()))
        .collect();
    let entry = e
        .complete_fill(t, toks, ClassSet::single(ClassId(0)))
        .unwrap();
    (e, entry)
}

fn tokens(c: &mut Criterion) {
    c.bench_function("core/token_all", |b| b.iter(|| black_box(Token::all())));
    c.bench_function("core/token_pk", |b| {
        b.iter(|| black_box(Token::pk(black_box(17), black_box("123456"))))
    });
}

fn touch(c: &mut Criterion) {
    let n = 100_000u64;
    let xs: Vec<Token> = (0..n)
        .map(|i| Token(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)))
        .collect();
    let mut exact = ExactTouch::new();
    let mut sketch = MaxSketch::new(1 << 20, 2, Tick(0));
    for (i, x) in xs.iter().enumerate() {
        exact.bump(*x, Tick(i as u64));
        sketch.bump(*x, Tick(i as u64));
    }
    let mut i = 0usize;
    c.bench_function("core/exact_top2_100k", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            black_box(exact.top2(xs[i]))
        })
    });
    c.bench_function("core/exact_bump_100k", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            exact.bump(xs[i], Tick(n + i as u64));
        })
    });
    c.bench_function("core/sketch_get", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            black_box(sketch.get(xs[i]))
        })
    });
    c.bench_function("core/sketch_bump", |b| {
        b.iter(|| {
            i = (i + 7919) % xs.len();
            sketch.bump(xs[i], Tick(n + i as u64));
        })
    });
}

fn serve(c: &mut Criterion) {
    let mut g = c.benchmark_group("core/serve_check");
    for t in [1usize, 4, 16] {
        let (e, entry) = edge_and_entry(10_000, t);
        let t0 = ClockReading::raw(10);
        assert!(matches!(
            e.check_serve(&entry, t0),
            pressagio_core::edge::ServeDecision::Hit { .. }
        ));
        g.bench_with_input(BenchmarkId::from_parameter(t), &t, |b, _| {
            b.iter(|| black_box(e.check_serve(black_box(&entry), t0)))
        });
    }
    g.finish();
    let (e, entry) = edge_and_entry(10_000, 4);
    let mut items: Vec<Entry> = (0..8).map(|_| entry.clone()).collect();
    for it in &mut items {
        it.generation = None;
    }
    c.bench_function("core/certify_8_items", |b| {
        b.iter(|| black_box(e.certify(black_box(&items), ClockReading::raw(10))))
    });
}

fn sequencer(c: &mut Criterion) {
    let mut s = Sequencer::new(SequencerConfig::new(250_000, vec![8]), Epoch(1), 0);
    let clock = FixedClock(ClockReading::raw(1_000_000_000));
    let owner = Owner {
        gate: 1,
        backend: BackendId {
            pid: 1,
            backend_start: 1,
        },
    };
    let fp: Vec<Token> = (0..4).map(|i| Token::pk(1, &i.to_string())).collect();
    c.bench_function("core/sequencer_register_resolve", |b| {
        b.iter(|| {
            let (id, k) = s
                .register(&clock, ClassSet::single(ClassId(0)), fp.clone(), owner)
                .unwrap();
            s.resolve(id);
            let _ = s.drain_frames();
            black_box(k)
        })
    });
    c.bench_function("core/sequencer_heartbeat", |b| {
        b.iter(|| {
            s.heartbeat(&clock).unwrap();
            black_box(s.drain_frames())
        })
    });
}

criterion_group!(benches, tokens, touch, serve, sequencer);
criterion_main!(benches);
