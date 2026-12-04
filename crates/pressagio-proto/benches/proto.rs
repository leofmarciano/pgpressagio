//! Stream frame encoding and decoding (CRC-32 checked): what the Sequencer writes and every
//! Edge and Relay parses, 4 000 heartbeats per second plus one omen per tracked commit.

use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_core::frame::Frame;
use pressagio_core::token::Token;
use pressagio_core::types::{ClassSet, RegId, Tick};
use std::hint::black_box;

fn bench(c: &mut Criterion) {
    let hb = Frame::Heartbeat {
        seq: 123_456,
        g: 987_654_321,
        closed: Tick(4_000_000),
        class_closed: vec![Tick(4_000_000), Tick(4_000_016)],
        applied_through: Tick(3_999_990),
        horizon: Tick(4_000_016),
        catalog: 9,
        wall: None,
    };
    let omen = Frame::Omen {
        seq: 123_457,
        id: RegId(77),
        k: Tick(4_000_008),
        classes: ClassSet(1),
        footprint: (0..8).map(|i| Token(i * 0x1234_5678_9abc)).collect(),
    };
    for (name, f) in [("heartbeat", &hb), ("omen_8_tokens", &omen)] {
        let mut buf = Vec::with_capacity(256);
        c.bench_function(&format!("proto/encode_{name}"), |b| {
            b.iter(|| {
                buf.clear();
                pressagio_proto::encode(black_box(f), &mut buf);
                black_box(buf.len())
            })
        });
        let mut wire = Vec::new();
        pressagio_proto::encode(f, &mut wire);
        c.bench_function(&format!("proto/decode_{name}"), |b| {
            b.iter(|| black_box(pressagio_proto::decode(black_box(&wire)).unwrap()))
        });
    }
}

criterion_group!(benches, bench);
criterion_main!(benches);
