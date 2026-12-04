//! Sealing and opening a backpack of 8 entries (zstd + XChaCha20-Poly1305 + base64url).

use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_backpack::{Item, Keyring};
use std::hint::black_box;

fn bench(c: &mut Criterion) {
    let kr = Keyring::new(vec![(1, [0x11; 32])], 1).unwrap();
    let items: Vec<Item> = (0..8u64)
        .map(|i| Item {
            key: [i as u8; 32],
            c: 1_000 + i,
            catalog: 3,
            classes: 1,
            tokens: vec![i, i + 100, i + 200],
            lanes: vec![],
            value: (0..200u32).map(|b| (b * 31 + i as u32) as u8).collect(),
        })
        .collect();
    c.bench_function("backpack/seal_8x200B", |b| {
        b.iter(|| {
            black_box(pressagio_backpack::seal(&kr, 1, b"app", black_box(&items), 4096).unwrap())
        })
    });
    let cookie = pressagio_backpack::seal(&kr, 1, b"app", &items, 4096).unwrap();
    c.bench_function("backpack/open_8x200B", |b| {
        b.iter(|| black_box(pressagio_backpack::open(&kr, 1, b"app", black_box(&cookie)).unwrap()))
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
