//! Framing and decoding of the messages on the hot path of a cache hit: a prepared read sent by
//! tokio-postgres / node-postgres is `Bind` + `Execute` + `Sync`.

use bytes::{BufMut, BytesMut};
use criterion::{Criterion, criterion_group, criterion_main};
use pressagio_pgwire::frontend::Frontend;
use pressagio_pgwire::{Framer, Message};
use std::hint::black_box;

fn bind_execute_sync() -> BytesMut {
    let mut b = BytesMut::new();
    for f in [
        Frontend::Bind {
            portal: String::new(),
            statement: "s0".into(),
            param_formats: vec![1],
            params: vec![Some(bytes::Bytes::from_static(&[0, 0, 0, 42]))],
            result_formats: vec![1],
        },
        Frontend::Execute {
            portal: String::new(),
            max_rows: 0,
        },
        Frontend::Sync,
    ] {
        f.encode().expect("encodable").encode(&mut b);
    }
    b
}

fn parse() -> Message {
    Frontend::Parse {
        statement: "s0".into(),
        sql: "SELECT id, ver, tenant_id, payload FROM kv WHERE id = $1".into(),
        param_types: vec![23],
    }
    .encode()
    .expect("encodable")
}

fn bench(c: &mut Criterion) {
    let wire = bind_execute_sync();
    c.bench_function("pgwire/frame_bind_execute_sync", |b| {
        let framer = Framer::default();
        b.iter(|| {
            let mut buf = wire.clone();
            let mut n = 0;
            while let Some(m) = framer.message(&mut buf).unwrap() {
                n += m.body.len();
            }
            black_box(n)
        })
    });
    let framer = Framer::default();
    let mut buf = wire.clone();
    let mut msgs = Vec::new();
    while let Some(m) = framer.message(&mut buf).unwrap() {
        msgs.push(m);
    }
    c.bench_function("pgwire/decode_bind_execute_sync", |b| {
        b.iter(|| {
            for m in &msgs {
                black_box(Frontend::decode(black_box(m)).unwrap());
            }
        })
    });
    let p = parse();
    c.bench_function("pgwire/decode_parse", |b| {
        b.iter(|| black_box(Frontend::decode(black_box(&p)).unwrap()))
    });
    c.bench_function("pgwire/encode_group", |b| {
        let mut out = BytesMut::with_capacity(1024);
        b.iter(|| {
            out.clear();
            for m in &msgs {
                m.encode(&mut out);
            }
            out.put_u8(0);
            black_box(out.len())
        })
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
