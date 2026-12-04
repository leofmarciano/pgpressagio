//! Fuzz target `pgwire_frames`: arbitrary bytes through the startup framer, the message framer
//! and both decoders. Checks: no panic; incremental feeding (in chunks chosen by the input)
//! yields the same frames as feeding everything at once; decoded messages re-encode to the same
//! bytes and decode back to the same value.

#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use pressagio_pgwire::backend::Backend;
use pressagio_pgwire::frontend::Frontend;
use pressagio_pgwire::{Framer, Message, encode_startup};

fn frames_at_once(f: &Framer, data: &[u8], startup: bool) -> (Vec<Message>, bool) {
    let mut buf = BytesMut::from(data);
    let mut out = Vec::new();
    if startup {
        match f.startup(&mut buf) {
            Ok(Some(p)) => {
                let mut enc = BytesMut::new();
                encode_startup(&p, &mut enc);
                let mut again = enc.clone();
                assert_eq!(f.startup(&mut again).unwrap(), Some(p));
            }
            Ok(None) => return (out, false),
            Err(_) => return (out, true),
        }
    }
    loop {
        match f.message(&mut buf) {
            Ok(Some(m)) => out.push(m),
            Ok(None) => return (out, false),
            Err(_) => return (out, true),
        }
    }
}

fn frames_chunked(f: &Framer, data: &[u8], startup: bool, chunk: usize) -> (Vec<Message>, bool) {
    let mut buf = BytesMut::new();
    let mut out = Vec::new();
    let mut in_startup = startup;
    for piece in data.chunks(chunk.max(1)) {
        buf.extend_from_slice(piece);
        loop {
            if in_startup {
                match f.startup(&mut buf) {
                    Ok(Some(_)) => in_startup = false,
                    Ok(None) => break,
                    Err(_) => return (out, true),
                }
                continue;
            }
            match f.message(&mut buf) {
                Ok(Some(m)) => out.push(m),
                Ok(None) => break,
                Err(_) => return (out, true),
            }
        }
    }
    (out, false)
}

fuzz_target!(|data: &[u8]| {
    if data.len() < 2 {
        return;
    }
    let startup = data[0] & 1 == 1;
    let chunk = (data[1] as usize % 17) + 1;
    let body = &data[2..];
    let f = Framer::new(1 << 16);
    let (a, err_a) = frames_at_once(&f, body, startup);
    let (b, err_b) = frames_chunked(&f, body, startup, chunk);
    assert_eq!(err_a, err_b);
    assert_eq!(a, b);
    for m in &a {
        if let Ok(fe) = Frontend::decode(m)
            && let Some(enc) = fe.encode()
        {
            assert_eq!(enc.tag, m.tag);
            assert_eq!(enc.body, m.body);
            assert_eq!(Frontend::decode(&enc).unwrap(), fe);
        }
        if let Ok(be) = Backend::decode(m)
            && let Some(enc) = be.encode()
        {
            assert_eq!(enc.tag, m.tag);
            assert_eq!(enc.body, m.body);
            assert_eq!(Backend::decode(&enc).unwrap(), be);
        }
    }
});
