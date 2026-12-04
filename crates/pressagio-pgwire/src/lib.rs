//! PostgreSQL frontend/backend protocol framing (3.0 and 3.2).
//!
//! Own implementation (no code copied from other proxies). The framer only knows the envelope:
//! the untagged startup-phase packets (`int32 length` + body) and the tagged messages
//! (`byte tag` + `int32 length` + body, the length counting itself). Bodies pass through as
//! [`Bytes`]; [`frontend`] and [`backend`] decode only the messages the proxies act on, and
//! everything else stays opaque. Every decoder is total: malformed input is an error, never a
//! panic (fuzzed by `fuzz/fuzz_targets/pgwire_frames.rs`).

use bytes::{Buf, BufMut, Bytes, BytesMut};

pub mod backend;
pub mod frontend;

/// Largest message accepted by default (PostgreSQL's own limit is 1 GiB minus one).
pub const DEFAULT_MAX_LEN: usize = 1 << 30;

/// Protocol version codes of the startup phase.
pub const PROTOCOL_3_0: u32 = 196_608;
pub const PROTOCOL_3_2: u32 = 196_610;
pub const SSL_REQUEST: u32 = 80_877_103;
pub const GSSENC_REQUEST: u32 = 80_877_104;
pub const CANCEL_REQUEST: u32 = 80_877_102;

/// Framing errors. Any of them ends the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// Declared length smaller than the length field itself.
    BadLength(i64),
    /// Declared length above the configured limit.
    TooLong(usize),
    /// A body that does not match its message type.
    Malformed(&'static str),
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FrameError::BadLength(l) => write!(f, "bad message length {l}"),
            FrameError::TooLong(l) => write!(f, "message too long ({l} bytes)"),
            FrameError::Malformed(w) => write!(f, "malformed message: {w}"),
        }
    }
}

impl std::error::Error for FrameError {}

/// A packet of the startup phase (no tag).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupPacket {
    Startup {
        protocol: u32,
        params: Vec<(String, String)>,
    },
    SslRequest,
    GssEncRequest,
    /// `CancelRequest`; the secret key has variable length since protocol 3.2.
    Cancel {
        pid: u32,
        key: Bytes,
    },
    Unknown {
        code: u32,
        body: Bytes,
    },
}

/// A tagged message: tag + body (without the length field).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub tag: u8,
    pub body: Bytes,
}

impl Message {
    pub fn new(tag: u8, body: impl Into<Bytes>) -> Self {
        Message {
            tag,
            body: body.into(),
        }
    }

    /// Encode with its envelope.
    pub fn encode(&self, out: &mut BytesMut) {
        out.reserve(5 + self.body.len());
        out.put_u8(self.tag);
        out.put_u32((self.body.len() + 4) as u32);
        out.put_slice(&self.body);
    }
}

/// Incremental framer for one direction of a connection.
#[derive(Debug, Clone)]
pub struct Framer {
    max_len: usize,
}

impl Default for Framer {
    fn default() -> Self {
        Framer {
            max_len: DEFAULT_MAX_LEN,
        }
    }
}

impl Framer {
    pub fn new(max_len: usize) -> Self {
        Framer { max_len }
    }

    fn check_len(&self, raw: i32) -> Result<usize, FrameError> {
        if raw < 4 {
            return Err(FrameError::BadLength(raw as i64));
        }
        let len = raw as usize;
        if len > self.max_len {
            return Err(FrameError::TooLong(len));
        }
        Ok(len)
    }

    /// Take one startup-phase packet from `buf`, if complete.
    pub fn startup(&self, buf: &mut BytesMut) -> Result<Option<StartupPacket>, FrameError> {
        if buf.len() < 4 {
            return Ok(None);
        }
        let len = self.check_len(i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]))?;
        if len < 8 {
            return Err(FrameError::BadLength(len as i64));
        }
        if buf.len() < len {
            buf.reserve(len - buf.len());
            return Ok(None);
        }
        let mut pkt = buf.split_to(len).freeze();
        pkt.advance(4);
        let code = pkt.get_u32();
        Ok(Some(match code {
            SSL_REQUEST if pkt.is_empty() => StartupPacket::SslRequest,
            GSSENC_REQUEST if pkt.is_empty() => StartupPacket::GssEncRequest,
            CANCEL_REQUEST => {
                if pkt.len() < 4 {
                    return Err(FrameError::Malformed("CancelRequest"));
                }
                let pid = pkt.get_u32();
                if pkt.len() > 256 {
                    return Err(FrameError::Malformed("CancelRequest key too long"));
                }
                StartupPacket::Cancel { pid, key: pkt }
            }
            c if c >> 16 == 3 => {
                let mut params = Vec::new();
                let mut r = Reader::new(pkt);
                loop {
                    let k = r.cstr()?;
                    if k.is_empty() {
                        break;
                    }
                    let v = r.cstr()?;
                    params.push((k, v));
                }
                if !r.is_empty() {
                    return Err(FrameError::Malformed("StartupMessage trailing bytes"));
                }
                StartupPacket::Startup {
                    protocol: c,
                    params,
                }
            }
            code => StartupPacket::Unknown { code, body: pkt },
        }))
    }

    /// Take one tagged message from `buf`, if complete.
    pub fn message(&self, buf: &mut BytesMut) -> Result<Option<Message>, FrameError> {
        if buf.len() < 5 {
            return Ok(None);
        }
        let len = self.check_len(i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]))?;
        let total = len + 1;
        if buf.len() < total {
            buf.reserve(total - buf.len());
            return Ok(None);
        }
        let mut m = buf.split_to(total).freeze();
        let tag = m.get_u8();
        m.advance(4);
        Ok(Some(Message { tag, body: m }))
    }
}

pub fn encode_startup(p: &StartupPacket, out: &mut BytesMut) {
    let mut body = BytesMut::new();
    match p {
        StartupPacket::Startup { protocol, params } => {
            body.put_u32(*protocol);
            for (k, v) in params {
                put_cstr(&mut body, k);
                put_cstr(&mut body, v);
            }
            body.put_u8(0);
        }
        StartupPacket::SslRequest => body.put_u32(SSL_REQUEST),
        StartupPacket::GssEncRequest => body.put_u32(GSSENC_REQUEST),
        StartupPacket::Cancel { pid, key } => {
            body.put_u32(CANCEL_REQUEST);
            body.put_u32(*pid);
            body.put_slice(key);
        }
        StartupPacket::Unknown { code, body: b } => {
            body.put_u32(*code);
            body.put_slice(b);
        }
    }
    out.put_u32((body.len() + 4) as u32);
    out.put_slice(&body);
}

/// Write a NUL-terminated string.
pub fn put_cstr(out: &mut BytesMut, s: &str) {
    out.put_slice(s.as_bytes());
    out.put_u8(0);
}

/// Bounds-checked reader over a message body.
#[derive(Debug, Clone)]
pub struct Reader {
    b: Bytes,
}

impl Reader {
    pub fn new(b: Bytes) -> Self {
        Reader { b }
    }
    pub fn is_empty(&self) -> bool {
        self.b.is_empty()
    }
    pub fn remaining(&self) -> usize {
        self.b.len()
    }
    pub fn u8(&mut self) -> Result<u8, FrameError> {
        if self.b.is_empty() {
            return Err(FrameError::Malformed("short body"));
        }
        Ok(self.b.get_u8())
    }
    pub fn i16(&mut self) -> Result<i16, FrameError> {
        if self.b.len() < 2 {
            return Err(FrameError::Malformed("short body"));
        }
        Ok(self.b.get_i16())
    }
    pub fn i32(&mut self) -> Result<i32, FrameError> {
        if self.b.len() < 4 {
            return Err(FrameError::Malformed("short body"));
        }
        Ok(self.b.get_i32())
    }
    pub fn bytes(&mut self, n: usize) -> Result<Bytes, FrameError> {
        if self.b.len() < n {
            return Err(FrameError::Malformed("short body"));
        }
        Ok(self.b.split_to(n))
    }
    /// A NUL-terminated UTF-8 string.
    pub fn cstr(&mut self) -> Result<String, FrameError> {
        let pos = self
            .b
            .iter()
            .position(|&c| c == 0)
            .ok_or(FrameError::Malformed("missing NUL"))?;
        let s = self.b.split_to(pos);
        self.b.advance(1);
        String::from_utf8(s.to_vec()).map_err(|_| FrameError::Malformed("invalid UTF-8"))
    }
    pub fn rest(&mut self) -> Bytes {
        std::mem::take(&mut self.b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_roundtrip_and_partial() {
        let p = StartupPacket::Startup {
            protocol: PROTOCOL_3_2,
            params: vec![
                ("user".into(), "app".into()),
                ("database".into(), "bench".into()),
            ],
        };
        let mut out = BytesMut::new();
        encode_startup(&p, &mut out);
        let f = Framer::default();
        let full = out.clone();
        for cut in 0..full.len() {
            let mut b = BytesMut::from(&full[..cut]);
            assert_eq!(f.startup(&mut b), Ok(None));
        }
        let mut b = full.clone();
        assert_eq!(f.startup(&mut b), Ok(Some(p)));
        assert!(b.is_empty());
    }

    #[test]
    fn cancel_with_long_key_32() {
        let p = StartupPacket::Cancel {
            pid: 42,
            key: Bytes::from(vec![7u8; 32]),
        };
        let mut out = BytesMut::new();
        encode_startup(&p, &mut out);
        assert_eq!(Framer::default().startup(&mut out), Ok(Some(p)));
    }

    #[test]
    fn message_roundtrip_and_errors() {
        let m = Message::new(b'Q', &b"select 1\0"[..]);
        let mut out = BytesMut::new();
        m.encode(&mut out);
        m.encode(&mut out);
        let f = Framer::default();
        assert_eq!(f.message(&mut out), Ok(Some(m.clone())));
        assert_eq!(f.message(&mut out), Ok(Some(m)));
        assert_eq!(f.message(&mut out), Ok(None));
        let mut bad = BytesMut::from(&[b'Q', 0, 0, 0, 3][..]);
        assert_eq!(f.message(&mut bad), Err(FrameError::BadLength(3)));
        let mut big = BytesMut::from(&[b'Q', 0x7f, 0, 0, 0][..]);
        assert!(matches!(
            Framer::new(1024).message(&mut big),
            Err(FrameError::TooLong(_))
        ));
        let mut neg = BytesMut::from(&[b'Q', 0xff, 0xff, 0xff, 0xff][..]);
        assert!(matches!(f.message(&mut neg), Err(FrameError::BadLength(_))));
    }
}
