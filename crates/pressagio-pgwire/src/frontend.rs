//! Frontend (client → server) messages the proxies act on.

use bytes::{BufMut, Bytes, BytesMut};

use crate::{FrameError, Message, Reader, put_cstr};

/// A decoded frontend message. Anything else is [`Frontend::Other`] and passes through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frontend {
    Query {
        sql: String,
    },
    Parse {
        statement: String,
        sql: String,
        param_types: Vec<u32>,
    },
    Bind {
        portal: String,
        statement: String,
        param_formats: Vec<i16>,
        /// `None` = SQL NULL.
        params: Vec<Option<Bytes>>,
        result_formats: Vec<i16>,
    },
    Execute {
        portal: String,
        max_rows: i32,
    },
    Describe {
        kind: u8,
        name: String,
    },
    Close {
        kind: u8,
        name: String,
    },
    Sync,
    Flush,
    Terminate,
    Other(u8),
}

impl Frontend {
    pub fn decode(m: &Message) -> Result<Frontend, FrameError> {
        let mut r = Reader::new(m.body.clone());
        let f = match m.tag {
            b'Q' => Frontend::Query { sql: r.cstr()? },
            b'P' => {
                let statement = r.cstr()?;
                let sql = r.cstr()?;
                let n = r.i16()?;
                if n < 0 {
                    return Err(FrameError::Malformed("Parse: negative count"));
                }
                let mut param_types = Vec::with_capacity((n as usize).min(r.remaining() / 4));
                for _ in 0..n {
                    param_types.push(r.i32()? as u32);
                }
                Frontend::Parse {
                    statement,
                    sql,
                    param_types,
                }
            }
            b'B' => {
                let portal = r.cstr()?;
                let statement = r.cstr()?;
                let nf = r.i16()?;
                if nf < 0 {
                    return Err(FrameError::Malformed("Bind: negative count"));
                }
                let mut param_formats = Vec::with_capacity((nf as usize).min(r.remaining() / 2));
                for _ in 0..nf {
                    param_formats.push(r.i16()?);
                }
                let np = r.i16()?;
                if np < 0 {
                    return Err(FrameError::Malformed("Bind: negative count"));
                }
                let mut params = Vec::with_capacity((np as usize).min(r.remaining() / 4));
                for _ in 0..np {
                    let len = r.i32()?;
                    if len == -1 {
                        params.push(None);
                    } else if len < 0 {
                        return Err(FrameError::Malformed("Bind: negative length"));
                    } else {
                        params.push(Some(r.bytes(len as usize)?));
                    }
                }
                let nr = r.i16()?;
                if nr < 0 {
                    return Err(FrameError::Malformed("Bind: negative count"));
                }
                let mut result_formats = Vec::with_capacity((nr as usize).min(r.remaining() / 2));
                for _ in 0..nr {
                    result_formats.push(r.i16()?);
                }
                Frontend::Bind {
                    portal,
                    statement,
                    param_formats,
                    params,
                    result_formats,
                }
            }
            b'E' => Frontend::Execute {
                portal: r.cstr()?,
                max_rows: r.i32()?,
            },
            b'D' => Frontend::Describe {
                kind: r.u8()?,
                name: r.cstr()?,
            },
            b'C' => Frontend::Close {
                kind: r.u8()?,
                name: r.cstr()?,
            },
            b'S' => Frontend::Sync,
            b'H' => Frontend::Flush,
            b'X' => Frontend::Terminate,
            t => return Ok(Frontend::Other(t)),
        };
        if !r.is_empty() {
            return Err(FrameError::Malformed("trailing bytes"));
        }
        Ok(f)
    }

    /// Encode (for messages the proxies generate themselves). `Other` cannot be encoded.
    pub fn encode(&self) -> Option<Message> {
        let mut b = BytesMut::new();
        let tag = match self {
            Frontend::Query { sql } => {
                put_cstr(&mut b, sql);
                b'Q'
            }
            Frontend::Parse {
                statement,
                sql,
                param_types,
            } => {
                put_cstr(&mut b, statement);
                put_cstr(&mut b, sql);
                b.put_i16(param_types.len() as i16);
                for t in param_types {
                    b.put_u32(*t);
                }
                b'P'
            }
            Frontend::Bind {
                portal,
                statement,
                param_formats,
                params,
                result_formats,
            } => {
                put_cstr(&mut b, portal);
                put_cstr(&mut b, statement);
                b.put_i16(param_formats.len() as i16);
                for f in param_formats {
                    b.put_i16(*f);
                }
                b.put_i16(params.len() as i16);
                for p in params {
                    match p {
                        None => b.put_i32(-1),
                        Some(v) => {
                            b.put_i32(v.len() as i32);
                            b.put_slice(v);
                        }
                    }
                }
                b.put_i16(result_formats.len() as i16);
                for f in result_formats {
                    b.put_i16(*f);
                }
                b'B'
            }
            Frontend::Execute { portal, max_rows } => {
                put_cstr(&mut b, portal);
                b.put_i32(*max_rows);
                b'E'
            }
            Frontend::Describe { kind, name } => {
                b.put_u8(*kind);
                put_cstr(&mut b, name);
                b'D'
            }
            Frontend::Close { kind, name } => {
                b.put_u8(*kind);
                put_cstr(&mut b, name);
                b'C'
            }
            Frontend::Sync => b'S',
            Frontend::Flush => b'H',
            Frontend::Terminate => b'X',
            Frontend::Other(_) => return None,
        };
        Some(Message::new(tag, b.freeze()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let msgs = vec![
            Frontend::Query {
                sql: "select 1".into(),
            },
            Frontend::Parse {
                statement: "s1".into(),
                sql: "select $1::int".into(),
                param_types: vec![23],
            },
            Frontend::Bind {
                portal: "".into(),
                statement: "s1".into(),
                param_formats: vec![0],
                params: vec![Some(Bytes::from_static(b"42")), None],
                result_formats: vec![1],
            },
            Frontend::Execute {
                portal: "".into(),
                max_rows: 0,
            },
            Frontend::Describe {
                kind: b'S',
                name: "s1".into(),
            },
            Frontend::Close {
                kind: b'P',
                name: "".into(),
            },
            Frontend::Sync,
            Frontend::Flush,
            Frontend::Terminate,
        ];
        for m in msgs {
            let e = m.encode().unwrap();
            assert_eq!(Frontend::decode(&e).unwrap(), m);
        }
    }

    #[test]
    fn rejects_garbage() {
        assert!(Frontend::decode(&Message::new(b'Q', &b"no nul"[..])).is_err());
        assert!(Frontend::decode(&Message::new(b'B', &b"\0\0\xff\xff"[..])).is_err());
        assert!(Frontend::decode(&Message::new(b'S', &b"x"[..])).is_err());
    }
}
