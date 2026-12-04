//! Backend (server → client) messages the proxies act on.

use bytes::{BufMut, Bytes, BytesMut};

use crate::{FrameError, Message, Reader, put_cstr};

/// Transaction status of `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxStatus {
    Idle,
    InTransaction,
    Failed,
}

/// A decoded backend message. Row data stays opaque (`Other`): the Edge caches the raw bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Backend {
    Authentication {
        code: i32,
        rest: Bytes,
    },
    BackendKeyData {
        pid: u32,
        /// 4 bytes in 3.0, up to 256 in 3.2.
        key: Bytes,
    },
    ParameterStatus {
        name: String,
        value: String,
    },
    ReadyForQuery(TxStatus),
    CommandComplete {
        tag: String,
    },
    /// `ErrorResponse` / `NoticeResponse` fields `(code, value)`.
    ErrorResponse {
        fields: Vec<(u8, String)>,
    },
    NoticeResponse {
        fields: Vec<(u8, String)>,
    },
    ParseComplete,
    BindComplete,
    CloseComplete,
    NoData,
    EmptyQueryResponse,
    PortalSuspended,
    Other(u8),
}

fn fields(r: &mut Reader) -> Result<Vec<(u8, String)>, FrameError> {
    let mut out = Vec::new();
    loop {
        let code = r.u8()?;
        if code == 0 {
            return Ok(out);
        }
        out.push((code, r.cstr()?));
    }
}

impl Backend {
    pub fn decode(m: &Message) -> Result<Backend, FrameError> {
        let mut r = Reader::new(m.body.clone());
        let b = match m.tag {
            b'R' => Backend::Authentication {
                code: r.i32()?,
                rest: r.rest(),
            },
            b'K' => {
                let pid = r.i32()? as u32;
                let key = r.rest();
                if key.len() < 4 || key.len() > 256 {
                    return Err(FrameError::Malformed("BackendKeyData key length"));
                }
                Backend::BackendKeyData { pid, key }
            }
            b'S' => Backend::ParameterStatus {
                name: r.cstr()?,
                value: r.cstr()?,
            },
            b'Z' => Backend::ReadyForQuery(match r.u8()? {
                b'I' => TxStatus::Idle,
                b'T' => TxStatus::InTransaction,
                b'E' => TxStatus::Failed,
                _ => return Err(FrameError::Malformed("ReadyForQuery status")),
            }),
            b'C' => Backend::CommandComplete { tag: r.cstr()? },
            b'E' => Backend::ErrorResponse {
                fields: fields(&mut r)?,
            },
            b'N' => Backend::NoticeResponse {
                fields: fields(&mut r)?,
            },
            b'1' => Backend::ParseComplete,
            b'2' => Backend::BindComplete,
            b'3' => Backend::CloseComplete,
            b'n' => Backend::NoData,
            b'I' => Backend::EmptyQueryResponse,
            b's' => Backend::PortalSuspended,
            t => return Ok(Backend::Other(t)),
        };
        if !r.is_empty() {
            return Err(FrameError::Malformed("trailing bytes"));
        }
        Ok(b)
    }

    pub fn encode(&self) -> Option<Message> {
        let mut b = BytesMut::new();
        let tag = match self {
            Backend::Authentication { code, rest } => {
                b.put_i32(*code);
                b.put_slice(rest);
                b'R'
            }
            Backend::BackendKeyData { pid, key } => {
                b.put_u32(*pid);
                b.put_slice(key);
                b'K'
            }
            Backend::ParameterStatus { name, value } => {
                put_cstr(&mut b, name);
                put_cstr(&mut b, value);
                b'S'
            }
            Backend::ReadyForQuery(s) => {
                b.put_u8(match s {
                    TxStatus::Idle => b'I',
                    TxStatus::InTransaction => b'T',
                    TxStatus::Failed => b'E',
                });
                b'Z'
            }
            Backend::CommandComplete { tag } => {
                put_cstr(&mut b, tag);
                b'C'
            }
            Backend::ErrorResponse { fields } | Backend::NoticeResponse { fields } => {
                for (c, v) in fields {
                    b.put_u8(*c);
                    put_cstr(&mut b, v);
                }
                b.put_u8(0);
                if matches!(self, Backend::ErrorResponse { .. }) {
                    b'E'
                } else {
                    b'N'
                }
            }
            Backend::ParseComplete => b'1',
            Backend::BindComplete => b'2',
            Backend::CloseComplete => b'3',
            Backend::NoData => b'n',
            Backend::EmptyQueryResponse => b'I',
            Backend::PortalSuspended => b's',
            Backend::Other(_) => return None,
        };
        Some(Message::new(tag, b.freeze()))
    }

    /// SQLSTATE of an error, if any.
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Backend::ErrorResponse { fields } => fields
                .iter()
                .find(|(c, _)| *c == b'C')
                .map(|(_, v)| v.as_str()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let msgs = vec![
            Backend::Authentication {
                code: 0,
                rest: Bytes::new(),
            },
            Backend::BackendKeyData {
                pid: 7,
                key: Bytes::from(vec![1u8; 32]),
            },
            Backend::ParameterStatus {
                name: "TimeZone".into(),
                value: "UTC".into(),
            },
            Backend::ReadyForQuery(TxStatus::InTransaction),
            Backend::CommandComplete {
                tag: "SELECT 1".into(),
            },
            Backend::ErrorResponse {
                fields: vec![(b'S', "ERROR".into()), (b'C', "40001".into())],
            },
            Backend::NoticeResponse { fields: vec![] },
            Backend::ParseComplete,
            Backend::BindComplete,
            Backend::CloseComplete,
            Backend::NoData,
            Backend::EmptyQueryResponse,
            Backend::PortalSuspended,
        ];
        for m in msgs {
            let e = m.encode().unwrap();
            assert_eq!(Backend::decode(&e).unwrap(), m);
        }
        let e = Backend::ErrorResponse {
            fields: vec![(b'C', "40001".into())],
        };
        assert_eq!(e.sqlstate(), Some("40001"));
    }
}
