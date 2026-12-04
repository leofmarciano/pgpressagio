//! Sequencer-stream messages over a byte stream.

use bytes::{Buf, BytesMut};
use pressagio_proto::{Msg, decode_msg, encode_msg};
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::io_err;

/// Read the next message. `buf` keeps the bytes of the following ones between calls.
/// Cancel safe: bytes only enter `buf` when a read completes.
pub async fn read_msg<R: AsyncRead + Unpin>(r: &mut R, buf: &mut BytesMut) -> std::io::Result<Msg> {
    loop {
        if let Some((m, n)) = decode_msg(buf).map_err(|e| io_err(format!("{e:?}")))? {
            buf.advance(n);
            return Ok(m);
        }
        if buf.capacity() - buf.len() < 4096 {
            buf.reserve(64 * 1024);
        }
        if r.read_buf(buf).await? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
    }
}

pub fn encoded(m: &Msg) -> Vec<u8> {
    let mut b = Vec::new();
    encode_msg(m, &mut b);
    b
}
