//! Sealed backpacks of cache entries carried by HTTP clients between Edges.
//!
//! An Edge (cache proxy) can hand a small set of cache entries `(key, V, T, c)`
//! to the HTTP client inside a cookie, so that another Edge serving the same
//! client can import them. The client is an untrusted courier: the backpack is
//! encrypted and authenticated with XChaCha20-Poly1305, so the client can
//! neither read nor forge the entries. Safety of the cache never depends on
//! who holds an entry; the AEAD only guarantees that an imported entry is
//! exactly what some Edge holding the key sealed.
//!
//! # Wire format (version 2)
//!
//! The cookie value is the base64url encoding (RFC 4648 §5, no padding) of:
//!
//! ```text
//! +---------+-------------+--------------+------------------+---------------------------------+
//! | version | key id      | epoch        | nonce            | ciphertext || 16-byte Poly1305 |
//! | 1 byte  | u32 BE      | u64 BE       | 24 random bytes  | tag of zstd(payload)            |
//! +---------+-------------+--------------+------------------+---------------------------------+
//!  \__________________ clear header, 37 bytes _____________/
//! ```
//!
//! * `version` is [`VERSION`] (`2`; version 1 had no lane certificates and is refused).
//! * `key id` selects the key in the [`Keyring`]; sealing always uses
//!   [`Keyring::current`], opening accepts any id present in the keyring, which
//!   makes key rotation a two-step process (add the new key everywhere, then
//!   switch `current`).
//! * `epoch` is checked against the caller's epoch from the clear header,
//!   before any decryption, and a mismatch yields [`OpenError::WrongEpoch`].
//!   With a quorum of announcers there is no single epoch: the Edge seals
//!   with epoch 0 and every item carries the epoch of each lane certificate.
//! * The nonce is 24 bytes from the operating system CSPRNG; with
//!   XChaCha20 random nonces are safe for any realistic number of seals.
//!
//! The associated data is
//! `b"pressagio-backpack-v2" || header (37 bytes) || u32 BE len(app) || app`,
//! so the version, key id, epoch, nonce and application are all authenticated:
//! a backpack sealed for one application or epoch cannot be opened for another.
//!
//! The plaintext is a single zstd frame (RFC 8878) of the payload, compressed
//! at level 3; when compression would expand the payload (incompressible
//! values), the frame stores it in raw blocks instead, so the framing overhead
//! is at most a dozen bytes:
//!
//! ```text
//! u16 item count
//! per item:
//!   key        [u8; 32]
//!   c          u64        certified-through tick
//!   catalog    u64
//!   classes    u16        lead-class bitmask
//!   n_tokens   u16
//!   tokens     n_tokens x u64
//!   n_lanes    u8         lane certificates (0 with one Sequencer)
//!   per lane:  lane u8, epoch u64, c u64, catalog u64
//!   value_len  u32
//!   value      value_len bytes
//! ```
//!
//! All integers are big-endian. Trailing bytes after the last item are
//! rejected. [`Item::encoded_len`] is the size of one item in this payload.
//!
//! # Limits
//!
//! * [`seal`] fails with [`Error::TooLarge`] when the cookie value would exceed
//!   the caller's `limit` (in bytes of the final base64 text).
//!   [`payload_capacity`] gives a conservative budget: if the sum of
//!   [`Item::encoded_len`] is at most `payload_capacity(limit)`, `seal` never
//!   exceeds `limit`, whatever the compressibility of the values.
//! * [`open`] rejects inputs longer than [`MAX_COOKIE_LEN`]
//!   (`2 * DEFAULT_LIMIT`) before decoding anything, and payloads that
//!   decompress to more than [`MAX_DECOMPRESSED`] bytes (decompression bombs).
//!
//! # What the seal does not provide
//!
//! * **No replay protection.** A backpack can be opened any number of times,
//!   by any Edge, until the epoch changes or its key is removed from the
//!   keyring. This is intentional: freshness of an imported entry is not a
//!   property of the seal but of the cache itself (the entry is only served if
//!   it is still certified current against the invalidation stream at the
//!   importing Edge). The seal only proves origin and integrity.
//! * **Length is not hidden.** The cookie length reveals the compressed size of
//!   the payload. Do not mix attacker-chosen and secret bytes in one backpack
//!   if that matters (compression length side channel).

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use std::fmt;
use std::io::Read as _;
use zeroize::Zeroizing;

pub mod knapsack;

#[cfg(test)]
mod tests;

/// Default size limit, in bytes of cookie text, for one backpack.
pub const DEFAULT_LIMIT: usize = 4096;
/// Wire format version written in the first header byte.
pub const VERSION: u8 = 2;
/// Nonce length of XChaCha20-Poly1305.
pub const NONCE_LEN: usize = 24;
/// Clear header length: version, key id, epoch, nonce.
pub const HEADER_LEN: usize = 1 + 4 + 8 + NONCE_LEN;
/// Poly1305 authentication tag length.
pub const TAG_LEN: usize = 16;
/// Longest cookie value [`open`] accepts, checked before base64 decoding.
pub const MAX_COOKIE_LEN: usize = 2 * DEFAULT_LIMIT;
/// Largest decompressed payload [`open`] accepts.
pub const MAX_DECOMPRESSED: usize = 1 << 20;

const AAD_PREFIX: &[u8] = b"pressagio-backpack-v2";
const ZSTD_LEVEL: i32 = 3;
/// zstd window cap for decoding (2^20 = 1 MiB, matching [`MAX_DECOMPRESSED`]).
const ZSTD_WINDOW_LOG_MAX: u32 = 20;
/// Payload bytes of an item excluding tokens, lane certificates and value bytes.
const ITEM_FIXED_LEN: usize = 32 + 8 + 8 + 2 + 2 + 1 + 4;
/// Payload bytes of one lane certificate.
const LANE_CERT_LEN: usize = 1 + 8 + 8 + 8;
/// Most lane certificates in one item.
pub const MAX_LANE_CERTS: usize = 16;
/// Payload bytes before the first item (the item count).
const PAYLOAD_PREFIX_LEN: usize = 2;

/// One cache entry carried in a backpack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub key: [u8; 32],
    /// Certified-through tick.
    pub c: u64,
    /// Catalog version.
    pub catalog: u64,
    /// Bitmask of lead classes the entry depends on.
    pub classes: u16,
    /// Footprint tokens T (sorted and deduplicated by the caller; not checked).
    pub tokens: Vec<u64>,
    /// With a quorum of announcers: the certificate of each lane, `c` and
    /// `catalog` above are then unused. Empty with one Sequencer.
    pub lanes: Vec<LaneCert>,
    /// Exact response bytes.
    pub value: Vec<u8>,
}

/// One lane's certificate of an item, used with a quorum of announcers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaneCert {
    pub lane: u8,
    pub epoch: u64,
    pub c: u64,
    pub catalog: u64,
}

impl Item {
    /// Bytes this item takes in the uncompressed payload.
    pub fn encoded_len(&self) -> usize {
        ITEM_FIXED_LEN + 8 * self.tokens.len() + LANE_CERT_LEN * self.lanes.len() + self.value.len()
    }
}

/// Errors from [`seal`] and [`Keyring`] construction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// The sealed cookie would exceed the caller's limit (or the payload would
    /// exceed [`MAX_DECOMPRESSED`], which [`open`] would refuse anyway).
    TooLarge,
    /// More than `u16::MAX` items.
    TooManyItems,
    /// An item has more than `u16::MAX` tokens.
    TooManyTokens,
    /// An item value is longer than `u32::MAX` bytes.
    ValueTooLong,
    /// An item has more than [`MAX_LANE_CERTS`] lane certificates.
    TooManyLanes,
    /// The keyring has no keys.
    NoKeys,
    /// The same key id appears twice.
    DuplicateKeyId(u32),
    /// The `current` key id is not in the keyring.
    UnknownCurrentKey(u32),
    /// The key specification string is malformed. The message never contains
    /// key material.
    InvalidKeySpec(String),
    /// The operating system random number generator failed.
    Random,
    /// zstd compression failed.
    Compression,
    /// AEAD encryption failed.
    Encryption,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::TooLarge => f.write_str("backpack exceeds the size limit"),
            Error::TooManyItems => f.write_str("backpack has more than 65535 items"),
            Error::TooManyTokens => f.write_str("item has more than 65535 tokens"),
            Error::ValueTooLong => f.write_str("item value longer than u32::MAX bytes"),
            Error::TooManyLanes => f.write_str("item has too many lane certificates"),
            Error::NoKeys => f.write_str("keyring has no keys"),
            Error::DuplicateKeyId(id) => write!(f, "duplicate key id {id}"),
            Error::UnknownCurrentKey(id) => write!(f, "current key id {id} is not in the keyring"),
            Error::InvalidKeySpec(msg) => write!(f, "invalid key spec: {msg}"),
            Error::Random => f.write_str("random number generator failure"),
            Error::Compression => f.write_str("compression failure"),
            Error::Encryption => f.write_str("encryption failure"),
        }
    }
}

impl std::error::Error for Error {}

/// Reasons [`open`] rejects a cookie value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenError {
    /// Input longer than [`MAX_COOKIE_LEN`].
    Oversized,
    /// Not valid base64url, or too short to hold a header and a tag.
    Malformed,
    /// Unknown wire format version.
    UnsupportedVersion,
    /// The clear header names another epoch.
    WrongEpoch,
    /// The key id is not in the keyring.
    UnknownKeyId(u32),
    /// Authentication failed: tampered, wrong application, or wrong key.
    Tampered,
    /// The decrypted plaintext is not a valid zstd stream.
    Decompression,
    /// The payload decompresses to more than [`MAX_DECOMPRESSED`] bytes.
    DecompressionBomb,
    /// The decompressed payload is truncated, inconsistent or has trailing bytes.
    MalformedPayload,
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::Oversized => f.write_str("backpack cookie too long"),
            OpenError::Malformed => f.write_str("malformed backpack cookie"),
            OpenError::UnsupportedVersion => f.write_str("unsupported backpack version"),
            OpenError::WrongEpoch => f.write_str("backpack sealed for another epoch"),
            OpenError::UnknownKeyId(id) => write!(f, "unknown backpack key id {id}"),
            OpenError::Tampered => f.write_str("backpack authentication failed"),
            OpenError::Decompression => f.write_str("backpack decompression failed"),
            OpenError::DecompressionBomb => f.write_str("backpack payload too large"),
            OpenError::MalformedPayload => f.write_str("malformed backpack payload"),
        }
    }
}

impl std::error::Error for OpenError {}

/// Sealing keys indexed by a numeric id, plus the id used for sealing.
///
/// Key material is zeroized on drop and never printed by `Debug`.
pub struct Keyring {
    keys: Vec<(u32, Zeroizing<[u8; 32]>)>,
    current: u32,
}

impl Keyring {
    /// Builds a keyring. Fails on an empty key list, duplicate ids, or a
    /// `current` id that is not present.
    pub fn new(keys: Vec<(u32, [u8; 32])>, current: u32) -> Result<Keyring, Error> {
        if keys.is_empty() {
            return Err(Error::NoKeys);
        }
        let mut stored: Vec<(u32, Zeroizing<[u8; 32]>)> = Vec::with_capacity(keys.len());
        for (id, key) in keys {
            let key = Zeroizing::new(key);
            if stored.iter().any(|(existing, _)| *existing == id) {
                return Err(Error::DuplicateKeyId(id));
            }
            stored.push((id, key));
        }
        if !stored.iter().any(|(id, _)| *id == current) {
            return Err(Error::UnknownCurrentKey(current));
        }
        Ok(Keyring {
            keys: stored,
            current,
        })
    }

    /// Parses `"1:<64 hex chars>,2:<64 hex chars>"`. Whitespace around ids,
    /// keys and commas is ignored, as are empty entries. `current` is the id
    /// used to seal.
    pub fn parse(spec: &str, current: u32) -> Result<Keyring, Error> {
        let mut keys = Vec::new();
        for (index, entry) in spec.split(',').enumerate() {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let Some((id, hex)) = entry.split_once(':') else {
                return Err(Error::InvalidKeySpec(format!(
                    "entry {index}: expected <id>:<hex key>"
                )));
            };
            let id: u32 = id.trim().parse().map_err(|_| {
                Error::InvalidKeySpec(format!("entry {index}: key id is not a u32"))
            })?;
            let key = parse_hex_key(hex.trim()).ok_or_else(|| {
                Error::InvalidKeySpec(format!(
                    "entry {index} (id {id}): key must be exactly 64 hex characters"
                ))
            })?;
            keys.push((id, *key));
        }
        Keyring::new(keys, current)
    }

    /// The key id used by [`seal`].
    pub fn current(&self) -> u32 {
        self.current
    }

    /// Key ids present in the keyring, in insertion order.
    pub fn key_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.keys.iter().map(|(id, _)| *id)
    }

    fn cipher(&self, id: u32) -> Option<XChaCha20Poly1305> {
        self.keys
            .iter()
            .find(|(k, _)| *k == id)
            .and_then(|(_, key)| XChaCha20Poly1305::new_from_slice(&key[..]).ok())
    }
}

impl fmt::Debug for Keyring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keyring")
            .field("key_ids", &self.key_ids().collect::<Vec<_>>())
            .field("current", &self.current)
            .finish_non_exhaustive()
    }
}

fn parse_hex_key(hex: &str) -> Option<Zeroizing<[u8; 32]>> {
    fn nibble(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }
    let bytes = hex.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut key = Zeroizing::new([0u8; 32]);
    for (out, pair) in key.iter_mut().zip(bytes.chunks_exact(2)) {
        *out = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(key)
}

/// Seals `items` for `epoch` and application `app`. Returns the cookie value
/// (base64url, no padding).
///
/// Fails with [`Error::TooLarge`] if the encoded result exceeds `limit` bytes.
pub fn seal(
    kr: &Keyring,
    epoch: u64,
    app: &[u8],
    items: &[Item],
    limit: usize,
) -> Result<String, Error> {
    let payload = encode_payload(items)?;
    let compressed = compress(&payload)?;
    if base64_len(HEADER_LEN + compressed.len() + TAG_LEN) > limit {
        return Err(Error::TooLarge);
    }
    let blob = seal_compressed(kr, epoch, app, &compressed)?;
    Ok(URL_SAFE_NO_PAD.encode(blob))
}

/// Opens a cookie value produced by [`seal`] with the same epoch and `app`.
///
/// Rejects malformed input, unknown key ids, another epoch (checked from the
/// clear header before decryption), any tampering, inputs longer than
/// [`MAX_COOKIE_LEN`], payloads decompressing to more than
/// [`MAX_DECOMPRESSED`] bytes, and malformed payloads or trailing bytes.
///
/// Replays are not detected; see the crate documentation.
pub fn open(kr: &Keyring, epoch: u64, app: &[u8], cookie: &str) -> Result<Vec<Item>, OpenError> {
    if cookie.len() > MAX_COOKIE_LEN {
        return Err(OpenError::Oversized);
    }
    let blob = URL_SAFE_NO_PAD
        .decode(cookie.as_bytes())
        .map_err(|_| OpenError::Malformed)?;
    if blob.len() < HEADER_LEN + TAG_LEN {
        return Err(OpenError::Malformed);
    }
    let (header, ciphertext) = blob.split_at(HEADER_LEN);
    let mut r = Reader::new(header);
    let version = r.u8().ok_or(OpenError::Malformed)?;
    let key_id = r.u32().ok_or(OpenError::Malformed)?;
    let sealed_epoch = r.u64().ok_or(OpenError::Malformed)?;
    let nonce = r.take(NONCE_LEN).ok_or(OpenError::Malformed)?;
    if version != VERSION {
        return Err(OpenError::UnsupportedVersion);
    }
    if sealed_epoch != epoch {
        return Err(OpenError::WrongEpoch);
    }
    let cipher = kr.cipher(key_id).ok_or(OpenError::UnknownKeyId(key_id))?;
    let aad = build_aad(header, app);
    let nonce = XNonce::try_from(nonce).map_err(|_| OpenError::Malformed)?;
    let compressed = cipher
        .decrypt(
            &nonce,
            Payload {
                msg: ciphertext,
                aad: &aad,
            },
        )
        .map_err(|_| OpenError::Tampered)?;
    let payload = decompress_capped(&compressed)?;
    decode_payload(&payload)
}

/// Largest sum of [`Item::encoded_len`] that [`seal`] is guaranteed to fit in
/// `limit` bytes of cookie text, for any value bytes (compressible or not).
///
/// It accounts for the header, the tag, the item count, the worst-case zstd
/// framing (a raw-block frame, used when compression would expand the
/// payload) and base64 expansion, so
/// `limit - payload_capacity(limit)` bounds the encoding overhead. Returns 0
/// when `limit` cannot hold even an empty backpack (then `seal` may fail for
/// any input).
pub fn payload_capacity(limit: usize) -> usize {
    let fits = |sum: usize| sealed_len_bound(sum).is_some_and(|len| len <= limit);
    if !fits(0) {
        return 0;
    }
    // The encoded form is always longer than the payload, so the answer is < limit.
    let (mut lo, mut hi) = (0usize, limit);
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Worst-case cookie length for items whose encoded lengths sum to `items_len`.
fn sealed_len_bound(items_len: usize) -> Option<usize> {
    let payload = items_len.checked_add(PAYLOAD_PREFIX_LEN)?;
    if payload > MAX_DECOMPRESSED {
        // Larger payloads are refused by `seal`; their bound is irrelevant.
        return None;
    }
    Some(base64_len(HEADER_LEN + raw_frame_len(payload) + TAG_LEN))
}

/// Compresses `payload` into a single zstd frame, never larger than
/// [`raw_frame_len`]: if zstd expands the input (incompressible values), an
/// equivalent zstd frame made of raw (stored) blocks is used instead. Both are
/// standard zstd frames (RFC 8878) and decode identically.
fn compress(payload: &[u8]) -> Result<Vec<u8>, Error> {
    let compressed = zstd::bulk::compress(payload, ZSTD_LEVEL).map_err(|_| Error::Compression)?;
    if compressed.len() <= raw_frame_len(payload.len()) {
        Ok(compressed)
    } else {
        Ok(raw_frame(payload))
    }
}

const ZSTD_MAGIC: [u8; 4] = 0xFD2F_B528u32.to_le_bytes();
const ZSTD_MAX_BLOCK: usize = 128 * 1024;

/// Frame content size field length for a single-segment frame of `n` bytes.
fn raw_frame_fcs_len(n: usize) -> usize {
    if n < 256 {
        1
    } else if n < 65536 + 256 {
        2
    } else {
        4
    }
}

/// Size of [`raw_frame`] for `n` bytes of content (`n <= u32::MAX`).
fn raw_frame_len(n: usize) -> usize {
    let blocks = n.div_ceil(ZSTD_MAX_BLOCK).max(1);
    ZSTD_MAGIC.len() + 1 + raw_frame_fcs_len(n) + 3 * blocks + n
}

/// A single-segment zstd frame storing `data` in raw blocks, no checksum.
/// Only called for payloads of at most [`MAX_DECOMPRESSED`] bytes.
fn raw_frame(data: &[u8]) -> Vec<u8> {
    let n = data.len();
    let mut out = Vec::with_capacity(raw_frame_len(n));
    out.extend_from_slice(&ZSTD_MAGIC);
    // Frame_Header_Descriptor: FCS_Field_Size flag in bits 7-6,
    // Single_Segment_flag in bit 5, no checksum, no dictionary.
    let fcs_len = raw_frame_fcs_len(n);
    let fcs_flag: u8 = match fcs_len {
        1 => 0,
        2 => 1,
        _ => 2,
    };
    out.push((fcs_flag << 6) | (1 << 5));
    match fcs_len {
        // The 2-byte field stores the size minus 256.
        1 => out.push(n as u8),
        2 => out.extend_from_slice(&((n - 256) as u16).to_le_bytes()),
        _ => out.extend_from_slice(&(n as u32).to_le_bytes()),
    }
    let mut chunks = data.chunks(ZSTD_MAX_BLOCK).peekable();
    if chunks.peek().is_none() {
        // Empty content: one empty last raw block.
        out.extend_from_slice(&[1, 0, 0]);
    }
    while let Some(chunk) = chunks.next() {
        let last = u32::from(chunks.peek().is_none());
        // Block_Header (24 bits LE): Last_Block bit 0, Block_Type 0 (raw) in
        // bits 1-2, Block_Size in bits 3-23.
        let header = last | ((chunk.len() as u32) << 3);
        out.extend_from_slice(&header.to_le_bytes()[..3]);
        out.extend_from_slice(chunk);
    }
    out
}

/// Length of the unpadded base64 encoding of `n` bytes.
fn base64_len(n: usize) -> usize {
    (n / 3) * 4
        + match n % 3 {
            0 => 0,
            1 => 2,
            _ => 3,
        }
}

fn build_header(key_id: u32, epoch: u64, nonce: &[u8; NONCE_LEN]) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0] = VERSION;
    header[1..5].copy_from_slice(&key_id.to_be_bytes());
    header[5..13].copy_from_slice(&epoch.to_be_bytes());
    header[13..].copy_from_slice(nonce);
    header
}

fn build_aad(header: &[u8], app: &[u8]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_PREFIX.len() + header.len() + 4 + app.len());
    aad.extend_from_slice(AAD_PREFIX);
    aad.extend_from_slice(header);
    // Apps longer than u32::MAX are not realistic; saturating keeps the AAD
    // injective for every realistic input and never panics.
    aad.extend_from_slice(&u32::try_from(app.len()).unwrap_or(u32::MAX).to_be_bytes());
    aad.extend_from_slice(app);
    aad
}

/// Encrypts an already compressed plaintext and returns the binary blob.
fn seal_compressed(
    kr: &Keyring,
    epoch: u64,
    app: &[u8],
    compressed: &[u8],
) -> Result<Vec<u8>, Error> {
    let mut nonce = [0u8; NONCE_LEN];
    getrandom::fill(&mut nonce).map_err(|_| Error::Random)?;
    let header = build_header(kr.current, epoch, &nonce);
    let aad = build_aad(&header, app);
    let cipher = kr
        .cipher(kr.current)
        .ok_or(Error::UnknownCurrentKey(kr.current))?;
    let ciphertext = cipher
        .encrypt(
            &XNonce::from(nonce),
            Payload {
                msg: compressed,
                aad: &aad,
            },
        )
        .map_err(|_| Error::Encryption)?;
    let mut blob = Vec::with_capacity(HEADER_LEN + ciphertext.len());
    blob.extend_from_slice(&header);
    blob.extend_from_slice(&ciphertext);
    Ok(blob)
}

fn encode_payload(items: &[Item]) -> Result<Vec<u8>, Error> {
    let count = u16::try_from(items.len()).map_err(|_| Error::TooManyItems)?;
    let total = items
        .iter()
        .map(Item::encoded_len)
        .fold(PAYLOAD_PREFIX_LEN, usize::saturating_add);
    if total > MAX_DECOMPRESSED {
        return Err(Error::TooLarge);
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&count.to_be_bytes());
    for item in items {
        let n_tokens = u16::try_from(item.tokens.len()).map_err(|_| Error::TooManyTokens)?;
        let value_len = u32::try_from(item.value.len()).map_err(|_| Error::ValueTooLong)?;
        out.extend_from_slice(&item.key);
        out.extend_from_slice(&item.c.to_be_bytes());
        out.extend_from_slice(&item.catalog.to_be_bytes());
        out.extend_from_slice(&item.classes.to_be_bytes());
        out.extend_from_slice(&n_tokens.to_be_bytes());
        for token in &item.tokens {
            out.extend_from_slice(&token.to_be_bytes());
        }
        if item.lanes.len() > MAX_LANE_CERTS {
            return Err(Error::TooManyLanes);
        }
        out.push(item.lanes.len() as u8);
        for l in &item.lanes {
            out.push(l.lane);
            out.extend_from_slice(&l.epoch.to_be_bytes());
            out.extend_from_slice(&l.c.to_be_bytes());
            out.extend_from_slice(&l.catalog.to_be_bytes());
        }
        out.extend_from_slice(&value_len.to_be_bytes());
        out.extend_from_slice(&item.value);
    }
    debug_assert_eq!(out.len(), total);
    Ok(out)
}

fn decompress_capped(compressed: &[u8]) -> Result<Vec<u8>, OpenError> {
    let mut decoder = zstd::stream::read::Decoder::with_buffer(compressed)
        .map_err(|_| OpenError::Decompression)?;
    decoder
        .window_log_max(ZSTD_WINDOW_LOG_MAX)
        .map_err(|_| OpenError::Decompression)?;
    let mut out = Vec::new();
    // Read one byte past the cap to detect overflow without unbounded allocation.
    let cap = u64::try_from(MAX_DECOMPRESSED)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    decoder
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|_| OpenError::Decompression)?;
    if out.len() > MAX_DECOMPRESSED {
        return Err(OpenError::DecompressionBomb);
    }
    Ok(out)
}

fn decode_payload(payload: &[u8]) -> Result<Vec<Item>, OpenError> {
    let bad = || OpenError::MalformedPayload;
    let mut r = Reader::new(payload);
    let count = usize::from(r.u16().ok_or_else(bad)?);
    let mut items = Vec::with_capacity(count.min(r.remaining() / ITEM_FIXED_LEN));
    for _ in 0..count {
        let key: [u8; 32] = r.array().ok_or_else(bad)?;
        let c = r.u64().ok_or_else(bad)?;
        let catalog = r.u64().ok_or_else(bad)?;
        let classes = r.u16().ok_or_else(bad)?;
        let n_tokens = usize::from(r.u16().ok_or_else(bad)?);
        if n_tokens * 8 > r.remaining() {
            return Err(bad());
        }
        let mut tokens = Vec::with_capacity(n_tokens);
        for _ in 0..n_tokens {
            tokens.push(r.u64().ok_or_else(bad)?);
        }
        let n_lanes = usize::from(r.u8().ok_or_else(bad)?);
        if n_lanes > MAX_LANE_CERTS {
            return Err(bad());
        }
        let mut lanes = Vec::with_capacity(n_lanes);
        for _ in 0..n_lanes {
            lanes.push(LaneCert {
                lane: r.u8().ok_or_else(bad)?,
                epoch: r.u64().ok_or_else(bad)?,
                c: r.u64().ok_or_else(bad)?,
                catalog: r.u64().ok_or_else(bad)?,
            });
        }
        let value_len = usize::try_from(r.u32().ok_or_else(bad)?).map_err(|_| bad())?;
        let value = r.take(value_len).ok_or_else(bad)?.to_vec();
        items.push(Item {
            key,
            c,
            catalog,
            classes,
            tokens,
            lanes,
            value,
        });
    }
    if r.remaining() != 0 {
        return Err(bad());
    }
    Ok(items)
}

/// Bounds-checked big-endian reader.
struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    fn remaining(&self) -> usize {
        self.buf.len()
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len() < n {
            return None;
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn u8(&mut self) -> Option<u8> {
        self.array::<1>().map(|b| b[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }
}
