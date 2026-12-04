//! Tokens: 8 bytes of SHA-256 of `ALL`, `TABLE(R)`, `PK(R, pk)` or `COL(R, column, value)`.
//!
//! The preimage format is shared, byte for byte, with the trigger in `sql/install.sql`
//! (function `pressagio.token`). Any change here must change the SQL too; the test
//! `token_vectors` pins known values and an integration test compares both sides.
//!
//! Preimages (UTF-8, no terminator):
//! * `ALL`            → `pressagio:ALL`
//! * `TABLE(R)`       → `pressagio:T:<R>`
//! * `PK(R, v)`       → `pressagio:P:<R>:<canonical v>`
//! * `COL(R, c, v)`   → `pressagio:C:<R>:<octet length of c>:<c>:<canonical v>`
//! * `RANGE(R, c, l, p)` → `pressagio:R:<R>:<octet length of c>:<c>:<l>:<p>`, where `p` is
//!   the decimal `(v + 2^63) / 16^l` (integer division) for an integer `v` and `0 <= l <= 15`
//!
//! `R` is the decimal logical id of the root table (from `pressagio.tracked`). The column name
//! is length-prefixed so that a `:` inside a quoted identifier cannot create ambiguity; `R` is
//! an integer and the value is the last component, so the encoding is injective.
//!
//! Canonical values (fine-grained types only): integers as 64-bit decimal,
//! `uuid` in lowercase with hyphens, `bool` as `true`/`false`, `text`/`varchar` as their UTF-8
//! bytes. Every other type only ever produces `TABLE(R)`.

use sha2::{Digest, Sha256};

/// A footprint token. The first 8 bytes of the SHA-256 digest, big-endian.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token(pub u64);

impl core::fmt::Debug for Token {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl Token {
    /// Token of an arbitrary preimage.
    pub fn from_preimage(bytes: &[u8]) -> Token {
        let d = Sha256::digest(bytes);
        let mut b = [0u8; 8];
        b.copy_from_slice(&d[..8]);
        Token(u64::from_be_bytes(b))
    }

    /// `ALL` = `sha256("pressagio:ALL")[..8]`, precomputed (every serve check and every
    /// registration reads it; the test `token_vectors` recomputes it).
    pub const ALL: Token = Token(0x6e26_f1e3_f8fc_0caa);

    /// `ALL`: touched by every DDL and checked by every read.
    pub const fn all() -> Token {
        Token::ALL
    }

    /// Token of a preimage given in pieces (hashed in place, without building the string).
    fn from_parts(parts: &[&[u8]]) -> Token {
        let mut h = Sha256::new();
        for p in parts {
            h.update(p);
        }
        let d = h.finalize();
        let mut b = [0u8; 8];
        b.copy_from_slice(&d[..8]);
        Token(u64::from_be_bytes(b))
    }

    /// `TABLE(R)`.
    pub fn table(root: u32) -> Token {
        let mut r = Decimal::default();
        Token::from_parts(&[b"pressagio:T:", r.of(root as u64)])
    }

    /// `PK(R, v)` with `v` already canonical.
    pub fn pk(root: u32, canonical: &str) -> Token {
        let mut r = Decimal::default();
        Token::from_parts(&[
            b"pressagio:P:",
            r.of(root as u64),
            b":",
            canonical.as_bytes(),
        ])
    }

    /// `COL(R, c, v)` with `v` already canonical.
    pub fn col(root: u32, column: &str, canonical: &str) -> Token {
        let (mut r, mut n) = (Decimal::default(), Decimal::default());
        Token::from_parts(&[
            b"pressagio:C:",
            r.of(root as u64),
            b":",
            n.of(column.len() as u64),
            b":",
            column.as_bytes(),
            b":",
            canonical.as_bytes(),
        ])
    }

    /// `RANGE(R, c, l, p)`: block `p` of level `l` (`16^l` values) of the order-preserving
    /// unsigned image of an integer column (dyadic range tokens).
    pub fn range(root: u32, column: &str, level: u32, prefix: u64) -> Token {
        let (mut r, mut n, mut l, mut p) = (
            Decimal::default(),
            Decimal::default(),
            Decimal::default(),
            Decimal::default(),
        );
        Token::from_parts(&[
            b"pressagio:R:",
            r.of(root as u64),
            b":",
            n.of(column.len() as u64),
            b":",
            column.as_bytes(),
            b":",
            l.of(level as u64),
            b":",
            p.of(prefix),
        ])
    }

    /// 16 lowercase hex digits, the representation used inside `pressagio.fp`.
    pub fn to_hex(self) -> String {
        format!("{:016x}", self.0)
    }

    /// Parse a footprint string (concatenation of 16-hex-digit tokens, as written by the
    /// trigger). Returns `None` if the string is malformed: the caller must then treat the
    /// footprint as `{ALL}` (fail closed).
    pub fn parse_footprint(s: &str) -> Option<Vec<Token>> {
        let s = s.trim();
        if !s.len().is_multiple_of(16) {
            return None;
        }
        let mut out = Vec::with_capacity(s.len() / 16);
        for chunk in s.as_bytes().chunks(16) {
            let hex = core::str::from_utf8(chunk).ok()?;
            if !hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return None;
            }
            out.push(Token(u64::from_str_radix(hex, 16).ok()?));
        }
        out.sort_unstable();
        out.dedup();
        Some(out)
    }
}

/// Decimal digits of a `u64`, formatted on the stack.
#[derive(Default)]
struct Decimal([u8; 20]);

impl Decimal {
    fn of(&mut self, mut v: u64) -> &[u8] {
        let mut i = self.0.len();
        loop {
            i -= 1;
            self.0[i] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                return &self.0[i..];
            }
        }
    }
}

/// Order-preserving map of a signed integer onto `u64` (`v + 2^63`).
pub fn range_image(v: i64) -> u64 {
    (v as u64) ^ (1 << 63)
}

/// The tokens a row with value `v` in range column `column` emits (levels 0..=15).
pub fn range_tokens(root: u32, column: &str, v: i64) -> Vec<Token> {
    let u = range_image(v);
    (0..16)
        .map(|l| Token::range(root, column, l, u >> (4 * l)))
        .collect()
}

/// Canonical form of an integer key (any of `int2/int4/int8`).
pub fn canonical_int(v: i64) -> String {
    v.to_string()
}

/// Canonical form of a boolean.
pub fn canonical_bool(v: bool) -> &'static str {
    if v { "true" } else { "false" }
}

/// Canonical form of a UUID given as 16 bytes.
pub fn canonical_uuid(b: &[u8; 16]) -> String {
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_token_vectors() {
        // Values of `pressagio.range_tokens` on PostgreSQL 18.7 (sql/install.sql).
        let neg = range_tokens(7, "amount", -5);
        assert_eq!(
            neg[0].to_hex() + &neg[1].to_hex(),
            "4233eaaed86691e654a81b919412e2ea"
        );
        assert_eq!(neg[15].to_hex(), "280907fd5ee62b23");
        assert_eq!(
            range_tokens(7, "amount", i64::MAX)[0].to_hex(),
            "c422673d345973a8"
        );
        assert_eq!(
            range_tokens(7, "amount", i64::MIN)[15].to_hex(),
            "814f1a1dfa4816c5"
        );
        assert!(range_image(-1) < range_image(0) && range_image(i64::MIN) == 0);
    }

    #[test]
    fn token_vectors() {
        // sha256("pressagio:ALL") — pinned so that SQL and Rust cannot drift silently.
        let all = Token::all();
        let expect = {
            let d = Sha256::digest(b"pressagio:ALL");
            u64::from_be_bytes(d[..8].try_into().unwrap())
        };
        assert_eq!(all.0, expect);
        assert_eq!(Token::from_preimage(b"pressagio:ALL"), Token::ALL);
        assert_ne!(Token::table(1), Token::table(2));
        assert_ne!(Token::pk(1, "1"), Token::col(1, "id", "1"));
        // Length prefix keeps column/value boundaries unambiguous.
        assert_ne!(Token::col(1, "a:b", "c"), Token::col(1, "a", "b:c"));
    }

    /// Pinned vectors shared with `sql/test.sql` (computed independently with Python's
    /// hashlib): the trigger and the Edge must derive identical tokens.
    #[test]
    fn shared_vectors_with_sql() {
        assert_eq!(Token::all().to_hex(), "6e26f1e3f8fc0caa");
        assert_eq!(Token::table(1).to_hex(), "85328d97b8f778eb");
        assert_eq!(
            Token::pk(1, &canonical_int(42)).to_hex(),
            "af97504240a5d73a"
        );
        let u = [
            0xA0, 0xEE, 0xBC, 0x99, 0x9C, 0x0B, 0x4E, 0xF8, 0xBB, 0x6D, 0x6B, 0xB9, 0xBD, 0x38,
            0x0A, 0x11,
        ];
        assert_eq!(
            Token::pk(1, &canonical_uuid(&u)).to_hex(),
            "6c63691c57f4ec85"
        );
        assert_eq!(Token::col(1, "tenant_id", "7").to_hex(), "fe82debb4a6da3b2");
        assert_eq!(Token::col(1, "name", "ação").to_hex(), "e8ece9b0c7c988f3");
        assert_eq!(
            Token::pk(1, canonical_bool(true)).to_hex(),
            "af62c4ea1d242037"
        );
    }

    /// The in-place hashing equals the hash of the formatted preimage.
    #[test]
    fn parts_equal_preimage() {
        for root in [0u32, 7, 42, u32::MAX] {
            assert_eq!(
                Token::table(root),
                Token::from_preimage(format!("pressagio:T:{root}").as_bytes())
            );
            assert_eq!(
                Token::pk(root, "abc:1"),
                Token::from_preimage(format!("pressagio:P:{root}:abc:1").as_bytes())
            );
            assert_eq!(
                Token::col(root, "a:b", ""),
                Token::from_preimage(format!("pressagio:C:{root}:3:a:b:").as_bytes())
            );
            for prefix in [0u64, 9, 10, u64::MAX] {
                assert_eq!(
                    Token::range(root, "amount", 15, prefix),
                    Token::from_preimage(
                        format!("pressagio:R:{root}:6:amount:15:{prefix}").as_bytes()
                    )
                );
            }
        }
    }

    #[test]
    fn footprint_roundtrip() {
        let t = [Token::all(), Token::table(7), Token::pk(7, "42")];
        let s: String = t.iter().map(|x| x.to_hex()).collect();
        let mut back = Token::parse_footprint(&s).unwrap();
        back.sort();
        let mut t = t.to_vec();
        t.sort();
        assert_eq!(back, t);
        assert!(Token::parse_footprint("abc").is_none());
        assert!(Token::parse_footprint("zzzzzzzzzzzzzzzz").is_none());
        assert_eq!(Token::parse_footprint("").unwrap(), vec![]);
    }

    #[test]
    fn uuid_canonical() {
        let b = [
            0xA0, 0xEE, 0xBC, 0x99, 0x9C, 0x0B, 0x4E, 0xF8, 0xBB, 0x6D, 0x6B, 0xB9, 0xBD, 0x38,
            0x0A, 0x11,
        ];
        assert_eq!(canonical_uuid(&b), "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");
    }
}
