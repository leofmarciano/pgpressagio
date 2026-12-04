use super::knapsack::{self, Cand};
use super::*;

/// Deterministic splitmix64 generator so tests need no extra dependencies.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const KEY1: [u8; 32] = [0x11; 32];
const KEY2: [u8; 32] = [0x22; 32];
const APP: &[u8] = b"app-a";

fn keyring1() -> Keyring {
    Keyring::new(vec![(1, KEY1)], 1).unwrap()
}

fn random_item(rng: &mut Rng, n_tokens: usize, value_len: usize) -> Item {
    let mut key = [0u8; 32];
    key.copy_from_slice(&rng.bytes(32));
    let mut tokens: Vec<u64> = (0..n_tokens).map(|_| rng.next()).collect();
    tokens.sort_unstable();
    tokens.dedup();
    Item {
        key,
        c: rng.next(),
        catalog: rng.next(),
        classes: rng.next() as u16,
        tokens,
        lanes: vec![],
        value: rng.bytes(value_len),
    }
}

fn sample_items() -> Vec<Item> {
    let mut rng = Rng(7);
    vec![
        random_item(&mut rng, 3, 40),
        random_item(&mut rng, 0, 0),
        Item {
            key: [9; 32],
            c: u64::MAX,
            catalog: 0,
            classes: 0xFFFF,
            tokens: vec![1, 2, 3],
            lanes: vec![
                LaneCert {
                    lane: 0,
                    epoch: 4,
                    c: 17,
                    catalog: 2,
                },
                LaneCert {
                    lane: 3,
                    epoch: 1,
                    c: 9,
                    catalog: 1,
                },
            ],
            value: b"SELECT 1 -> 1".repeat(10),
        },
    ]
}

fn sealed_blob(kr: &Keyring, epoch: u64, items: &[Item]) -> Vec<u8> {
    let cookie = seal(kr, epoch, APP, items, DEFAULT_LIMIT).unwrap();
    URL_SAFE_NO_PAD.decode(cookie).unwrap()
}

/// Seals an arbitrary plaintext, bypassing payload encoding (for malicious payloads).
/// The zstd window is capped at 2^20 so that the decoder's window limit is
/// not what rejects it.
fn seal_plaintext(kr: &Keyring, epoch: u64, app: &[u8], plaintext: &[u8]) -> String {
    let mut compressor = zstd::bulk::Compressor::new(ZSTD_LEVEL).unwrap();
    compressor
        .set_parameter(zstd::stream::raw::CParameter::WindowLog(20))
        .unwrap();
    let compressed = compressor.compress(plaintext).unwrap();
    URL_SAFE_NO_PAD.encode(seal_compressed(kr, epoch, app, &compressed).unwrap())
}

#[test]
fn roundtrip() {
    let kr = keyring1();
    for items in [Vec::new(), sample_items()] {
        let cookie = seal(&kr, 42, APP, &items, DEFAULT_LIMIT).unwrap();
        assert!(cookie.len() <= DEFAULT_LIMIT);
        assert!(
            cookie
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        );
        assert_eq!(open(&kr, 42, APP, &cookie).unwrap(), items);
    }
    // Empty application name is a valid application.
    let cookie = seal(&kr, 0, b"", &sample_items(), DEFAULT_LIMIT).unwrap();
    assert_eq!(open(&kr, 0, b"", &cookie).unwrap(), sample_items());
}

#[test]
fn encoded_len_matches_payload() {
    let items = sample_items();
    let payload = encode_payload(&items).unwrap();
    let sum: usize = items.iter().map(Item::encoded_len).sum();
    assert_eq!(payload.len(), PAYLOAD_PREFIX_LEN + sum);
}

#[test]
fn header_layout() {
    let kr = Keyring::new(vec![(0xA1B2_C3D4, KEY1)], 0xA1B2_C3D4).unwrap();
    let cookie = seal(&kr, 0x0102_0304_0506_0708, APP, &[], DEFAULT_LIMIT).unwrap();
    let blob = URL_SAFE_NO_PAD.decode(cookie).unwrap();
    assert_eq!(blob[0], VERSION);
    assert_eq!(&blob[1..5], &[0xA1, 0xB2, 0xC3, 0xD4]);
    assert_eq!(&blob[5..13], &[1, 2, 3, 4, 5, 6, 7, 8]);
}

#[test]
fn tamper_any_blob_byte_rejected() {
    let kr = keyring1();
    let blob = sealed_blob(&kr, 5, &sample_items());
    for pos in 0..blob.len() {
        for mask in [0x01u8, 0x80, 0xFF] {
            let mut bad = blob.clone();
            bad[pos] ^= mask;
            let cookie = URL_SAFE_NO_PAD.encode(&bad);
            assert!(
                open(&kr, 5, APP, &cookie).is_err(),
                "flip {mask:#x} at byte {pos} accepted"
            );
        }
    }
    // Truncation and extension are rejected as well.
    for len in 0..blob.len() {
        let cookie = URL_SAFE_NO_PAD.encode(&blob[..len]);
        assert!(open(&kr, 5, APP, &cookie).is_err(), "truncated to {len}");
    }
    let mut longer = blob.clone();
    longer.push(0);
    assert!(open(&kr, 5, APP, &URL_SAFE_NO_PAD.encode(&longer)).is_err());
}

#[test]
fn tamper_any_base64_char_rejected() {
    let kr = keyring1();
    let cookie = seal(&kr, 5, APP, &sample_items(), DEFAULT_LIMIT).unwrap();
    let bytes = cookie.as_bytes();
    for pos in 0..bytes.len() {
        for replacement in [bytes[pos] ^ 0x01, bytes[pos] ^ 0x20, b'A', b'_', b'=', b' '] {
            if replacement == bytes[pos] || !replacement.is_ascii() {
                continue;
            }
            let mut bad = bytes.to_vec();
            bad[pos] = replacement;
            let bad = String::from_utf8(bad).unwrap();
            assert!(
                open(&kr, 5, APP, &bad).is_err(),
                "char {:?} at {pos} accepted",
                replacement as char
            );
        }
    }
    // Padding and appended characters are rejected.
    assert!(open(&kr, 5, APP, &format!("{cookie}=")).is_err());
    assert!(open(&kr, 5, APP, &format!("{cookie}A")).is_err());
    assert!(open(&kr, 5, APP, &format!("{cookie}AA")).is_err());
}

#[test]
fn wrong_app_rejected() {
    let kr = keyring1();
    let cookie = seal(&kr, 5, b"app-a", &sample_items(), DEFAULT_LIMIT).unwrap();
    assert_eq!(open(&kr, 5, b"app-b", &cookie), Err(OpenError::Tampered));
    assert_eq!(open(&kr, 5, b"app-a\0", &cookie), Err(OpenError::Tampered));
    assert_eq!(open(&kr, 5, b"", &cookie), Err(OpenError::Tampered));
}

#[test]
fn wrong_epoch_rejected_before_decryption() {
    let kr = keyring1();
    let cookie = seal(&kr, 5, APP, &sample_items(), DEFAULT_LIMIT).unwrap();
    assert_eq!(open(&kr, 6, APP, &cookie), Err(OpenError::WrongEpoch));
    assert_eq!(open(&kr, 4, APP, &cookie), Err(OpenError::WrongEpoch));
    // Checked from the clear header: even a keyring that does not know the key
    // reports the epoch mismatch.
    let other = Keyring::new(vec![(9, KEY2)], 9).unwrap();
    assert_eq!(open(&other, 6, APP, &cookie), Err(OpenError::WrongEpoch));
    // Rewriting the clear epoch to match does not help: it is authenticated.
    let mut blob = URL_SAFE_NO_PAD.decode(&cookie).unwrap();
    blob[5..13].copy_from_slice(&6u64.to_be_bytes());
    let forged = URL_SAFE_NO_PAD.encode(&blob);
    assert_eq!(open(&kr, 6, APP, &forged), Err(OpenError::Tampered));
}

#[test]
fn unknown_key_id_rejected() {
    let kr = keyring1();
    let cookie = seal(&kr, 5, APP, &sample_items(), DEFAULT_LIMIT).unwrap();
    let other = Keyring::new(vec![(2, KEY2)], 2).unwrap();
    assert_eq!(
        open(&other, 5, APP, &cookie),
        Err(OpenError::UnknownKeyId(1))
    );
    // Same id, different key material: authentication fails.
    let impostor = Keyring::new(vec![(1, KEY2)], 1).unwrap();
    assert_eq!(open(&impostor, 5, APP, &cookie), Err(OpenError::Tampered));
}

#[test]
fn key_rotation() {
    let old = keyring1();
    let cookie_old = seal(&old, 5, APP, &sample_items(), DEFAULT_LIMIT).unwrap();

    let rotated = Keyring::new(vec![(1, KEY1), (2, KEY2)], 2).unwrap();
    assert_eq!(rotated.current(), 2);
    assert_eq!(open(&rotated, 5, APP, &cookie_old).unwrap(), sample_items());

    let cookie_new = seal(&rotated, 5, APP, &sample_items(), DEFAULT_LIMIT).unwrap();
    assert_eq!(
        URL_SAFE_NO_PAD.decode(&cookie_new).unwrap()[1..5],
        2u32.to_be_bytes()
    );
    assert_eq!(open(&rotated, 5, APP, &cookie_new).unwrap(), sample_items());
    // An Edge that has not learned key 2 yet cannot open new backpacks.
    assert_eq!(
        open(&old, 5, APP, &cookie_new),
        Err(OpenError::UnknownKeyId(2))
    );

    let retired = Keyring::new(vec![(2, KEY2)], 2).unwrap();
    assert_eq!(
        open(&retired, 5, APP, &cookie_old),
        Err(OpenError::UnknownKeyId(1))
    );
    assert_eq!(open(&retired, 5, APP, &cookie_new).unwrap(), sample_items());
}

/// Replays are accepted by design: freshness is checked by the cache against
/// the invalidation stream, not by the seal.
#[test]
fn replay_is_not_detected() {
    let kr = keyring1();
    let items = sample_items();
    let cookie = seal(&kr, 5, APP, &items, DEFAULT_LIMIT).unwrap();
    for _ in 0..3 {
        assert_eq!(open(&kr, 5, APP, &cookie).unwrap(), items);
    }
    // Sealing twice gives different cookies (fresh random nonce).
    let again = seal(&kr, 5, APP, &items, DEFAULT_LIMIT).unwrap();
    assert_ne!(cookie, again);
    assert_eq!(open(&kr, 5, APP, &again).unwrap(), items);
}

#[test]
fn limit_and_payload_capacity_for_incompressible_values() {
    let kr = keyring1();
    let mut rng = Rng(0xBAC4_9AC4);
    for limit in [
        128,
        256,
        512,
        1000,
        2048,
        DEFAULT_LIMIT,
        6000,
        MAX_COOKIE_LEN,
    ] {
        let cap = payload_capacity(limit);
        assert!(cap > 0 && cap < limit, "limit {limit} cap {cap}");
        // Overhead beyond base64 expansion is small: header 37 + tag 16 +
        // item count 2 + raw zstd framing <= 12, plus base64 rounding.
        assert!(cap + 70 >= limit * 3 / 4, "limit {limit} cap {cap}");
        for _ in 0..20 {
            // Fill exactly up to `cap` with random items, the last one padded.
            let mut items = Vec::new();
            let mut used = 0;
            while cap - used >= ITEM_FIXED_LEN {
                let room = cap - used - ITEM_FIXED_LEN;
                let n_tokens = (rng.below(4) as usize).min(room / 8);
                let max_value = room - 8 * n_tokens;
                let value_len = if rng.below(3) == 0 {
                    max_value
                } else {
                    rng.below(max_value as u64 + 1) as usize
                };
                let item = random_item(&mut rng, n_tokens, value_len);
                used += item.encoded_len();
                items.push(item);
            }
            assert!(used <= cap);
            let cookie = seal(&kr, 1, APP, &items, limit)
                .unwrap_or_else(|e| panic!("limit {limit} cap {cap} used {used}: {e}"));
            assert!(
                cookie.len() <= limit,
                "len {} > limit {limit}",
                cookie.len()
            );
            assert_eq!(open(&kr, 1, APP, &cookie).unwrap(), items);
        }
        // Incompressible payload of about `limit` bytes cannot fit.
        let big = random_item(&mut rng, 0, limit);
        assert_eq!(seal(&kr, 1, APP, &[big], limit), Err(Error::TooLarge));
    }
    // Compressible values may exceed the capacity and still fit.
    let compressible = Item {
        value: vec![b'x'; 3 * DEFAULT_LIMIT],
        ..sample_items()[2].clone()
    };
    let cookie = seal(
        &kr,
        1,
        APP,
        std::slice::from_ref(&compressible),
        DEFAULT_LIMIT,
    )
    .unwrap();
    assert!(cookie.len() <= DEFAULT_LIMIT);
    assert_eq!(open(&kr, 1, APP, &cookie).unwrap(), vec![compressible]);
    // A limit below the empty envelope.
    assert_eq!(payload_capacity(10), 0);
    assert_eq!(seal(&kr, 1, APP, &[], 10), Err(Error::TooLarge));
}

#[test]
fn raw_frame_is_valid_zstd() {
    let mut rng = Rng(11);
    let sizes = [
        0,
        1,
        2,
        255,
        256,
        257,
        65535,
        65536 + 255,
        65536 + 256,
        ZSTD_MAX_BLOCK - 1,
        ZSTD_MAX_BLOCK,
        ZSTD_MAX_BLOCK + 1,
        3 * ZSTD_MAX_BLOCK,
        MAX_DECOMPRESSED - 1,
        MAX_DECOMPRESSED,
    ];
    for n in sizes {
        let data = rng.bytes(n);
        let frame = raw_frame(&data);
        assert_eq!(frame.len(), raw_frame_len(n), "n = {n}");
        assert_eq!(
            zstd::bulk::decompress(&frame, n.max(1)).unwrap(),
            data,
            "n = {n}"
        );
        assert_eq!(decompress_capped(&frame).unwrap(), data, "n = {n}");
        // `compress` never exceeds the raw frame size and always round-trips.
        let compressed = compress(&data).unwrap();
        assert!(compressed.len() <= raw_frame_len(n), "n = {n}");
        assert_eq!(decompress_capped(&compressed).unwrap(), data, "n = {n}");
    }
}

#[test]
fn oversized_input_rejected_before_decoding() {
    let kr = keyring1();
    let long = "A".repeat(MAX_COOKIE_LEN + 1);
    assert_eq!(open(&kr, 1, APP, &long), Err(OpenError::Oversized));
    // Not base64 at all, but also too long: size wins.
    let junk = "!".repeat(MAX_COOKIE_LEN + 1);
    assert_eq!(open(&kr, 1, APP, &junk), Err(OpenError::Oversized));
}

#[test]
fn decompression_bomb_rejected() {
    let kr = keyring1();
    let bomb = vec![0u8; 64 * MAX_DECOMPRESSED];
    let cookie = seal_plaintext(&kr, 1, APP, &bomb);
    assert!(
        cookie.len() <= MAX_COOKIE_LEN,
        "bomb cookie {} bytes",
        cookie.len()
    );
    assert_eq!(
        open(&kr, 1, APP, &cookie),
        Err(OpenError::DecompressionBomb)
    );
    // A bomb with a large window is refused by the decoder window limit.
    let compressed = zstd::bulk::compress(&bomb, 19).unwrap();
    let cookie = URL_SAFE_NO_PAD.encode(seal_compressed(&kr, 1, APP, &compressed).unwrap());
    assert!(
        cookie.len() <= MAX_COOKIE_LEN,
        "bomb cookie {} bytes",
        cookie.len()
    );
    assert!(open(&kr, 1, APP, &cookie).is_err());

    // Exactly at the cap it is not a bomb (it is just a malformed payload).
    let at_cap = vec![0u8; MAX_DECOMPRESSED];
    let cookie = seal_plaintext(&kr, 1, APP, &at_cap);
    assert_eq!(open(&kr, 1, APP, &cookie), Err(OpenError::MalformedPayload));

    // A legitimately sized payload sealed by `seal` would refuse beyond the cap.
    let huge = Item {
        value: vec![0; MAX_DECOMPRESSED],
        ..sample_items()[0].clone()
    };
    assert_eq!(seal(&kr, 1, APP, &[huge], usize::MAX), Err(Error::TooLarge));
}

#[test]
fn malformed_payloads_rejected() {
    let kr = keyring1();
    let items = sample_items();
    let good = encode_payload(&items).unwrap();
    assert_eq!(
        open(&kr, 1, APP, &seal_plaintext(&kr, 1, APP, &good)).unwrap(),
        items
    );

    // Trailing garbage after the last item.
    let mut trailing = good.clone();
    trailing.push(0);
    let cookie = seal_plaintext(&kr, 1, APP, &trailing);
    assert_eq!(open(&kr, 1, APP, &cookie), Err(OpenError::MalformedPayload));

    // Every truncation.
    for len in 0..good.len() {
        let cookie = seal_plaintext(&kr, 1, APP, &good[..len]);
        assert_eq!(
            open(&kr, 1, APP, &cookie),
            Err(OpenError::MalformedPayload),
            "truncated to {len}"
        );
    }

    // Count larger than the items present.
    let mut overcount = good.clone();
    overcount[..2].copy_from_slice(&(items.len() as u16 + 1).to_be_bytes());
    let cookie = seal_plaintext(&kr, 1, APP, &overcount);
    assert_eq!(open(&kr, 1, APP, &cookie), Err(OpenError::MalformedPayload));

    // Huge declared lengths do not allocate or panic.
    let mut huge = vec![0xFF, 0xFF];
    huge.extend_from_slice(&[0; 32 + 8 + 8 + 2]);
    huge.extend_from_slice(&[0xFF, 0xFF]);
    let cookie = seal_plaintext(&kr, 1, APP, &huge);
    assert_eq!(open(&kr, 1, APP, &cookie), Err(OpenError::MalformedPayload));

    // Plaintext that is not zstd.
    let raw = URL_SAFE_NO_PAD.encode(seal_compressed(&kr, 1, APP, b"not zstd at all").unwrap());
    assert_eq!(open(&kr, 1, APP, &raw), Err(OpenError::Decompression));
    // A valid frame followed by garbage.
    let mut frame = zstd::bulk::compress(&good, 3).unwrap();
    frame.extend_from_slice(b"garbage!");
    let glued = URL_SAFE_NO_PAD.encode(seal_compressed(&kr, 1, APP, &frame).unwrap());
    assert!(open(&kr, 1, APP, &glued).is_err());
}

#[test]
fn malformed_cookies_rejected() {
    let kr = keyring1();
    for cookie in ["", "A", "!!!!", "AAAA", "AAAA====", "AA AA", "a+b/"] {
        assert_eq!(
            open(&kr, 1, APP, cookie),
            Err(OpenError::Malformed),
            "{cookie:?}"
        );
    }
    // Another version (1: no lane certificates; 3: unknown).
    for v in [1, 3] {
        let mut blob = sealed_blob(&kr, 1, &[]);
        blob[0] = v;
        assert_eq!(
            open(&kr, 1, APP, &URL_SAFE_NO_PAD.encode(&blob)),
            Err(OpenError::UnsupportedVersion)
        );
    }
}

#[test]
fn seal_rejects_unencodable_items() {
    let kr = keyring1();
    let many_tokens = Item {
        tokens: (0..=u64::from(u16::MAX)).collect(),
        ..sample_items()[0].clone()
    };
    assert_eq!(
        seal(&kr, 1, APP, &[many_tokens], usize::MAX),
        Err(Error::TooManyTokens)
    );
    let many_lanes = Item {
        lanes: vec![sample_items()[2].lanes[0]; MAX_LANE_CERTS + 1],
        ..sample_items()[0].clone()
    };
    assert_eq!(
        seal(&kr, 1, APP, &[many_lanes], usize::MAX),
        Err(Error::TooManyLanes)
    );
    let many_items = vec![sample_items()[1].clone(); usize::from(u16::MAX) + 1];
    assert_eq!(
        seal(&kr, 1, APP, &many_items, usize::MAX),
        Err(Error::TooManyItems)
    );
}

#[test]
fn keyring_parse_and_validation() {
    let hex1 = "11".repeat(32);
    let hex2 = "2".repeat(64);
    let kr = Keyring::parse(&format!(" 1 : {hex1} ,\n 2:{hex2} , "), 2).unwrap();
    assert_eq!(kr.current(), 2);
    assert_eq!(kr.key_ids().collect::<Vec<_>>(), vec![1, 2]);
    let upper = Keyring::parse(&format!("7:{}", "AB".repeat(32)), 7).unwrap();
    assert_eq!(upper.current(), 7);

    // Interoperates with a keyring built from bytes.
    let cookie = seal(&kr, 3, APP, &sample_items(), DEFAULT_LIMIT).unwrap();
    let direct = Keyring::new(vec![(2, [0x22; 32])], 2).unwrap();
    assert_eq!(open(&direct, 3, APP, &cookie).unwrap(), sample_items());

    let bad = |spec: &str, current: u32| Keyring::parse(spec, current).unwrap_err();
    assert!(matches!(
        bad(&format!("1:{hex1}"), 2),
        Error::UnknownCurrentKey(2)
    ));
    assert!(matches!(
        bad(&format!("1:{hex1},1:{hex2}"), 1),
        Error::DuplicateKeyId(1)
    ));
    assert!(matches!(bad("", 1), Error::NoKeys));
    assert!(matches!(
        bad(&format!("x:{hex1}"), 1),
        Error::InvalidKeySpec(_)
    ));
    assert!(matches!(
        bad(&format!("1{hex1}"), 1),
        Error::InvalidKeySpec(_)
    ));
    assert!(matches!(
        bad(&format!("1:{}", &hex1[..62]), 1),
        Error::InvalidKeySpec(_)
    ));
    assert!(matches!(
        bad(&format!("1:{hex1}00"), 1),
        Error::InvalidKeySpec(_)
    ));
    assert!(matches!(
        bad(&format!("1:{}zz", &hex1[..62]), 1),
        Error::InvalidKeySpec(_)
    ));
    // Error messages never echo key material.
    let msg = bad(&format!("1:{}zz", &hex1[..62]), 1).to_string();
    assert!(!msg.contains("1111"), "{msg}");

    assert_eq!(Keyring::new(vec![], 1).unwrap_err(), Error::NoKeys);
}

#[test]
fn keyring_debug_hides_keys() {
    let kr = Keyring::new(vec![(1, [0xAB; 32]), (2, [0xCD; 32])], 1).unwrap();
    let dbg = format!("{kr:?}");
    assert!(dbg.contains("current: 1"), "{dbg}");
    assert!(
        !dbg.contains("171") && !dbg.contains("ab") && !dbg.contains("AB"),
        "{dbg}"
    );
    assert!(
        !dbg.contains("205") && !dbg.contains("cd") && !dbg.contains("CD"),
        "{dbg}"
    );
}

// ---------------------------------------------------------------- knapsack

fn brute_force(c: &[Cand], cap: usize) -> f64 {
    let n = c.len();
    let mut best = 0.0f64;
    for mask in 0u32..(1 << n) {
        let (mut w, mut v) = (0usize, 0.0f64);
        for (i, cand) in c.iter().enumerate() {
            if mask & (1 << i) != 0 {
                w += cand.weight;
                v += cand.value;
            }
        }
        if w <= cap && v > best {
            best = v;
        }
    }
    best
}

fn random_cands(rng: &mut Rng, n: usize, max_weight: u64) -> Vec<Cand> {
    (0..n)
        .map(|_| Cand {
            weight: 1 + rng.below(max_weight) as usize,
            value: rng.unit() * 100.0,
        })
        .collect()
}

fn assert_valid_selection(c: &[Cand], cap: usize, sel: &[usize]) {
    assert!(knapsack::total_weight(c, sel) <= cap, "over cap");
    assert!(sel.windows(2).all(|w| w[0] < w[1]), "not sorted/unique");
    assert!(sel.iter().all(|&i| c[i].weight <= cap));
}

#[test]
fn knapsack_dp_equals_brute_force() {
    let mut rng = Rng(1);
    for trial in 0..2000 {
        let n = rng.below(13) as usize;
        let max_weight = 1 + rng.below(300);
        let c = random_cands(&mut rng, n, max_weight);
        let cap = rng.below(1500) as usize;
        let sel = knapsack::select(&c, cap);
        assert_valid_selection(&c, cap, &sel);
        let got = knapsack::total_value(&c, &sel);
        let want = brute_force(&c, cap);
        assert!(
            (got - want).abs() <= 1e-9 * want.max(1.0),
            "trial {trial}: got {got} want {want}"
        );
    }
}

#[test]
fn knapsack_greedy_is_half_approximation() {
    let mut rng = Rng(2);
    // Large capacity and many items force the greedy path; check the bound
    // against brute force on instances where the brute force is feasible by
    // making DP impossible through a huge capacity scale.
    for trial in 0..500 {
        let n = 1 + rng.below(12) as usize;
        let scale = 10_000_000usize;
        let c: Vec<Cand> = (0..n)
            .map(|_| Cand {
                weight: (1 + rng.below(100) as usize) * scale,
                value: rng.unit() * 100.0,
            })
            .collect();
        let cap = (rng.below(400) as usize) * scale;
        let sel = knapsack::select(&c, cap);
        assert_valid_selection(&c, cap, &sel);
        let got = knapsack::total_value(&c, &sel);
        let opt = brute_force(&c, cap);
        assert!(
            got >= opt / 2.0 - 1e-9,
            "trial {trial}: got {got} opt {opt}"
        );
    }
    // Classic adversarial instance for pure greedy: best single item rescues it.
    let c = [
        Cand {
            weight: 1,
            value: 2.0,
        },
        Cand {
            weight: 1000,
            value: 1000.0,
        },
    ];
    // With DP disabled by scale, the answer must still be the big item.
    let scaled: Vec<Cand> = c
        .iter()
        .map(|x| Cand {
            weight: x.weight * 100_000_000,
            value: x.value,
        })
        .collect();
    let sel = knapsack::select(&scaled, 1000 * 100_000_000);
    assert_eq!(sel, vec![1]);
}

#[test]
fn knapsack_large_instances_stay_feasible() {
    let mut rng = Rng(3);
    for _ in 0..20 {
        let n = 500 + rng.below(3000) as usize;
        let c = random_cands(&mut rng, n, 5000);
        let cap = rng.below(200_000) as usize;
        let sel = knapsack::select(&c, cap);
        assert_valid_selection(&c, cap, &sel);
    }
    // Scaled DP (granularity 2..=16): weights rounded up, still feasible and
    // never worse than half the fractional upper bound.
    for _ in 0..50 {
        let n = 100 + rng.below(200) as usize;
        let c = random_cands(&mut rng, n, 400);
        let cap = 5_000 + rng.below(40_000) as usize;
        let sel = knapsack::select(&c, cap);
        assert_valid_selection(&c, cap, &sel);
        let mut by_density: Vec<&Cand> = c.iter().collect();
        by_density
            .sort_by(|a, b| (b.value / b.weight as f64).total_cmp(&(a.value / a.weight as f64)));
        let (mut room, mut fractional) = (cap as f64, 0.0);
        for x in by_density {
            let w = x.weight as f64;
            let take = w.min(room);
            fractional += x.value * take / w;
            room -= take;
        }
        assert!(knapsack::total_value(&c, &sel) >= fractional / 2.0);
    }
}

#[test]
fn knapsack_edge_cases() {
    assert!(knapsack::select(&[], 100).is_empty());
    assert!(knapsack::select(&[], 0).is_empty());
    let c = [
        Cand {
            weight: 101,
            value: 1e9,
        },
        Cand {
            weight: 100,
            value: 1.0,
        },
        Cand {
            weight: 5,
            value: f64::NAN,
        },
        Cand {
            weight: 5,
            value: -3.0,
        },
        Cand {
            weight: 5,
            value: 0.0,
        },
        Cand {
            weight: 0,
            value: 2.0,
        },
    ];
    assert_eq!(knapsack::select(&c, 100), vec![1, 5]);
    assert_eq!(knapsack::select(&c, 0), vec![5]);
    assert!(knapsack::select(&c[..1], 100).is_empty());
}
