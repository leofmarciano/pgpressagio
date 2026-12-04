//! Touch tables: `touch(x)` = largest tick of a received omen containing token `x`.
//!
//! The only property the safety proof needs is that `get(x)` **never underestimates** the true
//! `touch(x)`. [`ExactTouch`] is exact; [`MaxSketch`] is a lossy max-sketch.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use crate::token::Token;
use crate::types::Tick;

pub trait TouchTable {
    /// `touch(x) <- max(touch(x), k)`.
    fn bump(&mut self, x: Token, k: Tick);
    /// An upper bound of `touch(x)`; `Tick(0)` if never touched. `Tick(u64::MAX)` means
    /// "unknown, treat as infinite".
    fn get(&self, x: Token) -> Tick;
    /// Forget everything (reset, new epoch).
    fn clear(&mut self);
    /// Upper bounds `(t1, t2)` of the two largest ticks received for `x` (`t1 >= t2`; equal
    /// ticks count once). The default — `(get(x), get(x))` — is always sound and simply
    /// disables serving through a single future omen.
    fn top2(&self, x: Token) -> (Tick, Tick) {
        let t = self.get(x);
        (t, t)
    }
    /// Touch `x` at `b` as if by two omens at `b`, so that the second-tick check can never
    /// serve through an exception block.
    fn block(&mut self, x: Token, b: Tick) {
        self.bump(x, b);
    }
}

/// Exact table; keeps the two largest ticks of every token.
///
/// A hash map with a per-process random seed (tokens are written by whoever writes rows, so the
/// seed keeps an adversary from choosing colliding ones). Equality and the [`Hash`] used by the
/// model checker are over the contents, independent of the iteration order.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct ExactTouch {
    map: HashMap<Token, (Tick, Tick), foldhash::fast::RandomState>,
}

impl Hash for ExactTouch {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut v: Vec<_> = self.map.iter().collect();
        v.sort_unstable();
        v.hash(state);
    }
}

impl ExactTouch {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn len(&self) -> usize {
        self.map.len()
    }
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl TouchTable for ExactTouch {
    fn bump(&mut self, x: Token, k: Tick) {
        let (t1, t2) = self.map.entry(x).or_default();
        if k > *t1 {
            *t2 = *t1;
            *t1 = k;
        } else if k < *t1 && k > *t2 {
            *t2 = k;
        }
    }
    fn get(&self, x: Token) -> Tick {
        self.map.get(&x).map_or(Tick(0), |t| t.0)
    }
    fn clear(&mut self) {
        self.map.clear();
    }
    fn top2(&self, x: Token) -> (Tick, Tick) {
        self.map.get(&x).copied().unwrap_or_default()
    }
    fn block(&mut self, x: Token, b: Tick) {
        let (t1, t2) = self.map.entry(x).or_default();
        // The multiset gains {b, b}.
        *t2 = if b >= *t1 { b } else { (*t2).max(b) };
        *t1 = (*t1).max(b);
    }
}

/// Lossy max-sketch: `m` slots, `j` hash functions, each slot keeps the maximum, a query
/// returns the minimum of its `j` slots.
///
/// Slots are 4 bytes and store ticks **relative to a base** fixed at construction/clear
/// (the epoch start). A tick that does not fit (`>= base + u32::MAX`) saturates the slot to
/// `u32::MAX`, which reads back as infinity: the table then refuses everything that hashes
/// there until it is cleared (fail closed). Absolute 250 µs ticks would overflow 32 bits after
/// ~12.4 days.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct MaxSketch {
    slots: Vec<u32>,
    j: u32,
    base: u64,
}

impl MaxSketch {
    /// `m` must be a power of two; `1 <= j <= 4`.
    pub fn new(m: usize, j: u32, base: Tick) -> Self {
        assert!(m.is_power_of_two() && (1..=4).contains(&j));
        MaxSketch {
            slots: vec![0; m],
            j,
            base: base.0,
        }
    }

    #[inline]
    fn index(&self, x: Token, i: u32) -> usize {
        sketch_index(x, i, self.slots.len())
    }

    #[inline]
    fn encode(&self, k: Tick) -> u32 {
        sketch_encode(self.base, k)
    }
}

/// Slot of hash function `i` for token `x` in a sketch of `m` slots (a power of two). Shared
/// with the node agent's sketch in shared memory (`pressagio-shm`).
#[inline]
pub fn sketch_index(x: Token, i: u32, m: usize) -> usize {
    // Double hashing over the (already uniformly distributed) 64-bit token.
    let h1 = x.0;
    let h2 = x.0.rotate_left(32) | 1;
    let h = h1.wrapping_add((i as u64).wrapping_mul(h2));
    let h = h ^ (h >> 29);
    (h as usize) & (m - 1)
}

/// Slot value of tick `k` relative to `base`: 0 = never touched, `u32::MAX` = infinity.
#[inline]
pub fn sketch_encode(base: u64, k: Tick) -> u32 {
    // 0 means "never touched", so a touched slot stores (k - base) + 1.
    if k.0 < base {
        // Older than the base: the base is the epoch start, nothing can be older; be safe.
        return 1;
    }
    let rel = k.0 - base + 1;
    if rel >= u32::MAX as u64 {
        u32::MAX
    } else {
        rel as u32
    }
}

/// Inverse of [`sketch_encode`] for the minimum over a token's slots.
#[inline]
pub fn sketch_decode(base: u64, v: u32) -> Tick {
    match v {
        0 => Tick(0),
        u32::MAX => Tick(u64::MAX),
        v => Tick(base + v as u64 - 1),
    }
}

impl TouchTable for MaxSketch {
    fn bump(&mut self, x: Token, k: Tick) {
        let v = self.encode(k);
        for i in 0..self.j {
            let ix = self.index(x, i);
            if v > self.slots[ix] {
                self.slots[ix] = v;
            }
        }
    }
    fn get(&self, x: Token) -> Tick {
        let mut m = u32::MAX;
        for i in 0..self.j {
            m = m.min(self.slots[self.index(x, i)]);
        }
        sketch_decode(self.base, m)
    }
    fn clear(&mut self) {
        self.slots.iter_mut().for_each(|s| *s = 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tiny deterministic generator so the core has no RNG dependency.
    struct SplitMix(u64);
    impl SplitMix {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
    }

    /// The sketch never underestimates the exact table, for many random workloads
    /// with heavy collisions (tiny m).
    #[test]
    fn sketch_never_underestimates() {
        for seed in 0..200u64 {
            let mut r = SplitMix(seed);
            let m = 1usize << (r.next() % 5);
            let j = 1 + (r.next() % 3) as u32;
            let base = r.next() % 1000;
            let mut s = MaxSketch::new(m, j, Tick(base));
            let mut e = ExactTouch::new();
            let universe: Vec<Token> = (0..40).map(|i| Token::pk(1, &i.to_string())).collect();
            for _ in 0..300 {
                let x = universe[(r.next() % 40) as usize];
                let k = Tick(base + r.next() % 5000);
                s.bump(x, k);
                e.bump(x, k);
                for y in &universe {
                    assert!(s.get(*y) >= e.get(*y), "seed {seed}");
                }
            }
        }
    }

    #[test]
    fn sketch_saturates_to_infinity() {
        let mut s = MaxSketch::new(8, 2, Tick(10));
        let x = Token::all();
        s.bump(x, Tick(10 + u32::MAX as u64 + 5));
        assert_eq!(s.get(x), Tick(u64::MAX));
        s.clear();
        assert_eq!(s.get(x), Tick(0));
    }

    #[test]
    fn exact_keeps_top_two() {
        let mut e = ExactTouch::new();
        let x = Token::table(3);
        for k in [5, 9, 7, 9, 2] {
            e.bump(x, Tick(k));
        }
        assert_eq!(e.top2(x), (Tick(9), Tick(7)));
        e.block(x, Tick(8));
        assert_eq!(e.top2(x), (Tick(9), Tick(8)));
        e.block(x, Tick(20));
        assert_eq!(e.top2(x), (Tick(20), Tick(20)));
    }

    #[test]
    fn exact_is_max() {
        let mut e = ExactTouch::new();
        let x = Token::table(3);
        e.bump(x, Tick(5));
        e.bump(x, Tick(3));
        assert_eq!(e.get(x), Tick(5));
        assert_eq!(e.get(Token::table(4)), Tick(0));
    }
}
