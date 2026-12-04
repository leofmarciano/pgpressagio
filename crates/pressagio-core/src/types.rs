//! Basic protocol types.

use core::fmt;

/// A duration or an instant on some monotonic clock, in nanoseconds (or model units).
///
/// Instants from different clocks are never compared directly; the only bridge between the
/// Sequencer clock and an Edge clock is [`crate::time_bound::TimeBound`].
pub type Nanos = u64;

/// A tick of the Sequencer timeline: `tick(x) = floor(x / tau)`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Tick(pub u64);

impl Tick {
    /// `tick(x) = floor(x / tau)`.
    #[inline]
    pub fn of(x: Nanos, tau: Nanos) -> Tick {
        Tick(x / tau)
    }

    /// The first instant of this tick, `k * tau` (saturating).
    #[inline]
    pub fn start(self, tau: Nanos) -> Nanos {
        self.0.saturating_mul(tau)
    }
}

impl fmt::Debug for Tick {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "t{}", self.0)
    }
}

/// Epoch number. A new epoch zeroes every touch table and every cache entry.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct Epoch(pub u64);

/// Lead class (each class has its own lead `L`, in ticks).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct ClassId(pub u16);

/// Largest number of lead classes (bits of [`ClassSet`]).
pub const MAX_CLASSES: usize = 16;

/// A set of lead classes: the classes a footprint touches, or the classes an
/// entry depends on. Bit `i` = class `i`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct ClassSet(pub u16);

impl ClassSet {
    pub const EMPTY: ClassSet = ClassSet(0);
    pub fn single(c: ClassId) -> ClassSet {
        ClassSet(1u16 << c.0)
    }
    /// Classes `0..n`.
    pub fn first(n: usize) -> ClassSet {
        let n = n.min(MAX_CLASSES);
        ClassSet(if n == MAX_CLASSES {
            u16::MAX
        } else {
            (1u16 << n) - 1
        })
    }
    pub fn contains(self, c: ClassId) -> bool {
        (c.0 as usize) < MAX_CLASSES && self.0 & (1u16 << c.0) != 0
    }
    pub fn insert(&mut self, c: ClassId) {
        self.0 |= 1u16 << c.0;
    }
    pub fn union(self, o: ClassSet) -> ClassSet {
        ClassSet(self.0 | o.0)
    }
    pub fn is_empty(self) -> bool {
        self.0 == 0
    }
    pub fn iter(self) -> impl Iterator<Item = ClassId> {
        (0..MAX_CLASSES as u16)
            .filter(move |i| self.0 & (1u16 << i) != 0)
            .map(ClassId)
    }
}

/// Identifier of an omen registration inside one epoch.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct RegId(pub u64);

/// Identity of a PostgreSQL backend: `pid` + `backend_start`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct BackendId {
    pub pid: u32,
    pub backend_start: u64,
}

/// Who registered an omen: which Gate and which backend will forward the `COMMIT`.
/// The Sequencer needs the backend identity to resolve the omen when the Gate is gone.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Debug)]
pub struct Owner {
    pub gate: u32,
    pub backend: BackendId,
}
