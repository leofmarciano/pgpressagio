//! The only unsafe code of the node agent: map a file and view it as atomics.
#![allow(unsafe_code)]

use std::fs::OpenOptions;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicU64};

use memmap2::MmapMut;

/// A shared mapping, accessed only through atomics (by every process that maps it).
pub struct Mapping {
    map: MmapMut,
}

impl Mapping {
    /// Create (or truncate) the file at `path` with `len` zero bytes and map it.
    pub fn create(path: &Path, len: usize) -> std::io::Result<Mapping> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        f.set_len(len as u64)?;
        Self::map(&f)
    }

    /// Map an existing file.
    pub fn open(path: &Path) -> std::io::Result<Mapping> {
        let f = OpenOptions::new().read(true).write(true).open(path)?;
        Self::map(&f)
    }

    fn map(f: &std::fs::File) -> std::io::Result<Mapping> {
        // SAFETY: the file may be changed by another process while mapped (that is the point:
        // the agent writes, pods read). Every access goes through the atomic views below, never
        // through plain references to the bytes, so concurrent changes are not data races.
        let map = unsafe { MmapMut::map_mut(f)? };
        Ok(Mapping { map })
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// `n` 64-bit atomics starting at byte `offset` (a multiple of 8).
    pub fn u64s(&self, offset: usize, n: usize) -> &[AtomicU64] {
        assert!(offset.is_multiple_of(8) && offset + n * 8 <= self.map.len());
        // SAFETY: in bounds and 8-aligned (the mapping is page-aligned); `AtomicU64` has the
        // size and alignment of `u64`; the bytes live as long as `self`; all accesses (in every
        // process) are atomic.
        unsafe { std::slice::from_raw_parts(self.map.as_ptr().add(offset).cast::<AtomicU64>(), n) }
    }

    /// `n` 32-bit atomics starting at byte `offset` (a multiple of 4).
    pub fn u32s(&self, offset: usize, n: usize) -> &[AtomicU32] {
        assert!(offset.is_multiple_of(4) && offset + n * 4 <= self.map.len());
        // SAFETY: as for `u64s`.
        unsafe { std::slice::from_raw_parts(self.map.as_ptr().add(offset).cast::<AtomicU32>(), n) }
    }
}
