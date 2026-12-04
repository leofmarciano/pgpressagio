//! Pressagio protocol core: pure protocol logic, with **no I/O**.
//!
//! Ordering, ticks, footprints and serving decisions live here, so that the very same code
//! runs inside the model checker (`pressagio-model`), the deterministic simulation and the
//! production binaries.

pub mod clock;
pub mod edge;
pub mod fence;
pub mod frame;
pub mod gate;
pub mod ordering;
pub mod quorum;
pub mod sequencer;
pub mod time_bound;
pub mod token;
pub mod touch;
pub mod types;
pub mod wall;

pub use types::{BackendId, ClassId, ClassSet, Epoch, MAX_CLASSES, Nanos, Owner, RegId, Tick};
