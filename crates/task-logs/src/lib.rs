//! Bounded reads of a single, already authorized task log journal.

mod matcher;
mod scan;
mod window;

pub use matcher::{Filter, Level, Record};
pub use scan::{Batch, Cursor, Limits, Read, Stats, Stop, open, scan};

const MAX_RECORD_BYTES: usize = 128 << 10;
const MAX_INPUT_BYTES: usize = 16 << 20;
