//! Records the file operations of a RocksDB into a Gazette recovery log,
//! continuing from a recorder in Go: see README.md.

mod env;
mod fsm;
mod recorder;

pub use fsm::State;
pub use recorder::Recorder;
