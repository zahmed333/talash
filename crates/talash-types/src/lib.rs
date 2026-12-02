//! Contracts shared by every talash crate.
//!
//! Nothing here spawns threads, reads a clock or assumes an async runtime, so
//! an engine built on these types can be hosted by anything.

pub mod bits;
mod error;
mod event;
mod query;
pub mod store;
mod text;
pub mod util;

pub use error::{Error, Result};
pub use event::{Event, Feedback, Id, Micros, RunEnd, RunKind, RunStart, Status, Value};
pub use query::{Agg, Filter, NumField, RunRef, RunRow, Sizes, Stats, TraceEngine, TraceView};
pub use store::{Blob, BlobStore, FsStore, MemStore};
pub use text::{ListRef, MsgId, TextDone, TextJob, TextStore};
