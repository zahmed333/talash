//! The talash storage and query core.
//!
//! A [`Lake`] is one shard: a single writer and any number of readers over a
//! set of projects. It performs no I/O of its own beyond the [`BlobStore`] it
//! is given, spawns no threads and reads no clock, so the host decides
//! scheduling, durability and placement. See `DESIGN.md` at the workspace root.
//!
//! [`BlobStore`]: talash_types::BlobStore

mod jobs;
mod lake;
mod mem;
mod plain_text;
mod seg;

pub use jobs::{Done, Job};
pub use lake::{Config, Lake, RunDetail};
pub use plain_text::PlainText;
