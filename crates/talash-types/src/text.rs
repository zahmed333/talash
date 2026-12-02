use std::sync::Arc;

use crate::{BlobStore, Id, Result, Stats};

/// Dense id of a distinct message within one text store.
pub type MsgId = u32;

/// A stored, ordered list of messages (the inputs or outputs of one run).
///
/// Lists are stored as paths in a prefix tree, so a run whose input extends
/// an earlier run's input costs one node per new message, not one entry per
/// message. `node` is the last node of the path; `len` is the path length.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
#[repr(C)]
pub struct ListRef {
    pub node: u32,
    pub len: u32,
}

impl ListRef {
    pub const EMPTY: ListRef = ListRef { node: u32::MAX, len: 0 };
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Message storage and full-text search for ONE project. The engine keeps one
/// instance per project, so content is never deduplicated across projects.
pub trait TextStore: Sized {
    /// Open (or create) the store whose blobs live under `prefix` in `store`.
    fn open(store: Arc<dyn BlobStore>, prefix: &str) -> Result<Self>;

    /// Store a run's message list. Each distinct message body is stored once;
    /// `thread` (0 = none) is recorded as a thread containing every message.
    fn put_list(&mut self, msgs: &[Arc<str>], thread: Id) -> ListRef;

    /// Append the message ids of a list to `out`, in order.
    fn read_list(&self, list: ListRef, out: &mut Vec<MsgId>);

    /// UTF-8 byte length of a message, without fetching its body.
    fn msg_len(&self, id: MsgId) -> u32;

    /// Append a message body to `out`.
    fn get(&self, id: MsgId, out: &mut Vec<u8>, st: &mut Stats) -> Result<()>;

    /// Append to `out` the distinct non-zero thread ids, ascending, of threads
    /// containing a message with `term` as a whole token.
    fn search(&self, term: &str, out: &mut Vec<Id>, st: &mut Stats);

    /// Persist everything buffered. Must not change any answer.
    fn flush(&mut self) -> Result<()>;

    /// (message body bytes, search index bytes) currently stored.
    fn sizes(&self) -> (u64, u64);

    /// Hand out one piece of slow work (building an index chunk, compacting
    /// metadata) to run on any thread, or `None` if nothing is ready. Must be
    /// O(1) when there is nothing: the engine calls it after every write.
    ///
    /// The store stays fully usable, with every answer unchanged, while a job
    /// is outstanding. A store may never depend on jobs being taken: `flush`
    /// must still persist everything, and memory must stay bounded if the
    /// host never calls this.
    fn take_job(&mut self) -> Option<TextJob> {
        None
    }

    /// Install the result of a job from [`TextStore::take_job`]. If the job
    /// failed, return its error and make the work available again. A result
    /// for work the store has since done itself is accepted and ignored.
    fn finish_job(&mut self, _done: TextDone) -> Result<()> {
        Ok(())
    }
}

/// Slow work detached from a [`TextStore`]; run it anywhere, then pass the
/// result to [`TextStore::finish_job`] on the store it came from.
pub type TextJob = Box<dyn FnOnce() -> TextDone + Send>;
/// The opaque result of a [`TextJob`].
pub type TextDone = Box<dyn std::any::Any + Send>;
