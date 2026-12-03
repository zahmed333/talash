//! A bounded command queue per shard. Unlike `sync_channel` it can accept a
//! batch for several shards all-or-nothing, so a full queue never leaves half
//! of a request enqueued (the client's retry would then duplicate that half).

use std::collections::VecDeque;
use std::sync::{Condvar, Mutex, MutexGuard};

pub struct Queue<T> {
    state: Mutex<State<T>>,
    ready: Condvar,
    cap: usize,
}

struct State<T> {
    items: VecDeque<T>,
    closed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PushError {
    Full,
    Closed,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl<T> Queue<T> {
    pub fn new(cap: usize) -> Queue<T> {
        Queue { state: Mutex::new(State { items: VecDeque::new(), closed: false }), ready: Condvar::new(), cap: cap.max(1) }
    }

    /// Enqueue one item per queue, or none. `batch` must be sorted by a
    /// global queue order and free of repeats, so two callers cannot deadlock.
    pub fn push_all(batch: Vec<(&Queue<T>, T)>) -> Result<(), PushError> {
        let mut guards: Vec<MutexGuard<'_, State<T>>> = batch.iter().map(|(q, _)| lock(&q.state)).collect();
        for (g, (q, _)) in guards.iter().zip(&batch) {
            if g.closed {
                return Err(PushError::Closed);
            }
            if g.items.len() >= q.cap {
                return Err(PushError::Full);
            }
        }
        for (g, (q, item)) in guards.iter_mut().zip(batch) {
            g.items.push_back(item);
            q.ready.notify_one();
        }
        Ok(())
    }

    /// Enqueue past the capacity limit (control commands). Fails only if closed.
    pub fn push_force(&self, item: T) -> Result<(), PushError> {
        let mut g = lock(&self.state);
        if g.closed {
            return Err(PushError::Closed);
        }
        g.items.push_back(item);
        self.ready.notify_one();
        Ok(())
    }

    /// Wait for the next item.
    pub fn pop(&self) -> T {
        let mut g = lock(&self.state);
        loop {
            if let Some(x) = g.items.pop_front() {
                return x;
            }
            g = self.ready.wait(g).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Refuse further pushes and drop what is queued (its reply channels
    /// close, so waiting requests fail instead of hanging).
    pub fn close(&self) {
        let mut g = lock(&self.state);
        g.closed = true;
        g.items.clear();
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        lock(&self.state).items.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_or_nothing() {
        let (a, b): (Queue<u32>, Queue<u32>) = (Queue::new(1), Queue::new(2));
        assert!(Queue::push_all(vec![(&a, 1), (&b, 1)]).is_ok());
        // a is full now: nothing may land in b either.
        assert_eq!(Queue::push_all(vec![(&a, 2), (&b, 2)]), Err(PushError::Full));
        assert_eq!((a.len(), b.len()), (1, 1));
        assert_eq!(a.pop(), 1);
        assert!(Queue::push_all(vec![(&a, 2), (&b, 2)]).is_ok());
        a.close();
        assert_eq!(a.push_force(3), Err(PushError::Closed));
        assert_eq!(Queue::push_all(vec![(&a, 4), (&b, 4)]), Err(PushError::Closed));
        assert_eq!(b.len(), 2);
    }
}
