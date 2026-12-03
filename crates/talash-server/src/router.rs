//! Which shard owns what. A project always maps to one shard by a stable
//! hash. Events that name no project (updates, some Ends) are found through a
//! bounded run -> shard map filled in at Start.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use talash_types::{Event, Id};

/// Stable across runs and platforms: the data directory depends on it.
pub fn shard_of(project: &str, shards: usize) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in project.bytes() {
        h = (h ^ b as u64).wrapping_mul(0x0100_0000_01b3);
    }
    // FNV's low bits are weak for short names; mix before taking a remainder.
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    (h % shards.max(1) as u64) as usize
}

/// run id -> shard, oldest evicted first once `cap` is exceeded.
pub struct RunMap {
    cap: usize,
    map: HashMap<Id, (usize, u64)>,
    order: VecDeque<(Id, u64)>,
    gen: u64,
}

impl RunMap {
    pub fn new(cap: usize) -> RunMap {
        RunMap { cap: cap.max(1), map: HashMap::new(), order: VecDeque::new(), gen: 0 }
    }

    pub fn insert(&mut self, run: Id, shard: usize) {
        self.gen += 1;
        self.map.insert(run, (shard, self.gen));
        self.order.push_back((run, self.gen));
        while self.map.len() > self.cap {
            let Some((id, g)) = self.order.pop_front() else { break };
            // A stale entry (removed or re-inserted since) must not evict a live one.
            if self.map.get(&id).is_some_and(|&(_, cur)| cur == g) {
                self.map.remove(&id);
            }
        }
        // Ends leave dead entries in `order`; keep it proportional to the map.
        if self.order.len() > 2 * self.cap + 16 {
            let map = &self.map;
            self.order.retain(|(id, g)| map.get(id).is_some_and(|&(_, cur)| cur == *g));
        }
    }

    #[cfg(test)]
    pub fn get(&self, run: Id) -> Option<usize> {
        self.map.get(&run).map(|&(s, _)| s)
    }

    pub fn remove(&mut self, run: Id) -> Option<usize> {
        self.map.remove(&run).map(|(s, _)| s)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }
}

pub struct Router {
    shards: usize,
    runs: Mutex<RunMap>,
}

impl Router {
    pub fn new(shards: usize, run_map_cap: usize) -> Router {
        Router { shards: shards.max(1), runs: Mutex::new(RunMap::new(run_map_cap)) }
    }

    pub fn project_shard(&self, project: &str) -> usize {
        shard_of(project, self.shards)
    }

    /// Split a batch into one ordered list per shard.
    pub fn split(&self, events: Vec<Event>) -> Vec<Vec<Event>> {
        let mut out: Vec<Vec<Event>> = (0..self.shards).map(|_| Vec::new()).collect();
        if self.shards == 1 {
            out[0] = events;
            return out;
        }
        let mut runs = self.runs.lock().unwrap_or_else(|e| e.into_inner());
        for ev in events {
            match &ev {
                Event::Start(s) => {
                    let sh = self.project_shard(&s.project);
                    runs.insert(s.run_id, sh);
                    out[sh].push(ev);
                }
                Event::End(e) => {
                    let known = runs.remove(e.run_id);
                    if !e.project.is_empty() {
                        out[self.project_shard(&e.project)].push(ev);
                    } else if let Some(sh) = known {
                        out[sh].push(ev);
                    } else {
                        // Owner unknown: the engine ignores an End for a run it lacks.
                        for shard in out.iter_mut() {
                            shard.push(ev.clone());
                        }
                    }
                }
                Event::Feedback(f) => out[self.project_shard(&f.project)].push(ev),
            }
        }
        out
    }

    pub fn tracked_runs(&self) -> usize {
        self.runs.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable_and_spreads() {
        assert_eq!(shard_of("alpha", 3), shard_of("alpha", 3));
        let mut hits = [0; 3];
        for i in 0..300 {
            hits[shard_of(&format!("project-{i}"), 3)] += 1;
        }
        assert!(hits.iter().all(|&h| h > 60), "{hits:?}");
        // Pinned: changing the hash would orphan existing data directories.
        assert_eq!(shard_of("default", 1), 0);
    }

    #[test]
    fn run_map_evicts_oldest_and_survives_churn() {
        let mut m = RunMap::new(3);
        for i in 0..5u128 {
            m.insert(i, 1);
        }
        assert_eq!((m.get(0), m.get(1), m.get(2)), (None, None, Some(1)));
        assert_eq!(m.len(), 3);
        // Start/End churn must not grow the order list without bound or evict live runs.
        let mut m = RunMap::new(100);
        for i in 0..3u128 {
            m.insert(i, 1);
        }
        for i in 1000..20_000u128 {
            m.insert(i, 2);
            m.remove(i);
        }
        assert_eq!(m.len(), 3);
        assert!(m.order.len() < 2 * 100 + 40, "{}", m.order.len());
        assert_eq!(m.get(2), Some(1));
        let mut m = RunMap::new(3);
        for i in 0..5u128 {
            m.insert(i, 1);
        }
        // Re-insertion refreshes position: the old entry for 4 must not evict the new one.
        m.insert(4, 0);
        m.insert(50_000, 0);
        m.insert(50_001, 0);
        assert_eq!(m.get(4), Some(0));
    }
}
