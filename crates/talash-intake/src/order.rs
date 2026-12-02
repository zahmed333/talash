use std::collections::HashMap;

use talash_types::{Event, Id};

/// See the crate docs for the guarantees. Iterative, so a long parent chain or
/// a cycle cannot overflow the stack.
pub(crate) fn order(events: Vec<Event>) -> Vec<Event> {
    let n = events.len();
    let mut first_start: HashMap<Id, usize> = HashMap::new();
    for (i, e) in events.iter().enumerate() {
        if let Event::Start(s) = e {
            first_start.entry(s.run_id).or_insert(i);
        }
    }
    let mut ends_of: HashMap<Id, Vec<usize>> = HashMap::new();
    for (i, e) in events.iter().enumerate() {
        if let Event::End(en) = e {
            if first_start.contains_key(&en.run_id) {
                ends_of.entry(en.run_id).or_default().push(i);
            }
        }
    }
    let mut slots: Vec<Option<Event>> = events.into_iter().map(Some).collect();
    // 0 = pending, 1 = on the current chain, 2 = emitted
    let mut state = vec![0u8; n];
    let mut out = Vec::with_capacity(n);
    let mut stack: Vec<usize> = Vec::new();
    for i in 0..n {
        if state[i] != 0 || !matches!(slots[i], Some(Event::Start(_))) {
            continue;
        }
        stack.clear();
        let mut cur = i;
        loop {
            state[cur] = 1;
            stack.push(cur);
            let parent = match &slots[cur] {
                Some(Event::Start(s)) => s.parent_id,
                _ => 0,
            };
            match first_start.get(&parent) {
                Some(&pi) if parent != 0 && state[pi] == 0 => cur = pi,
                _ => break,
            }
        }
        while let Some(k) = stack.pop() {
            state[k] = 2;
            let ev = slots[k].take().unwrap();
            let run = if let Event::Start(s) = &ev { s.run_id } else { 0 };
            out.push(ev);
            if let Some(ends) = ends_of.remove(&run) {
                for j in ends {
                    state[j] = 2;
                    out.extend(slots[j].take());
                }
            }
        }
    }
    out.extend(slots.into_iter().flatten());
    out
}
