use std::sync::Arc;

use talash_types::Event;

use crate::{finish, Batch, IntakeError, Options, Rejected};

/// One talash wire event per line; blank lines are skipped (but counted in
/// `Rejected::index`, which is the 0-based line number).
pub fn native_jsonl(body: &[u8], opts: &Options) -> Result<Batch, IntakeError> {
    let (mut events, mut rejected) = (Vec::new(), Vec::new());
    let default: Arc<str> = Arc::from(opts.default_project.as_str());
    for (i, line) in body.split(|&b| b == b'\n').enumerate() {
        let line = line.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(line);
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        let parsed = std::str::from_utf8(line)
            .map_err(|_| "line is not valid UTF-8".to_string())
            .and_then(talash_wire::parse_event_str);
        match parsed {
            Ok(mut ev) => {
                // The wire format requires a project; an empty one means "default".
                let p = match &mut ev {
                    Event::Start(s) => &mut s.project,
                    Event::End(e) => &mut e.project,
                    Event::Feedback(f) => &mut f.project,
                };
                if p.is_empty() {
                    *p = default.clone();
                }
                events.push(ev);
            }
            Err(reason) => rejected.push(Rejected { index: i, reason }),
        }
    }
    Ok(finish(events, rejected))
}
