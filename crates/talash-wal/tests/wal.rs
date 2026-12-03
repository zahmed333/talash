//! The log must give back exactly what was appended, in order, from any
//! starting point; survive being cut off mid-write; and never panic on damage.

use std::fs;
use std::path::{Path, PathBuf};

use talash_gen::{generate, GenConfig};
use talash_types::util::Rng;
use talash_types::Event;
use talash_wal::{Wal, WalConfig};

fn events(threads: usize, seed: u64) -> Vec<Event> {
    generate(&GenConfig { threads, seed, ..Default::default() }).0
}

fn dir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("talash-wal-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn show(ev: &Event) -> String {
    format!("{ev:?}")
}

fn replay_all(wal: &mut Wal, from: u64) -> Vec<(u64, String)> {
    let mut out = Vec::new();
    wal.replay(from, |seq, ev| {
        out.push((seq, show(&ev)));
        Ok(())
    })
    .unwrap();
    out
}

fn expect(evs: &[Event], from: u64) -> Vec<(u64, String)> {
    evs.iter().enumerate().map(|(i, e)| (i as u64 + 1, show(e))).filter(|(s, _)| *s >= from).collect()
}

fn log_bytes(d: &Path) -> u64 {
    fs::read_dir(d).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum()
}

fn copy_dir(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        fs::copy(e.path(), to.join(e.file_name())).unwrap();
    }
}

fn newest(d: &Path) -> PathBuf {
    let mut files: Vec<PathBuf> = fs::read_dir(d).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    files.pop().unwrap()
}

#[test]
fn round_trip_with_messages_written_once() {
    let evs = events(150, 1);
    let d = dir("roundtrip");
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    for (i, ev) in evs.iter().enumerate() {
        assert_eq!(wal.append(ev).unwrap(), i as u64 + 1);
        if i % 97 == 0 {
            wal.sync().unwrap();
        }
    }
    wal.sync().unwrap();
    assert_eq!(wal.next_seq(), evs.len() as u64 + 1);
    assert_eq!(replay_all(&mut wal, 1), expect(&evs, 1));

    // Re-sent history must not be re-written: the log is far smaller than its input.
    let raw: u64 = evs
        .iter()
        .map(|e| match e {
            Event::Start(s) => s.inputs.iter().map(|m| m.len() as u64).sum(),
            Event::End(e) => e.outputs.iter().map(|m| m.len() as u64).sum(),
            Event::Feedback(_) => 0,
        })
        .sum();
    let on_disk = log_bytes(&d);
    assert!(on_disk * 4 < raw, "log is {on_disk} bytes for {raw} bytes of messages");
    drop(wal);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn replay_from_any_point_across_files() {
    let evs = events(120, 2);
    let d = dir("ranges");
    let mut wal = Wal::open(&d, WalConfig { file_bytes: 200 << 10 }, 1).unwrap();
    for ev in &evs {
        wal.append(ev).unwrap();
    }
    wal.sync().unwrap();
    assert!(wal.file_count() >= 4, "only {} files", wal.file_count());
    let n = evs.len() as u64;
    let mut rng = Rng::new(2);
    for from in [1, 2, n / 3, n / 2, n - 1, n, n + 1, n + 50].into_iter().chain((0..12).map(|_| rng.range(1, n))) {
        assert_eq!(replay_all(&mut wal, from), expect(&evs, from), "from {from}");
    }
    // Starting inside a file means reading its earlier records for their message bodies.
    let stats = wal.replay(n / 2, |_, _| Ok(())).unwrap();
    assert_eq!(stats.applied, n - n / 2 + 1);
    assert!(stats.skipped > 0);
    drop(wal);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn reopening_continues_the_numbering() {
    let evs = events(80, 3);
    let d = dir("reopen");
    let cut = [evs.len() / 4, evs.len() / 2, evs.len() * 3 / 4, evs.len()];
    let mut done = 0;
    for &upto in &cut {
        let mut wal = Wal::open(&d, WalConfig { file_bytes: 300 << 10 }, 1).unwrap();
        assert_eq!(wal.next_seq(), done as u64 + 1);
        assert_eq!(replay_all(&mut wal, 1), expect(&evs[..done], 1));
        for ev in &evs[done..upto] {
            wal.append(ev).unwrap();
        }
        wal.sync().unwrap();
        done = upto;
    }
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    assert_eq!(replay_all(&mut wal, 1), expect(&evs, 1));
    drop(wal);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn a_log_cut_off_mid_write_keeps_every_whole_record() {
    let evs = events(60, 4);
    let d = dir("torn");
    {
        let mut wal = Wal::open(&d, WalConfig { file_bytes: 400 << 10 }, 1).unwrap();
        for ev in &evs {
            wal.append(ev).unwrap();
        }
        wal.sync().unwrap();
    }
    let full = fs::metadata(newest(&d)).unwrap().len();
    let scratch = dir("torn-copy");
    let mut rng = Rng::new(4);
    let mut lost_some = 0;
    for round in 0..40 {
        copy_dir(&d, &scratch);
        // Cut the newest file anywhere, including inside its header.
        let len = if round < 4 { [0, 7, 24, full - 1][round] } else { rng.below(full) };
        fs::OpenOptions::new().write(true).open(newest(&scratch)).unwrap().set_len(len).unwrap();

        let mut wal = Wal::open(&scratch, WalConfig::default(), 1).unwrap();
        let kept = wal.next_seq() - 1;
        assert!(kept <= evs.len() as u64);
        lost_some += (kept < evs.len() as u64) as u32;
        // Exactly a prefix survives, and it is intact.
        assert_eq!(replay_all(&mut wal, 1), expect(&evs[..kept as usize], 1), "cut at {len}");
        // The log is usable again: the lost events can be appended afresh.
        for ev in &evs[kept as usize..] {
            wal.append(ev).unwrap();
        }
        wal.sync().unwrap();
        drop(wal);
        let mut wal = Wal::open(&scratch, WalConfig::default(), 1).unwrap();
        assert_eq!(replay_all(&mut wal, 1), expect(&evs, 1), "after re-append, cut at {len}");
    }
    assert!(lost_some > 30, "cuts rarely lost anything ({lost_some}/40): the test is not cutting records");
    let _ = fs::remove_dir_all(d);
    let _ = fs::remove_dir_all(scratch);
}

#[test]
fn truncation_drops_only_what_is_older() {
    let evs = events(120, 5);
    let d = dir("truncate");
    let mut wal = Wal::open(&d, WalConfig { file_bytes: 150 << 10 }, 1).unwrap();
    for ev in &evs {
        wal.append(ev).unwrap();
    }
    wal.sync().unwrap();
    let n = evs.len() as u64;
    let before = wal.file_count();
    assert!(before >= 5);
    assert_eq!(wal.truncate_before(1).unwrap(), 0);
    let mut files = before;
    for keep_from in [n / 5, n / 2, n * 4 / 5] {
        let deleted = wal.truncate_before(keep_from).unwrap();
        files -= deleted;
        assert_eq!(wal.file_count(), files);
        // Everything from the watermark on is still there, in full.
        assert_eq!(replay_all(&mut wal, keep_from), expect(&evs, keep_from), "keep from {keep_from}");
    }
    assert!(files < before);
    // The file being written is never deleted from under the writer.
    wal.truncate_before(n + 1).unwrap();
    assert_eq!(wal.file_count(), 1);
    drop(wal);

    // Once closed and fully committed, nothing need remain; numbering still carries on.
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    assert_eq!(wal.next_seq(), n + 1);
    wal.truncate_before(n + 1).unwrap();
    assert_eq!(wal.file_count(), 0);
    drop(wal);
    let mut wal = Wal::open(&d, WalConfig::default(), n + 1).unwrap();
    assert_eq!(wal.next_seq(), n + 1);
    assert_eq!(wal.append(&evs[0]).unwrap(), n + 1);
    wal.sync().unwrap();
    assert_eq!(replay_all(&mut wal, 1), vec![(n + 1, show(&evs[0]))]);
    drop(wal);
    let _ = fs::remove_dir_all(d);
}

#[test]
fn damage_is_an_error_or_a_shorter_log_never_a_panic_or_wrong_data() {
    let evs = events(60, 6);
    let d = dir("damage");
    {
        let mut wal = Wal::open(&d, WalConfig { file_bytes: 200 << 10 }, 1).unwrap();
        for ev in &evs {
            wal.append(ev).unwrap();
        }
        wal.sync().unwrap();
    }
    let want = expect(&evs, 1);
    let scratch = dir("damage-copy");
    let mut rng = Rng::new(6);
    let (mut errors, mut shorter) = (0, 0);
    for _ in 0..120 {
        copy_dir(&d, &scratch);
        let mut files: Vec<PathBuf> = fs::read_dir(&scratch).unwrap().map(|e| e.unwrap().path()).collect();
        files.sort();
        let victim = &files[rng.below(files.len() as u64) as usize];
        let mut bytes = fs::read(victim).unwrap();
        let at = rng.below(bytes.len() as u64) as usize;
        bytes[at] ^= 1 << rng.below(8);
        fs::write(victim, &bytes).unwrap();

        let Ok(mut wal) = Wal::open(&scratch, WalConfig::default(), 1) else {
            errors += 1;
            continue;
        };
        let mut got = Vec::new();
        match wal.replay(1, |seq, ev| {
            got.push((seq, show(&ev)));
            Ok(())
        }) {
            Err(_) => errors += 1,
            // A flipped bit may only ever cost the tail of the log, never alter a record.
            Ok(_) => {
                assert!(got.len() <= want.len());
                assert_eq!(got[..], want[..got.len()], "a damaged log returned altered records");
                shorter += (got.len() < want.len()) as u32;
            }
        }
    }
    assert!(errors > 0 && shorter > 0, "errors {errors}, shorter {shorter}");
    let _ = fs::remove_dir_all(d);
    let _ = fs::remove_dir_all(scratch);
}

#[test]
fn the_same_message_in_two_projects_is_kept_apart() {
    use std::sync::Arc;
    use talash_types::{RunKind, RunStart};
    let mk = |run: u128, project: &str, body: &Arc<str>| {
        Event::Start(RunStart {
            run_id: run,
            trace_id: run,
            parent_id: 0,
            thread_id: 0,
            project: Arc::from(project),
            ts: run as u64,
            kind: RunKind::Llm,
            name: Arc::from("chat"),
            attrs: vec![],
            tags: vec![],
            inputs: vec![body.clone(), body.clone()],
        })
    };
    let body: Arc<str> = Arc::from("x".repeat(5000));
    let evs = vec![mk(1, "a", &body), mk(2, "b", &body), mk(3, "a", &body)];
    let d = dir("projects");
    let mut wal = Wal::open(&d, WalConfig::default(), 1).unwrap();
    for ev in &evs {
        wal.append(ev).unwrap();
    }
    wal.sync().unwrap();
    assert_eq!(replay_all(&mut wal, 1), expect(&evs, 1));
    // Six uses of the body: written once per project, referenced four times.
    let on_disk = log_bytes(&d);
    assert!((10_000..11_000).contains(&on_disk), "log is {on_disk} bytes");
    drop(wal);
    let _ = fs::remove_dir_all(d);
}
