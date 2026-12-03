//! Whole-server tests over real sockets, checked against the brute-force oracle.

mod common;

use std::time::{Duration, Instant};

use common::*;
use serde_json::json;
use talash_gen::{generate, GenConfig, Oracle};
use talash_types::util::Rng;
use talash_types::Event;

fn workload(threads: usize, seed: u64) -> (Vec<Event>, talash_gen::GenInfo) {
    generate(&GenConfig { threads, seed, p_crash: 0.05, p_late: 0.05, ..Default::default() })
}

fn matches_oracle(shards: usize, tag: &str) {
    let (events, info) = workload(200, 41);
    let dir = temp_dir(tag);
    let (server, c) = start(small_config(&dir, shards));
    let mut oracle = Oracle::default();
    let mut rng = Rng::new(7);
    let mut at = 0;
    while at < events.len() {
        let n = (rng.range(20, 250) as usize).min(events.len() - at);
        post_events(c, &events[at..at + n], n);
        feed_oracle(&mut oracle, &events[at..at + n]);
        at += n;
    }
    let n = compare(c, &oracle, &info, &format!("{shards} shard(s)")).unwrap();
    assert!(n.search_hits > 0 && n.feedback > 0, "{n:?}");

    // Stats: every shard reported, and the merged wire `stats` sees all projects.
    let s = c.get("/v1/stats").json();
    assert_eq!(s["shards"].as_array().unwrap().len(), shards);
    let total_seq: u64 = s["shards"].as_array().unwrap().iter().map(|x| x["last_seq"].as_u64().unwrap()).sum();
    assert!(total_seq >= events.len() as u64, "{s}");
    let w = c.query(json!({"op": "stats"}));
    let mut want = info.projects.clone();
    want.sort();
    let got: Vec<String> = w["projects"].as_array().unwrap().iter().map(|p| p.as_str().unwrap().to_string()).collect();
    assert!(want.iter().all(|p| got.contains(p)), "{got:?} vs {want:?}");
    assert!(w["segments"].as_u64().unwrap() > 0, "{w}");

    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn answers_match_the_oracle_with_one_shard() {
    matches_oracle(1, "oracle1");
}

#[test]
fn answers_match_the_oracle_with_three_shards() {
    matches_oracle(3, "oracle3");
}

/// Kill the server at intervals, sometimes with a request in flight, restart
/// on the same directory and check nothing acknowledged was lost.
fn crash_run(shards: usize, tag: &str, seed: u64) {
    let (events, info) = workload(200, seed);
    let dir = temp_dir(tag);
    let mut oracle = Oracle::default();
    let mut rng = Rng::new(seed);
    let (first, mut c) = start(small_config(&dir, shards));
    let mut server = Some(first);
    let (mut at, mut kills, mut inflight_kills, mut unacked, mut replayed) = (0usize, 0, 0, 0, 0u64);
    let every = events.len() / 7;
    let mut next_kill = every;
    while at < events.len() {
        let n = (rng.range(1, 200) as usize).min(events.len() - at);
        let body = jsonl(&events[at..at + n]);
        let kill_now = at >= next_kill && kills < 6;
        let acked = if kill_now && kills % 2 == 1 {
            // Kill while this request is on its way.
            inflight_kills += 1;
            let res = std::thread::scope(|s| {
                let h = s.spawn(|| c.try_post("/v1/events", &body));
                std::thread::sleep(Duration::from_micros(rng.range(0, 3000)));
                server.take().unwrap().kill();
                h.join().unwrap()
            });
            match res {
                Ok(r) if r.status == 200 => true,
                _ => {
                    unacked += 1;
                    false
                }
            }
        } else {
            let r = c.post("/v1/events", &body);
            assert_eq!(r.status, 200, "{}", r.body);
            if kill_now {
                server.take().unwrap().kill();
            }
            true
        };
        if acked {
            feed_oracle(&mut oracle, &events[at..at + n]);
            at += n;
        }
        if kill_now {
            kills += 1;
            next_kill += every;
            let s = start(small_config(&dir, shards));
            server = Some(s.0);
            c = s.1;
            let st = c.get("/v1/stats").json();
            replayed += st["shards"].as_array().unwrap().iter().map(|x| x["replayed_at_open"]["applied"].as_u64().unwrap()).sum::<u64>();
            if kills % 2 == 0 || kills == 1 {
                compare(c, &oracle, &info, &format!("{tag}: after kill {kills} at {at}")).unwrap();
            }
        }
    }
    assert!(kills >= 5 && inflight_kills >= 2, "kills {kills}, in flight {inflight_kills} ({unacked} unacknowledged)");
    let n = compare(c, &oracle, &info, &format!("{tag}: end of stream")).unwrap();
    assert!(n.search_hits > 0 && n.feedback > 0, "{n:?}");
    assert!(replayed > 0, "no restart ever had to replay the log");
    let s = c.get("/v1/stats").json();
    assert!(s["shards"].as_array().unwrap().iter().all(|x| x["last_seq"].as_u64().unwrap() > 0), "{s}");

    // A clean shutdown leaves nothing to replay.
    server.take().unwrap().shutdown().unwrap();
    let (server, c) = start(small_config(&dir, shards));
    let s = c.get("/v1/stats").json();
    for sh in s["shards"].as_array().unwrap() {
        assert_eq!(sh["replayed_at_open"]["applied"], 0, "{s}");
        assert_eq!(sh["log_files"], 0, "{s}");
    }
    compare(c, &oracle, &info, &format!("{tag}: after clean shutdown")).unwrap();
    server.shutdown().unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn survives_kills_and_restarts_with_one_shard() {
    crash_run(1, "crash1", 51);
}

#[test]
fn survives_kills_and_restarts_with_three_shards() {
    crash_run(3, "crash3", 52);
}

#[test]
fn concurrent_clients_reach_the_oracle_state() {
    for shards in [1, 3] {
        let (events, info) = workload(200, 61);
        let keys = thread_keys(&events);
        let dir = temp_dir(&format!("conc{shards}"));
        let (server, c) = start(small_config(&dir, shards));
        const CLIENTS: u128 = 8;
        let mut slices: Vec<Vec<Event>> = vec![Vec::new(); CLIENTS as usize];
        for (e, k) in events.iter().zip(&keys) {
            slices[(*k % CLIENTS) as usize].push(e.clone());
        }
        std::thread::scope(|s| {
            for slice in &slices {
                s.spawn(move || post_events(c, slice, 40));
            }
        });
        let mut oracle = Oracle::default();
        feed_oracle(&mut oracle, &events);
        compare(c, &oracle, &info, &format!("{shards} shards, 8 clients")).unwrap();
        server.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)]
}

/// Release-mode throughput: `cargo test --release -p talash-server -- --ignored --nocapture`
#[test]
#[ignore]
fn throughput() {
    let (events, _) = generate(&GenConfig { threads: 4000, seed: 5, ..Default::default() });
    let keys = thread_keys(&events);
    println!("workload: {} events", events.len());
    for clients in [1usize, 4] {
        let dir = temp_dir(&format!("bench{clients}"));
        let mut cfg = talash_server::ServerConfig::new(&dir);
        cfg.listen = "127.0.0.1:0".into();
        let (server, c) = start(cfg);
        let mut slices: Vec<Vec<Event>> = vec![Vec::new(); clients];
        for (e, k) in events.iter().zip(&keys) {
            slices[(*k % clients as u128) as usize].push(e.clone());
        }
        let bodies: Vec<Vec<Vec<u8>>> = slices.iter().map(|s| s.chunks(100).map(jsonl).collect()).collect();
        let t0 = Instant::now();
        let mut lat: Vec<Duration> = std::thread::scope(|s| {
            let hs: Vec<_> = bodies
                .iter()
                .map(|bs| {
                    s.spawn(move || {
                        bs.iter()
                            .map(|b| {
                                let t = Instant::now();
                                let r = c.post("/v1/events", b);
                                assert_eq!(r.status, 200, "{}", r.body);
                                t.elapsed()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
        });
        let secs = t0.elapsed().as_secs_f64();
        lat.sort();
        println!(
            "{clients} client(s): {:.0} events/s ({} requests of 100 in {secs:.2}s), latency median {:?}, p99 {:?}, max {:?}",
            events.len() as f64 / secs,
            lat.len(),
            percentile(&lat, 0.5),
            percentile(&lat, 0.99),
            lat.last().unwrap()
        );
        server.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
