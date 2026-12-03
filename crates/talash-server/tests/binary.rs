//! The binary: flags, and clean shutdown on `quit` and on stdin EOF.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use common::*;
use serde_json::json;

fn launch(dir: &std::path::Path) -> (std::process::Child, Client) {
    // Only the banner is read; the pipe is then closed, which must not crash the server.
    let mut child = Command::new(env!("CARGO_BIN_EXE_talash-server"))
        .args(["--data", dir.to_str().unwrap(), "--listen", "127.0.0.1:0", "--shards", "2", "--workers", "1"])
        .args(["--http-threads", "2", "--commit-every", "100", "--max-body-mb", "1"])
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap()).read_line(&mut line).unwrap();
    let addr = line.trim().rsplit("http://").next().unwrap().parse().unwrap_or_else(|_| panic!("banner: {line:?}"));
    (child, Client(addr))
}

#[test]
fn quit_and_eof_shut_down_cleanly() {
    let dir = temp_dir("binary");
    let ev = br#"{"type":"start","run_id":"1","project":"p","ts":1000,"name":"x"}"#;
    let (mut child, c) = launch(&dir);
    assert_eq!(c.post("/v1/events", ev).status, 200);
    writeln!(child.stdin.as_mut().unwrap(), "quit").unwrap();
    assert!(child.wait().unwrap().success());

    // Data survived, and the clean stop left nothing to replay; EOF also stops it.
    let (mut child, c) = launch(&dir);
    assert_eq!(c.query(json!({"op": "aggregate", "filter": {"project": "p"}}))["count"], 1);
    let s = c.get("/v1/stats").json();
    assert!(s["shards"].as_array().unwrap().iter().all(|x| x["replayed_at_open"]["applied"] == 0), "{s}");
    drop(child.stdin.take());
    assert!(child.wait().unwrap().success());

    // Bad flags: usage error, no panic.
    let out = Command::new(env!("CARGO_BIN_EXE_talash-server")).args(["--shards", "x"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    let _ = std::fs::remove_dir_all(dir);
}
