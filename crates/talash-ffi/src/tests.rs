use std::ffi::{c_char, CStr, CString};
use std::ptr;

use serde_json::{json, Value as J};

use super::*;

unsafe fn take(p: *mut c_char) -> J {
    assert!(!p.is_null());
    let v = serde_json::from_str(CStr::from_ptr(p).to_str().unwrap()).unwrap();
    tl_free(p);
    v
}

unsafe fn req(l: *mut tl_lake, r: &J) -> J {
    let s = r.to_string();
    take(tl_request(l, s.as_ptr() as *const c_char, s.len()))
}

fn start(run: u64, ts: u64) -> J {
    json!({"type": "start", "run_id": run, "trace_id": 1, "project": "p", "ts": ts, "kind": "tool",
        "name": "t", "attrs": {"k": "v"}, "inputs": ["hello there"]})
}

#[test]
fn open_request_close_in_memory() {
    unsafe {
        let mut err: *mut c_char = 1 as *mut c_char;
        let l = tl_open(ptr::null(), &mut err);
        assert!(!l.is_null());
        assert!(err.is_null());

        let r = req(l, &json!({"op": "ingest", "events": [
            start(1, 10), start(2, 20),
            {"type": "end", "run_id": 1, "trace_id": 1, "project": "p", "ts": 30, "status": "success", "tokens": 5},
        ]}));
        assert_eq!(r["ok"], true);
        assert_eq!(r["result"]["ingested"], 3);

        let r = req(l, &json!({"op": "aggregate", "filter": {"project": "p", "eq": {"status": "success"}}}));
        assert_eq!(r["result"], json!({"count": 1, "tokens": 5, "cost_nanos": 0}));
        let r = req(l, &json!({"op": "top_runs", "filter": {"project": "p"}, "k": 5}));
        assert_eq!(r["result"].as_array().unwrap().len(), 2);
        let r = req(l, &json!({"op": "scan", "filter": {"project": "p", "eq": {"k": "v"}}, "payloads": true}));
        assert_eq!(r["result"][0]["inputs"], json!(["hello there"]));

        // Errors are responses, not crashes.
        let r = req(l, &json!({"op": "nope"}));
        assert_eq!(r["ok"], false);
        let bad = b"{not json";
        let r = take(tl_request(l, bad.as_ptr() as *const c_char, bad.len()));
        assert_eq!(r["ok"], false);
        let bad = [0xffu8, 0xfe];
        let r = take(tl_request(l, bad.as_ptr() as *const c_char, bad.len()));
        assert!(r["error"].as_str().unwrap().contains("UTF-8"));
        let r = take(tl_request(l, b"".as_ptr() as *const c_char, 0));
        assert_eq!(r["ok"], false);

        tl_close(l);
    }
}

#[test]
fn null_pointers_are_safe() {
    unsafe {
        let r = take(tl_request(ptr::null_mut(), b"{}".as_ptr() as *const c_char, 2));
        assert_eq!(r["ok"], false);
        let l = tl_open(ptr::null(), ptr::null_mut());
        assert!(!l.is_null());
        let r = take(tl_request(l, ptr::null(), 0));
        assert_eq!(r["ok"], false);
        tl_free(ptr::null_mut());
        tl_close(ptr::null_mut());
        tl_close(l);
    }
}

#[test]
fn open_error_reports_message() {
    unsafe {
        // A path under a regular file cannot become a directory.
        let file = std::env::temp_dir().join(format!("talash-ffi-test-{}-file", std::process::id()));
        std::fs::write(&file, b"x").unwrap();
        let dir = CString::new(file.join("sub").to_str().unwrap()).unwrap();
        let mut err: *mut c_char = ptr::null_mut();
        assert!(tl_open(dir.as_ptr(), &mut err).is_null());
        assert!(!err.is_null());
        tl_free(err);
        // Also fine without an err_out.
        assert!(tl_open(dir.as_ptr(), ptr::null_mut()).is_null());
        let _ = std::fs::remove_file(&file);

        let bad = [0xffu8, 0];
        let mut err: *mut c_char = ptr::null_mut();
        assert!(tl_open(bad.as_ptr() as *const c_char, &mut err).is_null());
        assert!(CStr::from_ptr(err).to_str().unwrap().contains("UTF-8"));
        tl_free(err);
    }
}

#[test]
fn persists_to_data_dir() {
    unsafe {
        let dir = std::env::temp_dir().join(format!("talash-ffi-test-{}-data", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let c = CString::new(dir.to_str().unwrap()).unwrap();
        let q = json!({"op": "aggregate", "filter": {"project": "p"}});

        let l = tl_open(c.as_ptr(), ptr::null_mut());
        assert!(!l.is_null());
        let end = json!({"type": "end", "run_id": 1, "trace_id": 1, "project": "p", "ts": 30,
            "status": "success", "tokens": 9});
        assert_eq!(req(l, &json!({"op": "ingest", "events": [start(1, 10), end]}))["ok"], true);
        assert_eq!(req(l, &q)["result"]["count"], 1);
        tl_close(l); // flushes: the finished trace is sealed to disk

        let l = tl_open(c.as_ptr(), ptr::null_mut());
        assert_eq!(req(l, &q)["result"], json!({"count": 1, "tokens": 9, "cost_nanos": 0}));
        tl_close(l);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn panics_become_error_responses() {
    let r: J = serde_json::from_str(&guarded(|| panic!("boom"))).unwrap();
    assert_eq!(r["ok"], false);
    assert!(r["error"].as_str().unwrap().contains("boom"));
    let r: J = serde_json::from_str(&guarded(|| panic!("{}", String::from("formatted")))).unwrap();
    assert!(r["error"].as_str().unwrap().contains("formatted"));
}
