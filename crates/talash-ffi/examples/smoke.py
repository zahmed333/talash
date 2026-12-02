"""Smoke test for the talash C ABI through ctypes.

Build first:  cargo build --release -p talash-ffi
Run:          python crates/talash-ffi/examples/smoke.py [path/to/talash_ffi.dll]
"""
import ctypes
import json
import os
import sys

root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
names = {"win32": "talash_ffi.dll", "darwin": "libtalash_ffi.dylib"}
default = os.path.join(root, "target", "release", names.get(sys.platform, "libtalash_ffi.so"))
lib = ctypes.CDLL(sys.argv[1] if len(sys.argv) > 1 else default)

lib.tl_open.restype = ctypes.c_void_p
lib.tl_open.argtypes = [ctypes.c_char_p, ctypes.POINTER(ctypes.c_void_p)]
# c_void_p (not c_char_p) so we keep the pointer and can free it.
lib.tl_request.restype = ctypes.c_void_p
lib.tl_request.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_size_t]
lib.tl_free.argtypes = [ctypes.c_void_p]
lib.tl_close.argtypes = [ctypes.c_void_p]

err = ctypes.c_void_p()
lake = lib.tl_open(None, ctypes.byref(err))
assert lake and not err.value, "tl_open failed"


def request(obj):
    data = json.dumps(obj).encode()
    p = lib.tl_request(lake, data, len(data))
    try:
        return json.loads(ctypes.string_at(p).decode())
    finally:
        lib.tl_free(p)


def ok(obj):
    r = request(obj)
    assert r["ok"], r
    return r["result"]


P = "demo"
events = [
    {"type": "start", "run_id": "1", "trace_id": "a1", "project": P, "ts": 1_000_000, "kind": "llm",
     "name": "chat", "attrs": {"model": "sonnet", "temp": 0.2}, "tags": ["vip"], "thread_id": "77",
     "inputs": ["what is the capital of france"]},
    {"type": "start", "run_id": "2", "trace_id": "a1", "parent_id": "1", "project": P, "ts": 1_100_000,
     "kind": "tool", "name": "lookup", "attrs": {"model": "none"}},
    {"type": "end", "run_id": "2", "trace_id": "a1", "project": P, "ts": 1_200_000, "status": "success"},
    {"type": "end", "run_id": "1", "trace_id": "a1", "project": P, "ts": 1_500_000, "status": "error",
     "tokens": 123, "cost_nanos": 4560, "outputs": ["paris"]},
    {"type": "feedback", "trace_id": "a1", "project": P, "ts": 2_000_000, "key": "thumbs", "score": 0.0},
]
assert ok({"op": "ingest", "events": events})["ingested"] == len(events)

agg = ok({"op": "aggregate", "filter": {"project": P, "eq": {"status": "error"}, "tags": ["vip"]}})
assert agg == {"count": 1, "tokens": 123, "cost_nanos": 4560}, agg

top = ok({"op": "top_runs", "filter": {"project": P}, "k": 10})
assert [r["run_id"][-1] for r in top] == ["2", "1"], top

assert ok({"op": "search", "project": P, "term": "France"}) == ["0" * 30 + "77"]
fb = ok({"op": "feedback", "project": P, "key": "thumbs", "max_score": 0.5, "k": 5})
assert fb == [{"trace_id": "0" * 30 + "a1", "status": "error"}], fb

run = ok({"op": "scan", "filter": {"project": P, "eq": {"model": "sonnet"}}, "payloads": True})[0]
assert run["name"] == "chat" and run["tags"] == ["vip"] and run["attrs"]["temp"] == 0.2, run
assert run["inputs"] == ["what is the capital of france"] and run["outputs"] == ["paris"], run

bad = request({"op": "no_such_op"})
assert bad["ok"] is False and "unknown op" in bad["error"], bad

print("aggregate:", agg)
print("top_runs :", [r["run_id"][-2:] for r in top])
print("scan     :", {k: run[k] for k in ("name", "status", "tokens", "tags", "attrs")})
lib.tl_close(lake)
print("OK")
