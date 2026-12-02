//! C ABI for talash. Everything is JSON in, JSON out; see `include/talash.h`
//! and `talash-wire` for the request and response shapes.
//!
//! Thread safety: a `tl_lake` handle must not be used from two threads at the
//! same time (calls may come from different threads one after another).
//! Distinct handles are independent. `tl_free` may be called from any thread.
//!
//! Every entry point catches panics. A request that panics returns an error
//! response; the lake may then be inconsistent and should be closed.

use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use talash_core::{Config, Lake};
use talash_types::{BlobStore, FsStore, MemStore, TraceEngine};

// switch to talash_text::Store when available
type Text = talash_text::Store;

/// Opaque to C.
#[allow(non_camel_case_types)]
pub struct tl_lake {
    lake: Lake<Text>,
}

/// A heap C string for the caller, who frees it with `tl_free`. Interior NULs
/// cannot occur in JSON text from serde_json (it escapes them) but are
/// replaced rather than trusted.
fn c_string(s: String) -> *mut c_char {
    match CString::new(s) {
        Ok(c) => c.into_raw(),
        Err(e) => CString::new(e.into_vec().into_iter().filter(|&b| b != 0).collect::<Vec<u8>>())
            .map_or(std::ptr::null_mut(), CString::into_raw),
    }
}

fn error_response(msg: &str) -> String {
    json!({"ok": false, "error": msg}).to_string()
}

fn panic_message(p: Box<dyn std::any::Any + Send>) -> String {
    let m = p
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".into());
    format!("internal error: {m}")
}

fn open_lake(data_dir: Option<&str>) -> Result<Lake<Text>, String> {
    let store: Arc<dyn BlobStore> = match data_dir {
        Some(d) => Arc::new(FsStore::new(Path::new(d)).map_err(|e| format!("{d}: {e}"))?),
        None => Arc::new(MemStore::new()),
    };
    Lake::open(store, Config::default()).map_err(|e| e.to_string())
}

/// Open a lake. `data_dir` NULL means in memory. On failure returns NULL and,
/// if `err_out` is not NULL, stores a message there (free it with `tl_free`).
///
/// # Safety
/// `data_dir` must be NULL or a valid NUL-terminated string; `err_out` must be
/// NULL or point to writable storage for one pointer.
#[no_mangle]
pub unsafe extern "C" fn tl_open(data_dir: *const c_char, err_out: *mut *mut c_char) -> *mut tl_lake {
    let r = catch_unwind(AssertUnwindSafe(|| -> Result<*mut tl_lake, String> {
        let dir = if data_dir.is_null() {
            None
        } else {
            Some(CStr::from_ptr(data_dir).to_str().map_err(|_| "data_dir is not valid UTF-8".to_string())?)
        };
        Ok(Box::into_raw(Box::new(tl_lake { lake: open_lake(dir)? })))
    }));
    match r.unwrap_or_else(|p| Err(panic_message(p))) {
        Ok(p) => {
            if !err_out.is_null() {
                *err_out = std::ptr::null_mut();
            }
            p
        }
        Err(e) => {
            if !err_out.is_null() {
                *err_out = c_string(e);
            }
            std::ptr::null_mut()
        }
    }
}

/// Run one JSON request of `len` bytes (not NUL-terminated) and return the JSON
/// response as a NUL-terminated string to release with `tl_free`. Always
/// returns a response, never NULL except when out of memory.
///
/// # Safety
/// `lake` must be NULL or a live handle from `tl_open` that no other thread is
/// using; `request_json` must be NULL or valid for reads of `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn tl_request(lake: *mut tl_lake, request_json: *const c_char, len: usize) -> *mut c_char {
    c_string(guarded(|| {
        if lake.is_null() {
            return error_response("null lake handle");
        }
        if request_json.is_null() {
            return error_response("null request");
        }
        let bytes = std::slice::from_raw_parts(request_json as *const u8, len);
        match std::str::from_utf8(bytes) {
            Ok(s) => talash_wire::handle(&mut (*lake).lake, s),
            Err(_) => error_response("request is not valid UTF-8"),
        }
    }))
}

/// Run `f`, turning a panic into an error response.
fn guarded(f: impl FnOnce() -> String) -> String {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|p| error_response(&panic_message(p)))
}

/// Release a string returned by this library. NULL is ignored.
///
/// # Safety
/// `s` must be NULL or a pointer returned by `tl_open` (error) or `tl_request`
/// that has not been freed yet.
#[no_mangle]
pub unsafe extern "C" fn tl_free(s: *mut c_char) {
    if !s.is_null() {
        drop(CString::from_raw(s));
    }
}

/// Flush and close a lake. NULL is ignored. The handle is invalid afterwards.
///
/// # Safety
/// `lake` must be NULL or a live handle from `tl_open` that no other thread is
/// using, and must not be used again.
#[no_mangle]
pub unsafe extern "C" fn tl_close(lake: *mut tl_lake) {
    if lake.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let mut b = Box::from_raw(lake);
        let _ = b.lake.flush();
    }));
}

#[cfg(test)]
mod tests;
