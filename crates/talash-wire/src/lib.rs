//! JSON wire format for talash: events, filters, requests and responses,
//! plus [`handle`], the one function the CLI and the C ABI are thin shells over.
//!
//! Ids are written as 32-character lowercase hex. When reading, a hex string
//! (1-32 digits, dashes ignored so UUIDs work) or a non-negative JSON integer
//! (up to `u64::MAX`) is accepted; `null` or absent means "none" (0).
//! Nothing here panics on bad input; every failure is an `Err(String)` that
//! [`handle`] turns into `{"ok":false,"error":...}`.

mod event;
mod request;

pub use event::{
    event_to_json, filter_to_json, id_to_hex, parse_event, parse_event_str, parse_filter, parse_id,
    value_to_json,
};
pub use request::{execute, execute_read, handle, parse_request, Request, DEFAULT_SCAN_LIMIT};

#[cfg(test)]
mod tests;

/// Wire errors are plain strings: they go straight to the client.
pub type WireResult<T> = std::result::Result<T, String>;
