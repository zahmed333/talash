//! Review 2: `read_list` trusts the stored length of a `ListRef`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use talash_text::Store;
use talash_types::{ListRef, MemStore, TextStore};

struct Largest;

static LARGEST: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Largest {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LARGEST.fetch_max(l.size(), Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LARGEST.fetch_max(new, Ordering::Relaxed);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Largest = Largest;

/// `ListRef`s are stored by the engine (segment columns, and late-end patches
/// in the manifest, which `load_manifest` does not validate). `read_list`
/// resizes its output to `list.len` before walking the path, so a damaged
/// length allocates up to 16 GiB (u32::MAX ids) for a one-node path: an
/// out-of-memory abort rather than an empty result or `Error::Corrupt`.
/// Here the length is kept at 2^28 (1 GiB) so the test fails instead of
/// aborting.
#[test]
fn read_list_allocates_the_stored_length_before_checking_the_path() {
    let mut s = Store::open(Arc::new(MemStore::new()), "p").unwrap();
    let l = s.put_list(&[Arc::from("only message")], 1);
    assert_eq!(l.len, 1);
    let damaged = ListRef { node: l.node, len: 1 << 28 };
    let mut out = Vec::new();
    LARGEST.store(0, Ordering::SeqCst);
    s.read_list(damaged, &mut out);
    let largest = LARGEST.load(Ordering::SeqCst);
    assert!(out.is_empty());
    assert!(largest < 1 << 20, "read_list of a damaged one-node list allocated {largest} bytes");
}
