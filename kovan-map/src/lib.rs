#![doc(
    html_logo_url = "https://raw.githubusercontent.com/vertexclique/kovan/master/art/kovan-square.svg"
)]
//! Two concurrent hash maps built on kovan's memory reclamation.
//!
//! - [`HashMap`]: separate chaining. [`HashMap::new`] starts with 524,288 buckets (about 4 MiB,
//!   so a large map rarely resizes and a lookup is often one pointer); [`HashMap::with_capacity`]
//!   starts with as many as asked. It grows when its load passes 3/4 and shrinks below 1/4, never
//!   under its initial capacity.
//! - [`HopscotchMap`]: open addressing in hopscotch neighborhoods. It starts at 64 slots and
//!   grows and shrinks with its contents.
//!
//! Reads never wait: a lookup reads the current table under a kovan guard while writers and a
//! resize run. Writers (inserts, removals, the conditional writes, `clear`) take no lock and race
//! each other by compare-and-swap; a writer that meets a resize in flight waits for it to finish,
//! and a hopscotch writer waits for the thread that holds its key's neighborhood. Hashing is
//! FoldHash (`foldhash::fast::FixedState`) unless a hasher is given.
//!
//! # Keys and values
//!
//! Keys are `Hash + Eq + Clone` and values `Clone` (a read hands out a clone), both
//! [`MaybeSend`] and `'static`: a replaced or removed entry is freed by kovan once no reader can
//! reach it, on whichever thread frees it, so its destructor may run on another thread. Wherever
//! threads can share memory that means `Send`; on wasm32 without the `atomics` feature, which has
//! one thread, it asks nothing.
//!
//! ```compile_fail
//! // `Rc` is not `Send`: where threads share memory, a map of them does not compile.
//! let map = kovan_map::HashMap::with_capacity(8);
//! map.insert(1, std::rc::Rc::new(1));
//! ```
//!
//! # Without `std`
//!
//! With `default-features = false, features = ["no-std"]` the crate needs an allocator and no
//! standard library (`std` is on by default, and wins if both are on); the program names each thread's state with `kovan::local!` (see kovan's crate docs). Both maps,
//! `new` and `with_capacity` included, are there, with the same hashing. A thread that waits for
//! another calls [`kovan::yield_now`].
//!
//! # Example
//!
//! ```rust
//! use kovan_map::HashMap;
//! use std::sync::Arc;
//! use std::thread;
//!
//! // Create a shared hash map
//! let map = Arc::new(HashMap::new());
//!
//! // Spawn multiple threads for concurrent inserts
//! let mut handles = vec![];
//! for thread_id in 0..4 {
//!     let map = Arc::clone(&map);
//!     let handle = thread::spawn(move || {
//!         for i in 0..1000 {
//!             let key = thread_id * 1000 + i;
//!             map.insert(key, key * 2);
//!         }
//!     });
//!     handles.push(handle);
//! }
//!
//! // Wait for all threads to complete
//! for handle in handles {
//!     handle.join().unwrap();
//! }
//!
//! // Read values from any thread
//! assert_eq!(map.get(&0), Some(0));
//! assert_eq!(map.get(&1000), Some(2000));
//!
//! // Remove values
//! assert_eq!(map.remove(&0), Some(0));
//! assert_eq!(map.remove(&0), None);
//! ```
//!
//! # Safety
//!
//! The implementation uses `unsafe` code internally for performance but provides a safe API.
//! Memory safety is guaranteed through the Kovan memory reclamation system, which ensures
//! nodes are only deallocated when no threads are accessing them.

#![warn(missing_docs)]
#![no_std]

#[cfg(any(feature = "std", not(feature = "no-std"), test))]
extern crate std;

mod hashmap;
mod hopscotch;
mod maybe_send;
mod sync;
#[cfg(test)]
mod test_support;
// The std-free unit tests keep their threads' state in thread-locals of `std`, as kovan's do.
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod test_local;

/// Drops every item `iter` has left and then runs `then`: also when an item's destructor
/// panics, after which the items past it are dropped first.
#[inline]
pub(crate) fn drain_then<I: Iterator>(iter: &mut I, then: fn(&mut I)) {
    struct Rest<'a, I: Iterator>(&'a mut I, fn(&mut I));
    impl<I: Iterator> Drop for Rest<'_, I> {
        fn drop(&mut self) {
            while self.0.next().is_some() {}
            (self.1)(self.0);
        }
    }
    let rest = Rest(&mut *iter, then);
    while rest.0.next().is_some() {}
    core::mem::forget(rest);
    then(iter);
}

pub use hashmap::*;

/// The buckets of a table asked for `capacity`: `capacity` rounded up to a
/// power of two, at least `least`. Both maps size every table here.
///
/// # Panics
///
/// When no power of two holds `capacity`. An unchecked rounding wraps to 0
/// there, and the least capacity would take the place of the one asked for.
fn buckets_for(capacity: usize, least: usize) -> usize {
    match capacity.checked_next_power_of_two() {
        Some(buckets) => buckets.max(least),
        None => too_large(capacity),
    }
}

#[cold]
#[inline(never)]
fn too_large(capacity: usize) -> ! {
    panic!("a capacity of {capacity} buckets is too large: no power of two holds it")
}

/// A resize a write asks for once it let its guard go: of the table of `from` buckets, the one
/// the write was made in, to `to` buckets. A request is given up when another resize replaced
/// that table first: its `to` was worked out for a table the map no longer has, and a write that
/// finds the new table too full or too empty asks again.
#[derive(Clone, Copy)]
struct Resize {
    from: usize,
    to: usize,
}

impl Resize {
    /// To twice the buckets of a table of `from`.
    #[inline(always)]
    fn grow(from: usize) -> Self {
        Self { from, to: from * 2 }
    }

    /// To half the buckets of a table of `from`.
    #[inline(always)]
    fn shrink(from: usize) -> Self {
        Self { from, to: from / 2 }
    }
}
pub use hopscotch::*;
pub use maybe_send::MaybeSend;
