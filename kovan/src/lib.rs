#![doc(
    html_logo_url = "https://raw.githubusercontent.com/vertexclique/kovan/master/art/kovan-square.svg"
)]
//! Kovan: High-performance **wait-free** memory reclamation for wait-free
//! data structures. Bounded memory usage, predictable latency.
//!
//! Kovan implements a asynchronous safe memory reclamation (SMR) algorithm.
//!
//! # Progress Guarantees (precise)
//!
//! Every core operation completes in a bounded number of its own steps,
//! whatever other threads do, including threads stopped for good at any
//! point of theirs: no step waits for another thread, and no loop retries
//! because another thread got in first more often than the bound below
//! allows. T is the number of thread IDs handed out (at most 65,536); a
//! step is one atomic instruction, as it is on x86_64 and on aarch64 with
//! LSE (an LL/SC read-modify-write is the hardware's own retry loop; on
//! targets whose 128-bit atomics are emulated with a lock, reclamation is
//! not lock-free at all, see Supported Platforms in README.md).
//!
//! - **Protected loads (`Atomic::load`, `Atom::load`): wait-free.** The
//!   common case is one pointer load plus one epoch compare. If the global
//!   epoch keeps advancing, the load re-publishes at most 15 times; then it
//!   escalates to an *unconditional reservation* (the slot becomes
//!   eligible for every batch) and completes with one final load.
//! - **`pin()`: wait-free.** A nested pin is a counter update. An outermost
//!   pin enters the thread's reservation: one exchange of its slot's list
//!   word (what a retire exchanged in since the slot was left is taken and
//!   walked), one publication of the current epoch, and at most 15 more
//!   attempts if the epoch moved, then a slow path whose loop passes once
//!   more only for an epoch advance made by a thread that had not yet seen
//!   its help request: every advance helps the pending requests first, and
//!   a helper completes the request.
//!   A thread's first pin also claims a thread ID: one pass over the
//!   released IDs, no lock.
//! - **`retire()`, `retire_reclaimable()`: wait-free.** O(1) per call; every 64th submits the
//!   batch (one pass over the slots, one insert per eligible slot); the
//!   first, every 128th after and every one that placed a batch help the
//!   pending slow-path requests (O(T) each) and advance the epoch.
//! - **`Guard` drop: wait-free.** A nested drop is a counter update. The
//!   outermost drop leaves the reservation: one exchange of the slot's
//!   list word to the inactive marker, one walk of the list it took (one
//!   entry per batch submitted while the section ran), then the frees of
//!   the batches that walk released, whose destructors are the thread's
//!   own work.
//! - **`flush()` and thread exit: wait-free**, a fixed sequence of the
//!   steps above: the thread's partial batch is placed (padded with
//!   fillers, one per eligible slot beyond its nodes, so it is always
//!   placed), the epoch advanced, the released batches freed; repeated
//!   only for what those frees' destructors retired. A thread that never
//!   pinned claims a thread ID first, as a first pin does, while its batch
//!   holds values it retired.
//!
//! With every thread ID in use, a `pin()` on a thread that has none panics
//! and leaves the thread as it was. A retire, a flush and a thread's exit
//! then work without an ID: they place what the thread retired and leave the
//! epoch where it is, since an advance helps the pending slow paths first,
//! in slots only a thread with an ID has. What such a thread retires while
//! another thread's section stays open is held until that section ends.
//!
//! Every walk of a slot list takes the list with one exchange first, so it
//! is as long as the list was at that instant: one entry per batch
//! submitted while the slot was eligible, since its previous walk. What
//! other threads insert meanwhile starts a new list, and an insert still
//! linking its entry ends the walk there (the inserter walks the rest), so
//! no walk grows while it runs. A slot is eligible only while its thread
//! holds a guard, so a walk is as long as what was retired during one
//! critical section, never as long as an idle period.
//!
//! The destructors of retired values run inside these operations (the
//! batches a walk frees); each kovan call a destructor makes is an
//! operation of its own, with the same bounds.
//!
//! `Atom::rcu` re-applies its closure on contention, as read-copy-update
//! requires, so it is lock-free: an attempt fails only after another thread's
//! write. `Atom::compare_and_swap` makes one attempt. The kovan primitives
//! they compose (load, store, retire) are individually wait-free.
//!
//! # Key Properties
//!
//! - **Near-zero read overhead**: the hot read path is a single atomic
//!   pointer load plus an epoch check against a thread-local cache.
//! - **Bounded Memory**: Retired nodes are reclaimed in batches. A batch a
//!   retire cannot place is accumulated, never dropped, and a flush or an
//!   exit places its batch padded, so it is never kept. A reader stalled
//!   inside a critical section only delays batches containing nodes born
//!   before its pinned epoch; younger garbage remains reclaimable. (A
//!   reader stalled *inside* an escalated critical section defers all
//!   younger batches until it resumes: escalation windows are bounded by
//!   the critical section that triggered them.) A thread with no live
//!   guard delays nothing.
//! - **`no_std` Compatible**: Uses only `alloc`. No standard library required.
//!
//! # Architecture
//!
//! - **Per-thread epoch slots**: Each thread maintains a slot recording its
//!   current epoch. Slots are protected by 128-bit DCAS (double compare-and-swap).
//! - **Batch retirement**: Retired nodes are accumulated in thread-local
//!   batches (at least 64; batches grow under high thread counts so each
//!   eligible slot can receive a node) and distributed across active slots
//!   via `try_retire`.
//! - **Wait-free helping**: Threads in the slow path publish their state so
//!   other threads can help them complete, ensuring system-wide progress.
//!
//! # Quiescence
//!
//! A thread's reservation is active exactly while the thread holds a
//! `Guard`: the outermost `pin()` enters its slot, and the drop of that
//! guard leaves it, traversing what retirers put in the slot meanwhile and
//! freeing the batches that released. A thread with no live guard is
//! counted by no batch, so an idle thread, a parked pool thread or a task
//! runtime that pins per turn holds no retired value back, however long it
//! stays away and whatever it loaded before. Nothing has to be flushed
//! before idling; [`flush`] submits what the calling thread itself retired
//! and has not submitted yet (its partial batch).
//!
//! # Recycling node memory (the `recycle` feature)
//!
//! A structure that publishes nodes allocates each one with [`alloc_node`]
//! and lets it go with [`retire_node`], [`drop_node`] or [`free_node`]
//! (every structure of the kovan crates does). Without the `recycle` feature,
//! off by default, these are `Box` allocations, frees and [`retire`]. With
//! it, the memory of a node of up to 1 KiB, aligned to at most 16 bytes, goes
//! back to a per-thread magazine cache of its size class when the node is
//! freed, and the next node of that size takes it from there: a thread that
//! frees about as much as it allocates makes no call into the global
//! allocator, and threads that only allocate or only free trade full and
//! empty magazines through a bounded lock-free depot per class. The
//! magazines hold at most 64 blocks per class per thread and 512 per class in
//! the depot. Under them, blocks are carved from 8 KiB chunks taken from the
//! global allocator one at a time, so even a run of allocations the magazines
//! cannot serve costs one allocator call per chunk, and a chunk goes back to
//! the global allocator once all its blocks are free (a chunk with one
//! long-lived node keeps its 8 KiB). A thread's magazines go back to the depot
//! when it exits, and its chunks are freed by whichever thread gives back each
//! one's last block.
//!
//! Whether the cache is faster depends on the global allocator it replaces.
//! Against glibc's, node churn takes a quarter to a half fewer instructions;
//! against mimalloc, whose fast path is shorter than the cache's, it takes 3 to
//! 11% more. Measure with the program's own allocator before turning it on.
//!
//! Turn it on in the application, never in a library: Cargo enables a feature
//! for every crate of the build at once, so a library that turns it on turns it
//! on for every kovan structure of the programs that depend on it, theirs too.
//!
//! # Without `std`
//!
//! kovan builds for targets that have no standard library: turn its default
//! features off and its `no-std` feature on
//! (`default-features = false, features = ["no-std"]`). It then needs an
//! allocator (`alloc`) and atomics that compare and swap at pointer width,
//! and nothing else of the target. `std` wins: with the default features off
//! and no `no-std`, or with `std` turned on by any crate of the program,
//! kovan is built with the standard library.
//!
//! What `std` gives kovan is a place for each thread's state and the moment
//! a thread ends. Without it the program gives both:
//!
//! - one [`Local`] a thread, named once with [`local!`], or the
//!   `single-thread` feature for a program that has one thread and then
//!   needs no line at all;
//! - a call of [`Local::exit`] before a thread ends.
//!
//! ```
//! // One state for each task of the kernel, found by the task's number.
//! static TASKS: [kovan::Local; 8] = [const { kovan::Local::new() }; 8];
//! # fn task_number() -> usize { 0 }
//! # fn task_yield() {}
//!
//! // SAFETY: a task keeps its number for its whole life, and no two tasks
//! // share one.
//! kovan::local!(unsafe &TASKS[task_number()], yield: task_yield);
//!
//! fn task_main() {
//!     let cell = kovan::Atom::new(1_u32);
//!     assert_eq!(*cell.load(), 1);
//!     // Before the task ends:
//!     kovan::Local::exit();
//! }
//! # task_main();
//! ```
//!
//! With `std` the same lines build and name nothing, so a library can be
//! written once for both. Every other item works as it does with `std`, with
//! these differences:
//!
//! - A destructor that panics while kovan frees its value ends the program.
//!   With `std` the panic is caught there and the other values are freed.
//! - kovan reaches the thread's state through the expression of [`local!`]
//!   at each call, which is a function call unless the program is linked
//!   with link-time optimization. With `single-thread` it is one address.
//! - The `recycle` feature is not available.
//! - On a target without 64-bit atomics (most 32-bit microcontrollers)
//!   [`AtomicU64`], [`AtomicI64`] and the 128-bit words come from
//!   `portable-atomic`, which takes a lock for each operation: nothing is
//!   lock-free there. Where tasks of different priority share one core, the
//!   program turns on the feature of `portable-atomic` that fits it
//!   (`critical-section` or `unsafe-assume-single-core`), or a task that
//!   interrupts the holder of that lock waits for it for good.
//!
//! # Example
//!
//! ```rust
//! use kovan::Atom;
//!
//! // High-level API: safe, zero-overhead reads
//! let config = Atom::new(vec![1, 2, 3]);
//! let guard = config.load();
//! assert_eq!(guard.len(), 3);
//! ```

#![warn(missing_docs)]
#![cfg_attr(all(feature = "no-std", not(feature = "std"), not(test)), no_std)]
#![cfg_attr(
    all(feature = "nightly", any(feature = "std", not(feature = "no-std"))),
    feature(thread_local)
)]

// The DCAS slot protocol stores (pointer, seqno) pairs in the two 64-bit
// halves of a 128-bit word. On a 32-bit target the pointer half is merely
// zero-extended and the refcount bias is taken from `usize::BITS`, so the
// protocol itself is width-agnostic. What differs is how the 128-bit atomic
// is realised:
//
// - x86_64 / aarch64 / s390x use the `native` WordPair, which mixes sub-word
//   AtomicU64 accesses with a 128-bit compare-exchange over the same 16
//   bytes. That is only coherent with genuine hardware DCAS, which
//   `ASMRState::boxed` asserts via `AtomicU128::is_lock_free()`.
// - Every other target (wasm32, i686, ...) uses the `fallback` WordPair,
//   which routes *all* access through a single AtomicU128 and so stays
//   coherent even when `portable-atomic` emulates that atomic with a lock.
//
// The trade on those targets is that reclamation is no longer lock-free, and
// therefore no longer wait-free. The data structures remain correct; they
// lose the progress guarantee. See the platform-support table in README.md.

extern crate alloc;
// The std-free tests keep their threads' state in thread-locals of `std`
// (`tests/support/local.rs`), which names this crate as a program does.
#[cfg(test)]
extern crate self as kovan;

mod atom;
mod atomic;
mod cache_padded;
mod guard;
mod node;
mod reclaim;
#[cfg(feature = "recycle")]
mod recycle;
mod retired;
mod slot;
#[cfg(test)]
mod stall;
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../tests/support/local.rs"]
mod test_local;

pub use atom::{Atom, AtomGuard, AtomMap, AtomMapGuard, AtomOption, Removed};
pub use atomic::{Atomic, Shared};
pub use atomic::{AtomicI64, AtomicU64};
pub use cache_padded::CachePadded;
pub use guard::{Guard, Local, flush, flush_pending, pin, yield_now};
pub use reclaim::Reclaimable;
pub use retired::RetiredNode;

// Re-export retire from guard (it's the public API)
pub use guard::{retire, retire_reclaimable};
pub use node::{NodeBox, alloc_node, alloc_node_uninit, drop_node, free_node, retire_node};

// Re-export for convenience
pub use core::sync::atomic::Ordering;
