#![doc(
    html_logo_url = "https://raw.githubusercontent.com/vertexclique/kovan/master/art/kovan-square.svg"
)]
//! Multi-producer multi-consumer channels using Kovan for memory reclamation.
//!
//! This crate provides high-performance, lock-free channel implementations built on top of the
//! [Kovan](https://github.com/vertexclique/kovan) memory reclamation system. It offers both
//! unbounded and bounded channels, along with a powerful `select!` macro for concurrent operations.
//!
//! # Key Features
//!
//! - **Multi-producer Multi-consumer (MPMC)**: All channels support multiple concurrent senders and receivers.
//! - **Lock-Free Operations**: Core operations are lock-free, ensuring system-wide progress.
//! - **Blocking Support**: Channels support blocking `send` (when full) and `recv` (when empty) operations.
//! - **Select Macro**: A `select!` macro for waiting on multiple channel operations, including a `default` case.
//! - **Special Channels**: Includes `after`, `tick`, and `never` channels for timing and control flow.
//! - **Kovan Integration**: Uses Kovan's safe memory reclamation to manage channel nodes without garbage collection.
//!
//! # Channel Flavors
//!
//! - [`unbounded()`]: A channel with infinite capacity. It never blocks on send, but can block on receive.
//! - [`bounded()`]: A channel with fixed capacity. It blocks on send when full and on receive when empty.
//!
//! # Example
//!
//! ```rust
//! use kovan_channel::unbounded;
//!
//! let (s, r) = unbounded::<i32>();
//! s.send(10);
//! assert_eq!(r.try_recv(), Some(10));
//! ```
//!
//! # Platform support
//!
//! Blocking APIs (`bounded::Sender::send`, `recv`/`recv_deadline` on both
//! flavors, `select!` without a `default` arm, `after`, `tick`) are
//! native-only and gated out on `wasm32-*` targets, where parking a thread
//! is unsupported (`wasm32-unknown-unknown`/`wasm32-wasip1` panic on
//! `thread::park`/`thread::sleep`/`Instant::now`/`SystemTime::now`, and both
//! are single-threaded so a park could never be woken anyway). See
//! [`signal::Signal`] for a blocking-`select!` example. wasm builds keep the
//! non-blocking surface: `try_recv`, `send_async`/`recv_async`,
//! `unbounded::Sender::send`, `select!` with a `default` arm, and `never`.
//!
//! # Without `std`
//!
//! With `default-features = false, features = ["no-std"]` the crate is
//! `no_std` (it needs `alloc`); `std` is on by default, and wins if both are
//! on. Every item is there. The program supplies kovan's
//! [`local!`](kovan::local) line, and one [`clock!`] line if it uses
//! `after`, `tick` or [`Instant::now`].
//!
//! There is no thread to park or to put to sleep: a blocking call looks,
//! runs [`kovan::yield_now`] and looks again. Where tasks of different
//! priority share one core, name a function after `yield:` in the `local!`
//! line that lets the lower one run. A blocking call is not for an interrupt
//! handler: one that waits for the code it interrupted waits for good. A task
//! that needs an exact wakeup awaits `recv_async` or `send_async` with a
//! waker of its own.
//!
//! # Drops and thread IDs
//!
//! kovan hands out 65,536 thread IDs, and a thread takes one the first time
//! it enters a critical section. With every one in use, on a thread that
//! holds none, these drops panic, as any operation that enters a critical
//! section does: the last receiver of an unbounded channel while a sender
//! lives, and of a bounded channel that holds values while a sender lives;
//! the last sender, or the last receiver of a bounded channel, while a
//! thread or task is registered to wait; and a send or receive future
//! dropped while it is registered to wait. A channel whose last handle goes
//! with no waiter registered is dropped without a thread ID.
//!
//! # Safety
//!
//! This crate uses `unsafe` code internally for performance and to interface with the Kovan memory
//! reclamation system. However, it exposes a safe API. Memory safety is guaranteed by Kovan's
//! epoch-based reclamation, ensuring that nodes are only freed when no threads are accessing them.

#![cfg_attr(all(feature = "no-std", not(feature = "std"), not(test)), no_std)]
#![warn(missing_docs)]

extern crate alloc;
// The std-free tests keep their threads' state and their clock in the standard
// library (`tests/support`), which names these crates as a program does.
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
extern crate self as kovan_channel;
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../tests/support/clock.rs"]
mod test_clock;
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod test_local;

/// Destructors that go on past a panic.
mod drops;
/// Channel flavors (unbounded, bounded, special).
pub mod flavors;
/// Select macro implementation.
pub mod select;
/// Signal mechanism for thread synchronization.
pub mod signal;
/// What a waiting thread runs, under the names of `std::thread`.
mod thread;
/// `Instant` and `clock!`.
mod time;
/// Lock-free registration queues for parked senders/receivers.
mod waitlist;

/// What the expansion of [`select!`] names, by full paths: it then works in a
/// caller without `std`, and these names neither hide nor are hidden by the
/// caller's.
#[doc(hidden)]
pub mod __private {
    pub use alloc::sync::Arc;
    pub use core::sync::atomic::{Ordering, fence};
}

pub use time::Instant;

#[cfg(not(target_arch = "wasm32"))]
pub use flavors::RecvDeadline;
pub use flavors::bounded;
pub use flavors::unbounded;

/// Creates a channel of unbounded capacity.
///
/// This channel has a growable buffer that can hold any number of messages.
pub fn unbounded<T: 'static>() -> (unbounded::Sender<T>, unbounded::Receiver<T>) {
    unbounded::channel()
}

/// Creates a channel of bounded capacity.
///
/// This channel has a buffer of fixed capacity. A capacity of 0 makes a
/// rendezvous channel: a send waits until a receiver has taken its value.
pub fn bounded<T: 'static>(cap: usize) -> (bounded::Sender<T>, bounded::Receiver<T>) {
    bounded::channel(cap)
}

#[cfg(not(target_arch = "wasm32"))]
pub use flavors::after::after;
#[cfg(not(target_arch = "wasm32"))]
pub use flavors::clock::{Timer, set_timer};
pub use flavors::never::never;
#[cfg(not(target_arch = "wasm32"))]
pub use flavors::tick::tick;
