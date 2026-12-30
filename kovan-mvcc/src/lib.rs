#![doc(
    html_logo_url = "https://raw.githubusercontent.com/vertexclique/kovan/master/art/kovan-square.svg"
)]
//! # Kovan MVCC
//!
//! `kovan-mvcc` is a Multi-Version Concurrency Control (MVCC) implementation based on the Percolator model,
//! built on top of the `kovan` memory reclamation system.
//!
//! It provides snapshot isolation (`begin_with_isolation(IsolationLevel::RepeatableRead)`), serializable
//! snapshot isolation (`IsolationLevel::Serializable`) and read committed (`begin()`, the default), and supports
//! distributed transactions (conceptually, though currently local).
//!
//! ## How it works
//!
//! A `Storage` holds each key's lock and its versions. No call of the crate takes a blocking lock, and a
//! commit waits for no other transaction.
//!
//! - **Writes**: Buffered locally and applied atomically at commit time using a 2-Phase Commit (2PC) protocol (Prewrite, Commit).
//! - **Reads**: performed at a specific timestamp (snapshot), ignoring data committed after the start timestamp. A
//!   read that meets the lock of a transaction that is committing at or below that timestamp waits as the
//!   backoff strategy says, and answers `Err(MvccError::LockConflict)` when it gives up. Any other lock does
//!   not hold it up.
//! - **GC**: `Storage::gc_writes` and `Storage::gc_data` collect versions below `KovanMVCC::gc_watermark()`.
//!
//! ## Example
//!
//! ```rust
//! use kovan_mvcc::KovanMVCC;
//!
//! let db = KovanMVCC::new();
//!
//! // 1. Write a value
//! let mut txn = db.begin();
//! txn.write("key1", b"value1".to_vec()).unwrap();
//! txn.commit().unwrap();
//!
//! // 2. Read the value
//! let txn = db.begin();
//! let val = txn.read("key1").unwrap().expect("Should find key");
//! assert_eq!(val, b"value1");
//! ```
//!
//! # Without `std`
//!
//! With `default-features = false, features = ["no-std"]` the crate is `no_std` and needs
//! `alloc`; `std` is on by default, and wins if both are on. The program gives each thread's
//! state as kovan's crate docs say. Two things differ from the build with `std`:
//!
//! - [`DefaultBackoff`] spins and runs [`kovan::yield_now`] where it sleeps with `std`.
//! - A transaction's ID ([`Txn::txn_id`]) is not a random UUID: its high 64 bits are one
//!   timestamp that the database takes from its oracle at its first `begin`, its low 64 bits
//!   count the database's transactions. Such IDs are unique wherever the oracle's timestamps
//!   are, which a storage needs already. They can be guessed, which nothing in the crate
//!   relies on.
//!
//! A panic inside `commit` that unwinds leaves the transaction's keys usable in both builds.
//! A second panic while that first one unwinds ends the program without `std`, where there is
//! nothing to catch it with.

#![cfg_attr(all(feature = "no-std", not(feature = "std"), not(test)), no_std)]

extern crate alloc;

pub mod backoff;
pub mod error;
mod lock_table;
pub mod percolator;
pub mod storage;
mod sync;
mod timestamp_oracle;
mod versions;

// The unit tests of a build without `std` keep their threads' state in
// thread-locals of `std`, which the test program has.
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod test_local;

// Export KovanMVCC and Txn directly from percolator
pub use crate::backoff::{BackoffAction, BackoffStrategy, DefaultBackoff};
pub use crate::error::MvccError;
pub use crate::lock_table::{LockInfo, LockTable, LockType};
pub use crate::percolator::{
    ActiveTxnRegistry, InflightWriteRegistry, IsolationLevel, KovanMVCC, Txn,
};
pub use crate::storage::{InMemoryStorage, Storage, Value, WriteInfo, WriteKind};
pub use crate::timestamp_oracle::{LocalTimestampOracle, MockTimestampOracle, TimestampOracle};
