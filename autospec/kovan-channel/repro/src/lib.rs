//! The reproductions are in `tests/`; this crate has no code of its own but these two doc
//! tests, of CH-10: `select!` brings `Arc`, `Signal`, `fence` and the `Ordering` of the
//! atomics into the scope of the caller's arms, where a name the caller imported then means
//! something else. This is refused by the compiler:
//!
//! ```
//! use kovan_channel::{select, unbounded};
//! use std::cmp::Ordering;
//!
//! let (tx, rx) = unbounded::<u32>();
//! tx.send(1);
//! let less = select! {
//!     v = rx => v.cmp(&2) == Ordering::Less,
//! };
//! assert!(less);
//! ```
//!
//! Control: the same with the full path.
//!
//! ```
//! use kovan_channel::{select, unbounded};
//!
//! let (tx, rx) = unbounded::<u32>();
//! tx.send(1);
//! let less = select! {
//!     v = rx => v.cmp(&2) == std::cmp::Ordering::Less,
//! };
//! assert!(less);
//! ```
