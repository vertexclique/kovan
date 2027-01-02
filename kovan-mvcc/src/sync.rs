//! The crate's own atomics: `core`'s, or shuttle's under the `shuttle` feature, so that a
//! shuttle test schedules a thread at each of their loads and stores. The 64-bit one is
//! kovan's, which is `core`'s wherever the target has one.

#[cfg(not(feature = "shuttle"))]
pub(crate) use core::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32};
#[cfg(not(feature = "shuttle"))]
pub(crate) use kovan::AtomicU64;
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64};
