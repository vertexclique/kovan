//! The crate's own atomics: `core`'s, or shuttle's under the `shuttle` feature, so that a
//! shuttle test schedules a thread at each of their loads and stores.

#[cfg(not(feature = "shuttle"))]
pub(crate) use core::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64};
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::{AtomicPtr, AtomicU32, AtomicU64};
