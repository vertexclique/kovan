//! Where a transaction's ID comes from.
//!
//! An ID is unique among the transactions that share a storage or a registry: equal IDs mean
//! "my own lock" and "my own entry". Nothing compares two IDs in any other way, so an ID
//! need be neither random nor secret.

use crate::sync::AtomicU64;
use crate::timestamp_oracle::TimestampOracle;

/// A database's source of transaction IDs.
///
/// With `std` it holds nothing: an ID is a random UUID from the operating system. Without
/// `std` there is no random source to ask. The high 64 bits of every ID are then one
/// timestamp of the oracle, which the oracle answers to nobody else, and the low 64 bits
/// count the database's transactions: two IDs are equal only when both halves are.
pub(super) struct Ids {
    /// The timestamp this database took for itself; 0, which no oracle answers, before
    /// its first `begin`.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    prefix: AtomicU64,
    /// The transactions begun so far. At one a nanosecond it wraps after 584 years.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    begun: AtomicU64,
}

impl Ids {
    pub(super) fn new() -> Self {
        Self {
            #[cfg(all(feature = "no-std", not(feature = "std")))]
            prefix: AtomicU64::new(0),
            #[cfg(all(feature = "no-std", not(feature = "std")))]
            begun: AtomicU64::new(0),
        }
    }

    /// The ID of the transaction that begins.
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    #[inline(always)]
    pub(super) fn next(&self, _oracle: &dyn TimestampOracle, _issued: &AtomicU64) -> u128 {
        uuid::Uuid::new_v4().as_u128()
    }

    /// The ID of the transaction that begins.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    pub(super) fn next(&self, oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u128 {
        use core::sync::atomic::Ordering;

        let mut prefix = self.prefix.load(Ordering::Acquire);
        if prefix == 0 {
            prefix = self.take_prefix(oracle, issued);
        }
        // Relaxed: all that is asked of the count is that no two calls are answered the same.
        (u128::from(prefix) << 64) | u128::from(self.begun.fetch_add(1, Ordering::Relaxed))
    }

    /// The database's first `begin`. Of the threads that begin at once, one's timestamp
    /// becomes the prefix and the others' go unused, which an oracle allows.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    #[cold]
    fn take_prefix(&self, oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u64 {
        use core::sync::atomic::Ordering;

        let taken = super::take_timestamp(oracle, issued);
        match self
            .prefix
            .compare_exchange(0, taken, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => taken,
            Err(first) => first,
        }
    }
}
