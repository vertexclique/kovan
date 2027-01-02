use crate::sync::AtomicU64;
use core::sync::atomic::Ordering;

/// Timestamp Oracle trait - can be implemented by consensus algorithms
/// (Raft, MultiPaxos, Paxos), oracle server, or by a local atomic counter
pub trait TimestampOracle: Send + Sync {
    /// Get a strictly increasing timestamp
    /// In distributed mode: consensus algorithm provides this
    /// In single-node mode: local atomic counter
    ///
    /// No timestamp is handed out twice, and a thread that is answered one sees
    /// everything other threads did before they were answered a smaller one: a
    /// transaction relies on finding the lock or the record of every commit below its
    /// own timestamp. A counter's `fetch_add` with `SeqCst` or `AcqRel` does both.
    ///
    /// A commit can use a timestamp another thread took for it, and a timestamp a
    /// thread took can go unused. 0 and `u64::MAX` are never answered.
    fn get_timestamp(&self) -> u64;
}

/// Local timestamp oracle using atomic counter
/// Suitable for single-node or testing scenarios
pub struct LocalTimestampOracle {
    counter: AtomicU64,
}

impl LocalTimestampOracle {
    pub fn new() -> Self {
        Self {
            counter: AtomicU64::new(0),
        }
    }
}

impl Default for LocalTimestampOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalTimestampOracle {
    pub fn with_initial(initial: u64) -> Self {
        Self {
            counter: AtomicU64::new(initial),
        }
    }
}

impl TimestampOracle for LocalTimestampOracle {
    fn get_timestamp(&self) -> u64 {
        // Fetch-add ensures strictly increasing timestamps
        self.counter.fetch_add(1, Ordering::SeqCst) + 1
    }
}

/// Mock for testing - you can control timestamps manually
pub struct MockTimestampOracle {
    counter: AtomicU64,
}

impl MockTimestampOracle {
    pub fn new() -> Self {
        Self {
            counter: AtomicU64::new(0),
        }
    }
}

impl Default for MockTimestampOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl MockTimestampOracle {
    pub fn set(&self, ts: u64) {
        self.counter.store(ts, Ordering::SeqCst);
    }
}

impl TimestampOracle for MockTimestampOracle {
    fn get_timestamp(&self) -> u64 {
        self.counter.fetch_add(1, Ordering::SeqCst) + 1
    }
}
