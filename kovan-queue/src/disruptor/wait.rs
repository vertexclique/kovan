//! The disruptor's wait strategies: how a consumer waits for the next event,
//! and what it answers once its barrier is alerted.

use super::{ProcessingSequenceBarrier, Sequencer};
use alloc::sync::Arc;

/// Strategy for waiting for a sequence to be available.
pub trait WaitStrategy: Send + Sync {
    /// Waits for the given sequence to be available.
    fn wait_for(
        &self,
        sequence: i64,
        cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException>;

    /// Signals all waiting threads that the cursor has advanced.
    fn signal_all_when_blocking(&self);
}

#[derive(Debug, Clone, Copy)]
pub struct AlertException;

/// What a waiter for `sequence` answers once its barrier is alerted: the
/// events published before the alert, if any is left, else the alert. A
/// producer publishes and then alerts (its drop), so the cursor read after
/// the alert holds every event it published, and a consumer stops only once
/// it has handed all of them to its handler.
fn after_alert(sequence: i64, dependent: &Arc<dyn Sequencer>) -> Result<i64, AlertException> {
    let available = dependent.get_cursor();
    if available >= sequence {
        Ok(available)
    } else {
        Err(AlertException)
    }
}

/// Busy Spin Wait Strategy.
///
/// Low latency but high CPU usage. It never yields: on one core with task
/// priorities, choose [`YieldingWaitStrategy`] or [`BlockingWaitStrategy`].
pub struct BusySpinWaitStrategy;

impl WaitStrategy for BusySpinWaitStrategy {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let mut available_sequence;
        loop {
            if barrier.is_alerted() {
                return after_alert(sequence, dependent);
            }
            available_sequence = dependent.get_cursor();
            if available_sequence >= sequence {
                return Ok(available_sequence);
            }
            core::hint::spin_loop();
        }
    }

    fn signal_all_when_blocking(&self) {}
}

/// Yielding Wait Strategy.
///
/// Compromise between latency and CPU usage.
pub struct YieldingWaitStrategy;

impl WaitStrategy for YieldingWaitStrategy {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let mut counter = 100;
        let mut available_sequence;
        loop {
            if barrier.is_alerted() {
                return after_alert(sequence, dependent);
            }
            available_sequence = dependent.get_cursor();
            if available_sequence >= sequence {
                return Ok(available_sequence);
            }

            counter -= 1;
            if counter == 0 {
                kovan::yield_now();
                counter = 100;
            } else {
                core::hint::spin_loop();
            }
        }
    }

    fn signal_all_when_blocking(&self) {}
}

/// Blocking Wait Strategy.
///
/// Uses a lock and condition variable. Lowest CPU usage.
///
/// Without `std` there is neither: a waiter looks, runs
/// [`kovan::yield_now`] and looks again.
pub struct BlockingWaitStrategy {
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    mutex: std::sync::Mutex<()>,
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    condvar: std::sync::Condvar,
    /// Keeps the type from being built with a literal, as with `std`.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    _private: (),
}

impl Default for BlockingWaitStrategy {
    fn default() -> Self {
        Self::new()
    }
}

impl BlockingWaitStrategy {
    /// Creates a new blocking wait strategy.
    pub fn new() -> Self {
        Self {
            #[cfg(any(feature = "std", not(feature = "no-std")))]
            mutex: std::sync::Mutex::new(()),
            #[cfg(any(feature = "std", not(feature = "no-std")))]
            condvar: std::sync::Condvar::new(),
            #[cfg(all(feature = "no-std", not(feature = "std")))]
            _private: (),
        }
    }
}

impl WaitStrategy for BlockingWaitStrategy {
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let mut available_sequence = dependent.get_cursor();
        if available_sequence < sequence {
            let mut guard = self.mutex.lock().unwrap();
            while dependent.get_cursor() < sequence {
                if barrier.is_alerted() {
                    return after_alert(sequence, dependent);
                }
                guard = self.condvar.wait(guard).unwrap();
                // Re-acquire guard is automatic
                // Loop continues to check condition
            }
            available_sequence = dependent.get_cursor();
        }

        while available_sequence < sequence {
            if barrier.is_alerted() {
                return after_alert(sequence, dependent);
            }
            available_sequence = dependent.get_cursor();
            // Busy spin fallback or check again
            kovan::yield_now();
        }

        Ok(available_sequence)
    }

    #[cfg(all(feature = "no-std", not(feature = "std")))]
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        loop {
            let available_sequence = dependent.get_cursor();
            if available_sequence >= sequence {
                return Ok(available_sequence);
            }
            if barrier.is_alerted() {
                return after_alert(sequence, dependent);
            }
            kovan::yield_now();
        }
    }

    #[cfg(all(feature = "no-std", not(feature = "std")))]
    fn signal_all_when_blocking(&self) {}

    #[cfg(any(feature = "std", not(feature = "no-std")))]
    fn signal_all_when_blocking(&self) {
        let _guard = self.mutex.lock().unwrap();
        self.condvar.notify_all();
    }
}
