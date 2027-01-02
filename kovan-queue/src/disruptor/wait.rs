//! The disruptor's wait strategies: how a consumer waits for the next event,
//! and what it answers once its barrier is alerted.

use super::{ProcessingSequenceBarrier, Sequence, Sequencer};
use alloc::sync::Arc;
use alloc::vec::Vec;

/// Strategy for waiting for a sequence to be available.
///
/// # A strategy of your own
///
/// A handler reads every slot up to a strategy's answer, so a barrier takes
/// only the answers of this crate's three strategies as they are. Any other
/// strategy is checked: its answer is cut at the cursor of the dependent
/// sequencer, read after the answer, and the two sequencers it is handed can
/// only be read (`next`, `publish` and `add_gating_sequences` on them panic).
/// An answer that is one sequence too many is then an event handled one wait
/// later, and never a slot that is still written.
///
/// A consumer stops on `Err(AlertException)` only: a strategy answers it
/// once its barrier is alerted and the sequence asked for is not there.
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

    /// Whether this is one of this crate's strategies, whose answers a
    /// barrier takes as they are. No other crate can write this method: it
    /// cannot name `Internal`.
    #[doc(hidden)]
    fn kovan_own(&self, _: Internal) -> bool {
        false
    }

    /// Waits this strategy's way while `sequence` is claimed in `barrier`'s
    /// ring and not published ([`ProcessingSequenceBarrier::wait_for`]). The
    /// provided one returns at once, and the caller asks again.
    #[doc(hidden)]
    fn kovan_await_publish(
        &self,
        _: Internal,
        _sequence: i64,
        _barrier: &ProcessingSequenceBarrier,
    ) {
    }
}

/// Keeps the hidden methods of [`WaitStrategy`] this crate's: this module is
/// private, so no other crate can name the type, nor write a method that
/// takes it.
pub struct Internal;

/// `strategy` as a barrier on `dependent` and `cursor` uses it: one of this
/// crate's as it is, any other checked.
pub(super) fn checked(
    strategy: Arc<dyn WaitStrategy>,
    dependent: &Arc<dyn Sequencer>,
    cursor: &Arc<dyn Sequencer>,
) -> Arc<dyn WaitStrategy> {
    if strategy.kovan_own(Internal) {
        return strategy;
    }
    Arc::new(Checked {
        strategy,
        cursor: Arc::new(ReadOnly(Arc::clone(cursor))),
        dependent: Arc::new(ReadOnly(Arc::clone(dependent))),
    })
}

/// A strategy of another crate, held to what a barrier's answer has to be
/// ([`WaitStrategy`], "A strategy of your own").
struct Checked {
    strategy: Arc<dyn WaitStrategy>,
    /// What the strategy is handed in place of the barrier's sequencers.
    cursor: Arc<dyn Sequencer>,
    dependent: Arc<dyn Sequencer>,
}

impl WaitStrategy for Checked {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let answer = self
            .strategy
            .wait_for(sequence, &self.cursor, &self.dependent, barrier)?;
        // Read after the answer: a cursor never goes back, so nothing above
        // it was published when the strategy answered.
        Ok(answer.min(dependent.get_cursor()))
    }

    fn signal_all_when_blocking(&self) {
        self.strategy.signal_all_when_blocking();
    }
}

/// A sequencer as a strategy of another crate sees it: its cursor and its
/// published sequences, and nothing that changes it.
struct ReadOnly(Arc<dyn Sequencer>);

impl Sequencer for ReadOnly {
    fn next(&self) -> i64 {
        read_only()
    }

    fn publish(&self, _sequence: i64) {
        read_only()
    }

    fn get_cursor(&self) -> i64 {
        self.0.get_cursor()
    }

    fn add_gating_sequences(&self, _sequences: Vec<Arc<Sequence>>) {
        read_only()
    }

    fn get_highest_published_sequence(&self, next_sequence: i64, available_sequence: i64) -> i64 {
        self.0
            .get_highest_published_sequence(next_sequence, available_sequence)
    }
}

#[cold]
fn read_only() -> ! {
    panic!("a wait strategy can only read the sequencers it is handed");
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

    fn kovan_own(&self, _: Internal) -> bool {
        true
    }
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

    fn kovan_own(&self, _: Internal) -> bool {
        true
    }

    /// At the pace of `wait_for`: a hundred looks, then a yield. Asked again
    /// at once, `wait_for` would start its count over and never yield.
    fn kovan_await_publish(&self, _: Internal, sequence: i64, barrier: &ProcessingSequenceBarrier) {
        let mut counter = 100;
        while !barrier.is_published(sequence) && !barrier.is_alerted() {
            counter -= 1;
            if counter == 0 {
                kovan::yield_now();
                counter = 100;
            } else {
                core::hint::spin_loop();
            }
        }
    }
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
        cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let available_sequence = dependent.get_cursor();
        if available_sequence >= sequence {
            return Ok(available_sequence);
        }

        // Asleep while the ring has nothing: a publish moves its cursor and
        // signals. Nobody signals when a consumer in front moves the
        // dependent cursor, so that one is not slept on.
        {
            let mut guard = self.mutex.lock().unwrap();
            while cursor.get_cursor() < sequence {
                if barrier.is_alerted() {
                    return after_alert(sequence, dependent);
                }
                guard = self.condvar.wait(guard).unwrap();
            }
        }

        // The ring has the event. Behind another consumer, that one is at
        // work on it.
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

    fn kovan_own(&self, _: Internal) -> bool {
        true
    }

    /// Asleep until the publish or an alert. A publish stores its record and
    /// then signals under the lock, so a sleeper misses neither.
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    fn kovan_await_publish(&self, _: Internal, sequence: i64, barrier: &ProcessingSequenceBarrier) {
        let mut guard = self.mutex.lock().unwrap();
        while !barrier.is_published(sequence) && !barrier.is_alerted() {
            guard = self.condvar.wait(guard).unwrap();
        }
    }

    /// As `wait_for` without `std` waits: a yield, and the caller looks again.
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    fn kovan_await_publish(
        &self,
        _: Internal,
        _sequence: i64,
        _barrier: &ProcessingSequenceBarrier,
    ) {
        kovan::yield_now();
    }
}
