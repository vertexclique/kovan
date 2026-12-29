use crate::utils::{CacheAligned, slots_for};
use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::cell::UnsafeCell;
use core::marker::PhantomData as marker;
use core::sync::atomic::{AtomicBool, Ordering};
use kovan::{Atom, AtomicI64};
#[cfg(any(feature = "std", not(feature = "no-std")))]
use std::thread;

mod wait;

pub use wait::{
    AlertException, BlockingWaitStrategy, BusySpinWaitStrategy, WaitStrategy, YieldingWaitStrategy,
};

/// A sequence number in the Disruptor.
///
/// Padded to prevent false sharing.
#[derive(Debug)]
pub struct Sequence {
    inner: CacheAligned<SequenceInner>,
}

/// A sequence's value and, on the same cache line, whether the consumer it
/// belongs to has ended in a panic. Only a producer that waits for room reads
/// the second.
#[derive(Debug)]
struct SequenceInner {
    value: AtomicI64,
    ended: AtomicBool,
}

impl Sequence {
    /// Creates a new sequence with the given initial value.
    pub fn new(initial: i64) -> Self {
        Sequence {
            inner: CacheAligned::new(SequenceInner {
                value: AtomicI64::new(initial),
                ended: AtomicBool::new(false),
            }),
        }
    }

    /// Gets the current value of the sequence.
    pub fn get(&self) -> i64 {
        self.inner.value.load(Ordering::Acquire)
    }

    /// Sets the value of the sequence.
    pub fn set(&self, value: i64) {
        self.inner.value.store(value, Ordering::Release);
    }

    /// Atomically compares and sets the value of the sequence.
    ///
    /// Returns `true` if the swap occurred.
    pub fn compare_and_set(&self, current: i64, new: i64) -> bool {
        self.inner
            .value
            .compare_exchange(current, new, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
    }

    /// Records that the consumer of this sequence, one that a `Disruptor`
    /// started, ended in a panic: the sequence stays where it is for good.
    fn end(&self) {
        self.inner.ended.store(true, Ordering::Release);
    }

    fn has_ended(&self) -> bool {
        self.inner.ended.load(Ordering::Acquire)
    }
}

/// Ends a producer's wait for room when a consumer it waits for has ended in
/// a panic: that consumer reads nothing more, so the wait would have no end.
/// Called in the wait only, so a producer that finds room never looks.
#[cold]
fn stop_if_a_consumer_ended(gating_sequences: &[Arc<Sequence>]) {
    if gating_sequences.iter().any(|s| s.has_ended()) {
        panic!("an event handler of this disruptor panicked and its ring buffer is full");
    }
}

/// Sequencer trait for claiming and publishing slots.
pub trait Sequencer: Send + Sync {
    /// Claims the next sequence.
    fn next(&self) -> i64;

    /// Publishes the given sequence.
    fn publish(&self, sequence: i64);

    /// Gets the current cursor value (highest published sequence).
    fn get_cursor(&self) -> i64;

    /// Adds gating sequences.
    fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>);

    /// Gets the highest published sequence that is safe to read.
    fn get_highest_published_sequence(&self, next_sequence: i64, available_sequence: i64) -> i64;
}

/// Single Producer Sequencer.
///
/// Optimized for single-threaded publishing.
pub struct SingleProducerSequencer {
    /// The cursor for the sequencer (highest published sequence).
    cursor: Arc<Sequence>,
    /// The next sequence to be claimed.
    next_sequence: Sequence,
    /// Sequences to gate on (prevent wrapping).
    gating_sequences: Atom<Vec<Arc<Sequence>>>,
    /// Size of the buffer.
    buffer_size: usize,
    /// Strategy for waiting.
    wait_strategy: Arc<dyn WaitStrategy>,
}

// SAFETY: SingleProducerSequencer is Send + Sync derived from its fields:
// Atom<Vec<Arc<Sequence>>> is Send+Sync, Arc<Sequence> is Send+Sync,
// AtomicI64/usize are Send+Sync, Arc<dyn WaitStrategy> is Send+Sync.
// All fields' auto-trait impls make these bounds satisfied without unsafe overrides.

impl SingleProducerSequencer {
    /// A sequencer for a ring of `buffer_size` slots (rounded up as the
    /// ring rounds them, see [`RingBuffer::new`]).
    ///
    /// # Panics
    ///
    /// When `buffer_size` is above the largest power of two a `usize` holds.
    pub fn new(buffer_size: usize, wait_strategy: Arc<dyn WaitStrategy>) -> Self {
        let buffer_size = slots_for(buffer_size);
        Self {
            cursor: Arc::new(Sequence::new(-1)),
            next_sequence: Sequence::new(-1),
            gating_sequences: Atom::new(Vec::new()),
            buffer_size,
            wait_strategy,
        }
    }
}

impl Sequencer for SingleProducerSequencer {
    fn next(&self) -> i64 {
        // Pinned before the claim: a pin that panics (no thread ID left)
        // claims nothing.
        let guard = kovan::pin();
        let next = self.next_sequence.get() + 1;
        self.next_sequence.set(next);

        let wrap_point = next - self.buffer_size as i64;
        // Load the gating-sequence list once; the guard keeps the snapshot
        // alive (epoch-protected) for the duration of this call.
        let gating_sequences: &[Arc<Sequence>] = self.gating_sequences.load_with(&guard).as_slice();

        let min_seq =
            |seqs: &[Arc<Sequence>]| seqs.iter().map(|s| s.get()).min().unwrap_or(i64::MAX);

        let mut min_gating_sequence = min_seq(gating_sequences);

        while wrap_point > min_gating_sequence {
            stop_if_a_consumer_ended(gating_sequences);
            kovan::yield_now();
            min_gating_sequence = min_seq(gating_sequences);
        }

        next
    }

    fn publish(&self, sequence: i64) {
        self.cursor.set(sequence);
        self.wait_strategy.signal_all_when_blocking();
    }

    fn get_cursor(&self) -> i64 {
        self.cursor.get()
    }

    fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>) {
        // rcu: load current list, append, store. Retries automatically on CAS
        // failure from concurrent callers. The closure may run more than once.
        self.gating_sequences.rcu(|current| {
            let mut new_list = current.clone();
            new_list.extend(sequences.iter().cloned());
            new_list
        });
    }

    fn get_highest_published_sequence(&self, _next_sequence: i64, available_sequence: i64) -> i64 {
        available_sequence
    }
}

/// Multi Producer Sequencer.
///
/// Thread-safe for multiple producers.
///
/// A claim waits until its slot is free: until every gating sequence has
/// passed the slot's event of the turn before, or, in a ring with no gating
/// sequence, until that event is published.
pub struct MultiProducerSequencer {
    /// Sequences to gate on.
    gating_sequences: Atom<Vec<Arc<Sequence>>>,
    /// Size of the buffer.
    buffer_size: usize,
    /// Strategy for waiting.
    wait_strategy: Arc<dyn WaitStrategy>,
    /// The sequence used for claiming slots.
    claim_sequence: AtomicI64,
    /// Buffer tracking published slots for availability.
    available_buffer: Box<[AtomicI64]>,
    /// Mask for fast modulo operations.
    mask: usize,
}

// SAFETY: MultiProducerSequencer is Send + Sync derived from its fields:
// Atom<Vec<Arc<Sequence>>> is Send+Sync, AtomicI64 is Send+Sync,
// Box<[AtomicI64]> is Send+Sync, Arc<dyn WaitStrategy> is Send+Sync.

impl MultiProducerSequencer {
    /// A sequencer for a ring of `buffer_size` slots (rounded up as the
    /// ring rounds them, see [`RingBuffer::new`]): its availability record
    /// has one entry per slot, indexed by the same mask.
    ///
    /// # Panics
    ///
    /// When `buffer_size` is above the largest power of two a `usize` holds.
    pub fn new(buffer_size: usize, wait_strategy: Arc<dyn WaitStrategy>) -> Self {
        let buffer_size = slots_for(buffer_size);
        // Each slot starts as published in the turn before the first: no
        // sequence a consumer asks for, and what the first claim of a slot
        // in a ring that nothing gates waits for (`next`).
        let available_buffer: Vec<AtomicI64> = (0..buffer_size)
            .map(|slot| AtomicI64::new(slot as i64 - buffer_size as i64))
            .collect();

        Self {
            gating_sequences: Atom::new(Vec::new()),
            buffer_size,
            wait_strategy,
            claim_sequence: AtomicI64::new(-1),
            available_buffer: available_buffer.into_boxed_slice(),
            mask: buffer_size - 1,
        }
    }
}

impl Sequencer for MultiProducerSequencer {
    fn next(&self) -> i64 {
        // Pinned before the claim, as for one producer.
        let guard = kovan::pin();
        let current = self.claim_sequence.fetch_add(1, Ordering::SeqCst);
        let next = current + 1;

        let wrap_point = next - self.buffer_size as i64;
        let gating_sequences: &[Arc<Sequence>] = self.gating_sequences.load_with(&guard).as_slice();

        let min_seq = |seqs: &[Arc<Sequence>]| seqs.iter().map(|s| s.get()).min();

        let Some(mut min_gating_sequence) = min_seq(gating_sequences) else {
            // Nothing gates the ring. A consumer's sequence would say that
            // the slot's turn before this one is over, since a consumer
            // passes only what is published; with none, that turn's publish
            // says it. Without this wait two producers a turn apart write
            // one slot at once.
            //
            // The record is found before anything here calls, so the
            // sequencer is not needed across a call: a claim in a ring with
            // consumers keeps the registers and the instructions it had.
            let turn_before = &self.available_buffer[(wrap_point as usize) & self.mask];
            drop(guard);
            while turn_before.load(Ordering::Acquire) != wrap_point {
                kovan::yield_now();
            }
            return next;
        };

        while wrap_point > min_gating_sequence {
            stop_if_a_consumer_ended(gating_sequences);
            kovan::yield_now();
            // The list is the one that had a minimum above.
            min_gating_sequence = min_seq(gating_sequences).unwrap_or(i64::MAX);
        }

        next
    }

    fn publish(&self, sequence: i64) {
        let index = (sequence as usize) & self.mask;
        self.available_buffer[index].store(sequence, Ordering::Release);
        self.wait_strategy.signal_all_when_blocking();
    }

    fn get_cursor(&self) -> i64 {
        self.claim_sequence.load(Ordering::Relaxed)
    }

    fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>) {
        self.gating_sequences.rcu(|current| {
            let mut new_list = current.clone();
            new_list.extend(sequences.iter().cloned());
            new_list
        });
    }

    fn get_highest_published_sequence(&self, next_sequence: i64, available_sequence: i64) -> i64 {
        // Check if all sequences up to the requested one are published.
        // In MP, we must ensure contiguous availability.

        let mut sequence = next_sequence;
        while sequence <= available_sequence {
            if !self.is_published(sequence) {
                return sequence - 1;
            }
            sequence += 1;
        }
        available_sequence
    }
}

impl MultiProducerSequencer {
    fn is_published(&self, sequence: i64) -> bool {
        let index = (sequence as usize) & self.mask;
        self.available_buffer[index].load(Ordering::Acquire) == sequence
    }
}

/// Coordination barrier for tracking dependencies.
pub struct ProcessingSequenceBarrier {
    /// Strategy for waiting.
    wait_strategy: Arc<dyn WaitStrategy>,
    /// The sequencer to wait on (dependent).
    dependent_sequencer: Arc<dyn Sequencer>,
    /// The sequencer of the ring buffer (cursor).
    cursor_sequencer: Arc<dyn Sequencer>,
    /// Whether the barrier has been alerted.
    alerted: AtomicBool,
}

impl ProcessingSequenceBarrier {
    /// Creates a new processing sequence barrier.
    pub fn new(
        wait_strategy: Arc<dyn WaitStrategy>,
        dependent_sequencer: Arc<dyn Sequencer>,
        cursor_sequencer: Arc<dyn Sequencer>,
    ) -> Self {
        Self {
            wait_strategy: wait::checked(wait_strategy, &dependent_sequencer, &cursor_sequencer),
            dependent_sequencer,
            cursor_sequencer,
            alerted: AtomicBool::new(false),
        }
    }

    /// Waits for the given sequence to be available.
    ///
    /// The answer is the highest sequence that may be read. Below `sequence`
    /// it says that nothing may be read yet: with many producers a strategy
    /// answers from a sequence's claim on, and the answer is cut at the first
    /// sequence that is not published. The barrier has then waited the
    /// strategy's way for that publish or an alert, and the caller asks
    /// again.
    // Inlined into the caller's loop, whose own test of the answer is this
    // function's test for nothing to hand on.
    #[inline]
    pub fn wait_for(&self, sequence: i64) -> Result<i64, AlertException> {
        let available = self.wait_strategy.wait_for(
            sequence,
            &self.cursor_sequencer,
            &self.dependent_sequencer,
            self,
        )?;

        // Ensure the sequence is fully published (crucial for MP).
        let highest = self
            .cursor_sequencer
            .get_highest_published_sequence(sequence, available);
        if highest < sequence {
            self.await_publish(sequence);
        }
        Ok(highest)
    }

    /// Nothing to hand on for `sequence`: it is claimed and still written.
    /// Asking the strategy again at once would be a busy wait whatever the
    /// strategy, since its cursor holds the sequence already.
    #[cold]
    fn await_publish(&self, sequence: i64) {
        self.wait_strategy
            .kovan_await_publish(wait::Internal, sequence, self);
    }

    /// Whether the ring's sequencer has `sequence` published.
    fn is_published(&self, sequence: i64) -> bool {
        self.cursor_sequencer
            .get_highest_published_sequence(sequence, sequence)
            >= sequence
    }

    /// Returns true if the barrier has been alerted.
    pub fn is_alerted(&self) -> bool {
        self.alerted.load(Ordering::Acquire)
    }

    /// Alerts the barrier, causing waiters to wake up.
    pub fn alert(&self) {
        self.alerted.store(true, Ordering::Release);
        self.wait_strategy.signal_all_when_blocking();
    }

    /// Clears the alert status.
    pub fn clear_alert(&self) {
        self.alerted.store(false, Ordering::Release);
    }
}

/// Event Handler trait.
pub trait EventHandler<T>: Send + Sync {
    /// Called when an event is available for processing.
    fn on_event(&self, event: &T, sequence: u64, end_of_batch: bool);
}

/// Ring Buffer.
pub struct RingBuffer<T> {
    /// The buffer of events.
    buffer: Box<[UnsafeCell<T>]>,
    /// Mask for fast modulo operations.
    mask: usize,
    /// The sequencer managing this buffer.
    sequencer: Arc<dyn Sequencer>,
}

unsafe impl<T: Send> Send for RingBuffer<T> {}
// SAFETY: Multiple consumers hold `&RingBuffer<T>` concurrently and can read `&T`
// references to the same slot, so `T` must be `Sync` in addition to `Send`.
unsafe impl<T: Send + Sync> Sync for RingBuffer<T> {}

impl<T> RingBuffer<T> {
    /// Creates a new ring buffer with the given factory, size, and sequencer.
    /// The size is rounded up to a power of two, at least one; the sequencer
    /// must be made for the same size (both sequencers round it the same
    /// way).
    ///
    /// # Panics
    ///
    /// When `size` is above the largest power of two a `usize` holds.
    pub fn new<F>(factory: F, size: usize, sequencer: Arc<dyn Sequencer>) -> Self
    where
        F: Fn() -> T,
    {
        let capacity = slots_for(size);
        let mut buffer = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            buffer.push(UnsafeCell::new(factory()));
        }

        Self {
            buffer: buffer.into_boxed_slice(),
            mask: capacity - 1,
            sequencer,
        }
    }

    /// Adds gating sequences to the sequencer.
    pub fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>) {
        self.sequencer.add_gating_sequences(sequences);
    }

    /// Gets a reference to the event at the given sequence.
    ///
    /// # Safety
    ///
    /// The caller must guarantee that `sequence` has been fully published by the
    /// producer (i.e., `publish(sequence)` was called and observed) **and** that
    /// no other thread is concurrently writing to the same slot.  Within the
    /// Disruptor protocol this is established by waiting on a
    /// [`ProcessingSequenceBarrier`] before calling this method.  Calling it with
    /// an unpublished sequence or while a producer holds the slot is undefined
    /// behaviour.
    pub unsafe fn get(&self, sequence: i64) -> &T {
        unsafe { &*self.buffer[(sequence as usize) & self.mask].get() }
    }

    /// Gets a mutable reference to the event at the given sequence.
    pub fn get_mut(&mut self, sequence: i64) -> &mut T {
        unsafe { &mut *self.buffer[(sequence as usize) & self.mask].get() }
    }

    /// Unsafe access for high performance (internal use).
    ///
    /// # Safety
    ///
    /// The caller must ensure that the sequence number is valid and that
    /// no other thread is concurrently modifying the same slot.
    pub unsafe fn get_unchecked(&self, sequence: i64) -> &T {
        unsafe {
            &*self
                .buffer
                .get_unchecked((sequence as usize) & self.mask)
                .get()
        }
    }

    /// Unsafe mutable access for high performance (internal use).
    ///
    /// # Safety
    ///
    /// The caller must ensure that the sequence number is valid and that
    /// they have exclusive access to the slot (e.g., via the Disruptor protocol).
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get_unchecked_mut(&self, sequence: i64) -> &mut T {
        unsafe {
            &mut *self
                .buffer
                .get_unchecked((sequence as usize) & self.mask)
                .get()
        }
    }

    /// Claims the next sequence in the ring buffer.
    pub fn next(&self) -> i64 {
        self.sequencer.next()
    }

    /// Publishes the sequence, making it available to consumers.
    pub fn publish(&self, sequence: i64) {
        self.sequencer.publish(sequence);
    }
}

/// Producer handle.
///
/// When dropped, alerts all consumer barriers. A producer made by
/// `Disruptor::start` then joins the consumer threads, ensuring a clean
/// shutdown of the disruptor pipeline; one made by
/// [`Disruptor::start_with`] returns at once.
///
/// # A handler that panics
///
/// The panic ends that handler's consumer, and stops the pipeline: once the
/// ring is full, [`publish`](Self::publish) panics. The drop of a producer
/// made by `Disruptor::start` then panics with the handler's own panic, unless
/// its thread is unwinding already. With [`Disruptor::start_with`] the panic
/// leaves the closure that the program spawned.
pub struct Producer<T> {
    ring_buffer: Arc<RingBuffer<T>>,
    /// Barriers for each consumer - used to alert them on shutdown.
    barriers: Vec<Arc<ProcessingSequenceBarrier>>,
    /// Join handles for consumer threads, taken during drop.
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    join_handles: Vec<Option<thread::JoinHandle<()>>>,
}

impl<T> Producer<T> {
    /// Publishes an event to the ring buffer: claims the next slot, lets
    /// `update` write it, and publishes it.
    ///
    /// If `update` panics, the slot is still published, as `update` left it,
    /// and the panic goes on: the consumers read every sequence in order, so
    /// one claimed and never published would stop them, and once the ring
    /// wrapped, every producer.
    ///
    /// # Panics
    ///
    /// If the ring is full and an event handler has panicked: that handler's
    /// consumer reads nothing more, so no room would ever come. Until the
    /// ring is full, `publish` goes on and the other handlers get its events.
    pub fn publish<F>(&mut self, update: F)
    where
        F: FnOnce(&mut T),
    {
        /// Publishes its sequence when dropped, after `update` returns or
        /// while its panic unwinds.
        struct Publish<'a, T> {
            ring: &'a RingBuffer<T>,
            sequence: i64,
        }
        impl<T> Drop for Publish<'_, T> {
            fn drop(&mut self) {
                self.ring.publish(self.sequence);
            }
        }
        let sequence = self.ring_buffer.next();
        let publish = Publish {
            ring: &self.ring_buffer,
            sequence,
        };
        // SAFETY: We have claimed the sequence, so we have exclusive access to this slot.
        let event = unsafe { self.ring_buffer.get_unchecked_mut(sequence) };
        update(event);
        drop(publish);
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        // Alert all consumer barriers so they break out of their wait loops.
        for barrier in &self.barriers {
            barrier.alert();
        }
        // Join all consumer threads to ensure clean shutdown, then pass on
        // the panic of a handler, the first if several panicked. Not while
        // this thread unwinds: a second panic would end the program.
        #[cfg(any(feature = "std", not(feature = "no-std")))]
        {
            let mut panicked = None;
            for handle in &mut self.join_handles {
                if let Some(h) = handle.take()
                    && let Err(panic) = h.join()
                {
                    panicked.get_or_insert(panic);
                }
            }
            if let Some(panic) = panicked
                && !thread::panicking()
            {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

/// Batch Event Processor.
pub struct BatchEventProcessor<T> {
    /// The ring buffer to read from.
    ring_buffer: Arc<RingBuffer<T>>,
    /// The sequence of this processor.
    sequence: Arc<Sequence>,
    /// The barrier to wait on.
    barrier: Arc<ProcessingSequenceBarrier>,
    /// The handler to process events.
    handler: Arc<dyn EventHandler<T>>,
}

impl<T> BatchEventProcessor<T> {
    /// Creates a new batch event processor.
    pub fn new(
        ring_buffer: Arc<RingBuffer<T>>,
        barrier: Arc<ProcessingSequenceBarrier>,
        handler: Arc<dyn EventHandler<T>>,
    ) -> Self {
        Self {
            ring_buffer,
            sequence: Arc::new(Sequence::new(-1)),
            barrier,
            handler,
        }
    }

    /// Gets the sequence of the processor.
    pub fn get_sequence(&self) -> Arc<Sequence> {
        self.sequence.clone()
    }

    /// Runs the processor loop.
    ///
    /// If the handler panics, the panic leaves this call with the processor's
    /// sequence at the end of the last batch it handled whole. The program
    /// may call `run` again, and until it does a producer that waits for
    /// this processor waits on. A processor that a [`Disruptor`] started
    /// cannot be run again, and stops its producer instead
    /// ([`Producer`], "A handler that panics").
    pub fn run(&self) {
        let mut next_sequence = self.sequence.get() + 1;
        loop {
            match self.barrier.wait_for(next_sequence) {
                Ok(available_sequence) => {
                    if next_sequence > available_sequence {
                        // Nothing to read: with many producers, a sequence that is
                        // claimed and not published yet. Once alerted, one that is
                        // still not published was not published before the alert,
                        // and never may be: the consumer stops here.
                        if self.barrier.is_alerted() && !self.barrier.is_published(next_sequence) {
                            break;
                        }
                        continue;
                    }
                    while next_sequence <= available_sequence {
                        // SAFETY: the barrier answers only sequences that are published and that
                        // the consumer in front, if there is one, is done with: its own
                        // strategies answer the cursor they read, and it cuts any other's answer
                        // at that cursor. This processor's sequence, which gates the producers,
                        // stays below the batch until it is handled.
                        let event = unsafe { self.ring_buffer.get_unchecked(next_sequence) };
                        self.handler.on_event(
                            event,
                            next_sequence as u64,
                            next_sequence == available_sequence,
                        );
                        next_sequence += 1;
                    }
                    self.sequence.set(available_sequence);
                }
                Err(_) => {
                    if self.barrier.is_alerted() {
                        break;
                    }
                }
            }
        }
    }

    /// `run` for a processor that a [`Disruptor`] started. Nothing runs it
    /// again, so a panic of its handler is its end: the sequence is marked
    /// while the panic unwinds, and a producer that waits for it stops.
    fn run_to_its_end(&self) {
        struct Ended<'a>(&'a Sequence);
        impl Drop for Ended<'_> {
            fn drop(&mut self) {
                self.0.end();
            }
        }
        let ended = Ended(&self.sequence);
        self.run();
        // Alerted: an end that no producer has to hear of.
        core::mem::forget(ended);
    }
}

/// Disruptor Facade.
pub struct Disruptor<T> {
    /// The ring buffer.
    ring_buffer: Arc<RingBuffer<T>>,
    /// The registered event processors.
    processors: Vec<Arc<BatchEventProcessor<T>>>,
    /// Whether the disruptor has been started.
    started: bool,
    /// The wait strategy used.
    wait_strategy: Arc<dyn WaitStrategy>,
}

pub enum ProducerType {
    Single,
    Multi,
}

pub struct DisruptorBuilder<T, F> {
    /// Factory for creating events.
    factory: F,
    /// Size of the ring buffer.
    buffer_size: usize,
    /// Wait strategy to use.
    wait_strategy: Arc<dyn WaitStrategy>,
    /// Type of producer (Single or Multi).
    producer_type: ProducerType,
    marker: marker<T>,
}

impl<T, F> DisruptorBuilder<T, F>
where
    F: Fn() -> T,
{
    /// Creates a new builder with the given factory.
    pub fn new(factory: F) -> Self {
        Self {
            factory,
            buffer_size: 1024,
            wait_strategy: Arc::new(BusySpinWaitStrategy),
            producer_type: ProducerType::Single,
            marker: marker::<T>,
        }
    }

    /// Sets the buffer size, rounded up to a power of two (at least one).
    /// [`build`](Self::build) panics for a size above the largest power of
    /// two a `usize` holds.
    pub fn buffer_size(mut self, size: usize) -> Self {
        self.buffer_size = size;
        self
    }

    /// Sets the wait strategy.
    pub fn wait_strategy<W: WaitStrategy + 'static>(mut self, strategy: W) -> Self {
        self.wait_strategy = Arc::new(strategy);
        self
    }

    /// Sets the producer type to Single.
    pub fn single_producer(mut self) -> Self {
        self.producer_type = ProducerType::Single;
        self
    }

    /// Sets the producer type to Multi.
    pub fn multi_producer(mut self) -> Self {
        self.producer_type = ProducerType::Multi;
        self
    }

    /// Builds the Disruptor.
    pub fn build(self) -> Disruptor<T> {
        let sequencer: Arc<dyn Sequencer> = match self.producer_type {
            ProducerType::Single => Arc::new(SingleProducerSequencer::new(
                self.buffer_size,
                self.wait_strategy.clone(),
            )),
            ProducerType::Multi => Arc::new(MultiProducerSequencer::new(
                self.buffer_size,
                self.wait_strategy.clone(),
            )),
        };

        let ring_buffer = Arc::new(RingBuffer::new(self.factory, self.buffer_size, sequencer));
        Disruptor {
            ring_buffer,
            processors: Vec::new(),
            started: false,
            wait_strategy: self.wait_strategy,
        }
    }
}

impl<T: Send + Sync + 'static> Disruptor<T> {
    /// Creates a new builder for the Disruptor.
    pub fn builder<F>(factory: F) -> DisruptorBuilder<T, F>
    where
        F: Fn() -> T,
    {
        DisruptorBuilder::new(factory)
    }

    /// Registers an event handler.
    pub fn handle_events_with<H: EventHandler<T> + 'static>(&mut self, handler: H) -> &mut Self {
        // Create a barrier that waits on the ring buffer's sequencer.
        // Initially, the barrier depends on the sequencer itself (producers).

        let barrier = Arc::new(ProcessingSequenceBarrier::new(
            self.wait_strategy.clone(),
            self.ring_buffer.sequencer.clone(), // Dependent on cursor (producer)
            self.ring_buffer.sequencer.clone(),
        ));

        let processor = Arc::new(BatchEventProcessor::new(
            self.ring_buffer.clone(),
            barrier,
            Arc::new(handler),
        ));

        self.processors.push(processor);
        self
    }

    /// Starts the Disruptor and returns a Producer.
    ///
    /// Consumer threads are spawned for each registered handler. When the
    /// returned `Producer` is dropped, it alerts all consumer barriers and
    /// joins the threads, ensuring a clean shutdown.
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    pub fn start(self) -> Producer<T> {
        self.launch(|producer, p| {
            producer.join_handles.push(Some(thread::spawn(move || {
                p.run_to_its_end();
            })));
        })
    }

    /// Starts the Disruptor on tasks or threads that the program spawns, and
    /// returns a Producer.
    ///
    /// `spawn` is called once for each registered handler, with the closure
    /// that runs that handler's processor to its end. Each closure needs a
    /// task or thread of its own, and `spawn` must not run it before it
    /// returns: the closure ends only once the `Producer` is dropped. A
    /// closure that never runs holds the producer up once the ring is full.
    ///
    /// Dropping the returned `Producer` alerts the consumer barriers and
    /// returns without waiting. Each closure then handles what was published
    /// and returns; the program waits for its tasks.
    pub fn start_with<F>(self, mut spawn: F) -> Producer<T>
    where
        F: FnMut(Box<dyn FnOnce() + Send + 'static>),
    {
        self.launch(|_, p| spawn(Box::new(move || p.run_to_its_end())))
    }

    /// What `start` and [`start_with`](Self::start_with) share: gates the
    /// producer on the processors' sequences, then hands each processor to
    /// `spawn`.
    ///
    /// The producer is made first. If a later step panics (the gating list's
    /// pin finds no thread ID, the system refuses a thread, the program's
    /// `spawn` fails), the unwinding drops it, and its drop ends the
    /// consumers that were started.
    fn launch(
        mut self,
        mut spawn: impl FnMut(&mut Producer<T>, Arc<BatchEventProcessor<T>>),
    ) -> Producer<T> {
        let mut producer = Producer {
            ring_buffer: self.ring_buffer.clone(),
            barriers: self.processors.iter().map(|p| p.barrier.clone()).collect(),
            #[cfg(any(feature = "std", not(feature = "no-std")))]
            join_handles: Vec::new(),
        };

        // Before any consumer runs: this pins, and a pin that panics starts
        // none. RingBuffer::add_gating_sequences uses interior mutability in
        // the Sequencer.
        producer.ring_buffer.add_gating_sequences(
            self.processors
                .iter()
                .map(|processor| processor.get_sequence())
                .collect(),
        );

        for processor in &self.processors {
            spawn(&mut producer, processor.clone());
        }

        self.started = true;

        producer
    }
}
