//! A consumer whose barrier is alerted (what the producer's drop does) hands
//! every event published before the alert to its handler before it stops,
//! with each wait strategy. The handler is held inside the first event while
//! the rest are published and the barrier is alerted, so a consumer that
//! stops at the alert with events left fails every time, not by chance.
//!
//! And it does stop: behind a sequence that a producer claimed and never
//! published, an alerted consumer of the many-producer sequencer was told
//! that events were left, found none, and asked again for good.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_queue::disruptor::{
    BatchEventProcessor, BlockingWaitStrategy, BusySpinWaitStrategy, EventHandler,
    MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequence, Sequencer,
    SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const EVENTS: u64 = 500;
const DEADLINE: Duration = Duration::from_secs(60);

struct Event {
    value: u64,
}

/// Counts what it handles; held inside the first event until `go`.
struct Held {
    handled: Arc<AtomicU64>,
    arrived: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
}

impl EventHandler<Event> for Held {
    fn on_event(&self, event: &Event, sequence: u64, _end_of_batch: bool) {
        if sequence == 0 {
            self.arrived.store(true, Ordering::SeqCst);
            let end = Instant::now() + DEADLINE;
            while !self.go.load(Ordering::SeqCst) && Instant::now() < end {
                thread::yield_now();
            }
        }
        assert_eq!(event.value, sequence, "an event read out of order");
        self.handled.fetch_add(1, Ordering::SeqCst);
    }
}

fn until(done: impl Fn() -> bool) -> bool {
    let end = Instant::now() + DEADLINE;
    while !done() {
        if Instant::now() > end {
            return false;
        }
        thread::yield_now();
    }
    true
}

/// Publishes the first event, holds the consumer inside it, publishes the
/// rest, alerts the barrier, lets the consumer go, and answers how many
/// events it handled before it stopped.
fn handled_after_an_alert(wait: Arc<dyn WaitStrategy>) -> u64 {
    let sequencer: Arc<dyn Sequencer> =
        Arc::new(SingleProducerSequencer::new(1024, Arc::clone(&wait)));
    let ring = Arc::new(RingBuffer::new(
        || Event { value: 0 },
        1024,
        Arc::clone(&sequencer),
    ));
    let barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait,
        Arc::clone(&sequencer),
        Arc::clone(&sequencer),
    ));
    let (handled, arrived, go) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let processor = BatchEventProcessor::new(
        Arc::clone(&ring),
        Arc::clone(&barrier),
        Arc::new(Held {
            handled: Arc::clone(&handled),
            arrived: Arc::clone(&arrived),
            go: Arc::clone(&go),
        }),
    );
    ring.add_gating_sequences(vec![processor.get_sequence()]);
    let consumer = thread::spawn(move || processor.run());

    let publish = |value: u64| {
        let sequence = ring.next();
        // SAFETY: the sequence is claimed and not yet published, so no
        // consumer reads its slot.
        unsafe { ring.get_unchecked_mut(sequence) }.value = value;
        ring.publish(sequence);
    };
    publish(0);
    assert!(
        until(|| arrived.load(Ordering::SeqCst)),
        "the consumer never took the first event"
    );
    for value in 1..EVENTS {
        publish(value);
    }
    barrier.alert();
    go.store(true, Ordering::SeqCst);
    let end = Instant::now() + DEADLINE;
    while !consumer.is_finished() {
        assert!(Instant::now() < end, "the alerted consumer never stopped");
        thread::yield_now();
    }
    consumer.join().unwrap();
    handled.load(Ordering::SeqCst)
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn an_alerted_busy_spin_consumer_hands_out_every_published_event() {
    assert_eq!(
        handled_after_an_alert(Arc::new(BusySpinWaitStrategy)),
        EVENTS
    );
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn an_alerted_yielding_consumer_hands_out_every_published_event() {
    assert_eq!(
        handled_after_an_alert(Arc::new(YieldingWaitStrategy)),
        EVENTS
    );
}

#[test]
#[cfg_attr(miri, ignore)] // threads and a condition variable
fn an_alerted_blocking_consumer_hands_out_every_published_event() {
    assert_eq!(
        handled_after_an_alert(Arc::new(BlockingWaitStrategy::new())),
        EVENTS
    );
}

/// Counts what it handles.
struct Counted(Arc<AtomicU64>);

impl EventHandler<Event> for Counted {
    fn on_event(&self, _event: &Event, _sequence: u64, _end_of_batch: bool) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// One event is published, the next sequence is claimed and, if `publish_it`,
/// published; then the consumer is alerted. Whether it stopped, and the
/// events it handled.
fn stops_after_an_alert(wait: Arc<dyn WaitStrategy>, many: bool, publish_it: bool) -> (bool, u64) {
    let sequencer: Arc<dyn Sequencer> = if many {
        Arc::new(MultiProducerSequencer::new(8, wait.clone()))
    } else {
        Arc::new(SingleProducerSequencer::new(8, wait.clone()))
    };
    let ring = Arc::new(RingBuffer::new(|| Event { value: 0 }, 8, sequencer.clone()));
    let barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait,
        sequencer.clone(),
        sequencer,
    ));
    let handled = Arc::new(AtomicU64::new(0));
    let consumer = BatchEventProcessor::new(
        ring.clone(),
        barrier.clone(),
        Arc::new(Counted(handled.clone())),
    );
    ring.add_gating_sequences(vec![consumer.get_sequence()]);
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        consumer.run();
        let _ = done_tx.send(());
    });
    ring.publish(ring.next());
    let claimed = ring.next();
    if publish_it {
        ring.publish(claimed);
    }
    barrier.alert();
    let stopped = done_rx.recv_timeout(DEADLINE).is_ok();
    (stopped, handled.load(Ordering::SeqCst))
}

fn strategies() -> [Arc<dyn WaitStrategy>; 3] {
    [
        Arc::new(BusySpinWaitStrategy),
        Arc::new(YieldingWaitStrategy),
        Arc::new(BlockingWaitStrategy::new()),
    ]
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn an_alerted_consumer_stops_behind_a_sequence_that_is_never_published() {
    for wait in strategies() {
        assert_eq!(
            stops_after_an_alert(wait, true, false),
            (true, 1),
            "many producers: whether the consumer stopped, and the events it handled"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn an_alerted_consumer_hands_out_a_claim_that_was_published() {
    for wait in strategies() {
        assert_eq!(stops_after_an_alert(wait.clone(), true, true), (true, 2));
        // One producer: its cursor is what is published, claimed or not.
        assert_eq!(stops_after_an_alert(wait.clone(), false, true), (true, 2));
        assert_eq!(stops_after_an_alert(wait, false, false), (true, 1));
    }
}

/// What `Hooked` runs once.
type Hook = Box<dyn FnOnce() + Send>;

/// The many-producer sequencer, with a step of the test's own run at the
/// moment a consumer is told that nothing is published at the sequence it
/// asked for.
struct Hooked {
    inner: MultiProducerSequencer,
    hook: Mutex<Option<Hook>>,
}

impl Sequencer for Hooked {
    fn next(&self) -> i64 {
        self.inner.next()
    }

    fn publish(&self, sequence: i64) {
        self.inner.publish(sequence)
    }

    fn get_cursor(&self) -> i64 {
        self.inner.get_cursor()
    }

    fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>) {
        self.inner.add_gating_sequences(sequences)
    }

    fn get_highest_published_sequence(&self, next_sequence: i64, available_sequence: i64) -> i64 {
        let published = self
            .inner
            .get_highest_published_sequence(next_sequence, available_sequence);
        if published < next_sequence
            && let Some(hook) = self.hook.lock().unwrap().take()
        {
            hook();
        }
        published
    }
}

/// A consumer that is told "nothing published" and then finds its barrier
/// alerted looks once more: the producer published the sequence and alerted
/// in between, and an event published before the alert is handed out. One
/// thread, so every step is in a fixed order.
#[test]
fn an_event_published_as_the_alert_arrives_is_handed_out() {
    let wait: Arc<dyn WaitStrategy> = Arc::new(BusySpinWaitStrategy);
    let hooked = Arc::new(Hooked {
        inner: MultiProducerSequencer::new(8, wait.clone()),
        hook: Mutex::new(None),
    });
    let sequencer: Arc<dyn Sequencer> = hooked.clone();
    let ring = Arc::new(RingBuffer::new(|| Event { value: 0 }, 8, sequencer.clone()));
    let barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait,
        sequencer.clone(),
        sequencer,
    ));
    let handled = Arc::new(AtomicU64::new(0));
    let consumer = BatchEventProcessor::new(
        ring.clone(),
        barrier.clone(),
        Arc::new(Counted(handled.clone())),
    );
    ring.add_gating_sequences(vec![consumer.get_sequence()]);

    ring.publish(ring.next());
    let claimed = ring.next();
    *hooked.hook.lock().unwrap() = Some(Box::new(move || {
        ring.publish(claimed);
        barrier.alert();
    }));
    consumer.run();
    assert!(
        hooked.hook.lock().unwrap().is_none(),
        "the step did not run"
    );
    assert_eq!(handled.load(Ordering::SeqCst), 2);
}
