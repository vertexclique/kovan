//! What a consumer's wait answers, and when it sleeps.
//!
//! - A consumer of the blocking strategy behind another consumer gets an
//!   event as soon as the one in front is done with it. It slept on the
//!   sequence of the consumer in front, which nobody signals, until the next
//!   publish, and for good once the ring was full.
//! - A consumer of the blocking strategy sleeps while its next event is
//!   claimed and still written (many producers). It asked again at once, at
//!   full speed, until the publish.
//! - A strategy of the program's own cannot make a barrier answer a sequence
//!   that is not published: neither by an answer that is too high, nor
//!   through the sequencers it is handed. A handler read the slot while the
//!   producer wrote it.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;
#[path = "support/start.rs"]
mod start;

use kovan_queue::disruptor::{
    AlertException, BatchEventProcessor, BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor,
    EventHandler, MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequence,
    Sequencer, SingleProducerSequencer, WaitStrategy,
};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(60);
/// How long a test looks for what must not happen.
const WINDOW: Duration = Duration::from_millis(100);

fn within(time: Duration, done: impl Fn() -> bool) -> bool {
    let end = Instant::now() + time;
    while !done() {
        if Instant::now() > end {
            return false;
        }
        thread::yield_now();
    }
    true
}

/// The progress of a consumer as a sequencer, for the barrier of the
/// consumer behind it. Counts how often it is looked at.
struct Progress {
    of: Arc<Sequence>,
    looks: Arc<AtomicUsize>,
}

impl Sequencer for Progress {
    fn next(&self) -> i64 {
        unreachable!("nobody claims from a consumer's progress")
    }

    fn publish(&self, _sequence: i64) {
        unreachable!("nobody publishes to a consumer's progress")
    }

    fn get_cursor(&self) -> i64 {
        self.looks.fetch_add(1, Ordering::SeqCst);
        self.of.get()
    }

    fn add_gating_sequences(&self, _sequences: Vec<Arc<Sequence>>) {
        unreachable!("nothing gates a consumer's progress")
    }

    fn get_highest_published_sequence(&self, _next_sequence: i64, available_sequence: i64) -> i64 {
        available_sequence
    }
}

/// The handler in front: stays in each event until the consumer behind has
/// looked at this one's progress once more, or `WINDOW` is over. A consumer
/// behind that sleeps on that progress is then asleep when the event is
/// done.
struct Front(Arc<AtomicUsize>);

impl EventHandler<u64> for Front {
    fn on_event(&self, _event: &u64, _sequence: u64, _end_of_batch: bool) {
        let looks = self.0.load(Ordering::SeqCst);
        within(WINDOW, || self.0.load(Ordering::SeqCst) > looks);
    }
}

struct Counted(Arc<AtomicUsize>);

impl EventHandler<u64> for Counted {
    fn on_event(&self, _event: &u64, _sequence: u64, _end_of_batch: bool) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Held inside its first event until `go`.
struct Held {
    arrived: Arc<AtomicBool>,
    go: Arc<AtomicBool>,
}

impl EventHandler<u64> for Held {
    fn on_event(&self, _event: &u64, _sequence: u64, _end_of_batch: bool) {
        self.arrived.store(true, Ordering::SeqCst);
        within(DEADLINE, || self.go.load(Ordering::SeqCst));
    }
}

/// Two consumers of the blocking strategy on a ring of one producer, the
/// second behind the first, both running.
struct Chain {
    ring: Arc<RingBuffer<u64>>,
    front_barrier: Arc<ProcessingSequenceBarrier>,
    behind_barrier: Arc<ProcessingSequenceBarrier>,
    front: thread::JoinHandle<()>,
    behind: thread::JoinHandle<()>,
    /// How often the one behind looked at the progress of the one in front.
    looks: Arc<AtomicUsize>,
    /// The events the one behind handled.
    handled: Arc<AtomicUsize>,
}

fn chain(front: impl EventHandler<u64> + 'static, looks: Arc<AtomicUsize>) -> Chain {
    let wait: Arc<dyn WaitStrategy> = Arc::new(BlockingWaitStrategy::new());
    let sequencer: Arc<dyn Sequencer> = Arc::new(SingleProducerSequencer::new(4, wait.clone()));
    let ring = Arc::new(RingBuffer::new(|| 0_u64, 4, sequencer.clone()));
    let handled = Arc::new(AtomicUsize::new(0));

    let front_barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait.clone(),
        sequencer.clone(),
        sequencer.clone(),
    ));
    let front = BatchEventProcessor::new(ring.clone(), front_barrier.clone(), Arc::new(front));
    let behind_barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait,
        Arc::new(Progress {
            of: front.get_sequence(),
            looks: looks.clone(),
        }),
        sequencer,
    ));
    let behind = BatchEventProcessor::new(
        ring.clone(),
        behind_barrier.clone(),
        Arc::new(Counted(handled.clone())),
    );
    ring.add_gating_sequences(vec![front.get_sequence(), behind.get_sequence()]);
    Chain {
        ring,
        front_barrier,
        behind_barrier,
        front: thread::spawn(move || front.run()),
        behind: thread::spawn(move || behind.run()),
        looks,
        handled,
    }
}

impl Chain {
    fn publish(&self) {
        let sequence = self.ring.next();
        self.ring.publish(sequence);
    }

    /// Stage by stage: the one behind stops once the one in front has.
    fn stop(self) {
        self.front_barrier.alert();
        self.front.join().unwrap();
        self.behind_barrier.alert();
        self.behind.join().unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and a condition variable
fn a_blocking_consumer_behind_another_gets_what_the_other_is_done_with() {
    let looks = Arc::new(AtomicUsize::new(0));
    let chain = chain(Front(looks.clone()), looks);

    const EVENTS: usize = 3;
    let mut reached = Vec::new();
    for event in 1..=EVENTS {
        chain.publish();
        reached.push(within(DEADLINE / 10, || {
            chain.handled.load(Ordering::SeqCst) == event
        }));
    }
    chain.stop();
    assert_eq!(
        reached, [true; EVENTS],
        "the consumer behind slept on with its event ready"
    );
}

#[test]
#[cfg_attr(miri, ignore)] // threads and a condition variable
fn an_alerted_blocking_consumer_behind_another_stops_while_the_other_is_at_work() {
    let (arrived, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let chain = chain(
        Held {
            arrived: arrived.clone(),
            go: go.clone(),
        },
        Arc::new(AtomicUsize::new(0)),
    );
    chain.publish();
    assert!(within(DEADLINE, || arrived.load(Ordering::SeqCst)));
    // The ring has the event, so the one behind is past its sleep and looks
    // for the progress of the one in front.
    let looks = chain.looks.load(Ordering::SeqCst);
    assert!(within(DEADLINE, || {
        chain.looks.load(Ordering::SeqCst) >= looks + 2
    }));

    chain.behind_barrier.alert();
    let stopped = within(DEADLINE / 10, || chain.behind.is_finished());
    go.store(true, Ordering::SeqCst);
    let handled = chain.handled.clone();
    chain.stop();
    assert!(stopped, "the alerted consumer went on looking");
    assert_eq!(handled.load(Ordering::SeqCst), 0);
}

/// A sequencer that counts how often its published sequences are asked for.
#[cfg(any(feature = "std", not(feature = "no-std")))]
struct Looked {
    inner: MultiProducerSequencer,
    looks: AtomicUsize,
}

#[cfg(any(feature = "std", not(feature = "no-std")))]
impl Sequencer for Looked {
    fn next(&self) -> i64 {
        self.inner.next()
    }

    fn publish(&self, sequence: i64) {
        self.inner.publish(sequence);
    }

    fn get_cursor(&self) -> i64 {
        self.inner.get_cursor()
    }

    fn add_gating_sequences(&self, sequences: Vec<Arc<Sequence>>) {
        self.inner.add_gating_sequences(sequences);
    }

    fn get_highest_published_sequence(&self, next_sequence: i64, available_sequence: i64) -> i64 {
        self.looks.fetch_add(1, Ordering::SeqCst);
        self.inner
            .get_highest_published_sequence(next_sequence, available_sequence)
    }
}

/// With `std` only: without it the blocking strategy has nothing to sleep
/// on, and `wait_hook.rs` checks that it yields.
#[test]
#[cfg(any(feature = "std", not(feature = "no-std")))]
#[cfg_attr(miri, ignore)] // threads and a condition variable
fn a_blocking_consumer_sleeps_while_its_event_is_written() {
    let wait: Arc<dyn WaitStrategy> = Arc::new(BlockingWaitStrategy::new());
    let sequencer = Arc::new(Looked {
        inner: MultiProducerSequencer::new(4, wait.clone()),
        looks: AtomicUsize::new(0),
    });
    let barrier = Arc::new(ProcessingSequenceBarrier::new(
        wait,
        sequencer.clone(),
        sequencer.clone(),
    ));

    // Claimed, and not published until the consumer has waited for a while.
    assert_eq!(sequencer.next(), 0);
    let consumer = thread::spawn({
        let barrier = barrier.clone();
        move || {
            loop {
                match barrier.wait_for(0) {
                    Ok(available) if available >= 0 => return available,
                    Ok(_) => {}
                    Err(AlertException) => panic!("nobody alerted the barrier"),
                }
            }
        }
    });
    assert!(
        within(DEADLINE, || sequencer.looks.load(Ordering::SeqCst) >= 2),
        "the consumer never looked for its event"
    );
    thread::sleep(WINDOW);
    // The barrier's look, the look before the sleep, and one for each wake
    // without a signal, which is rare.
    let looks = sequencer.looks.load(Ordering::SeqCst);
    sequencer.publish(0);
    assert!(within(DEADLINE, || consumer.is_finished()));
    assert_eq!(consumer.join().unwrap(), 0);
    assert!(
        looks < 50,
        "the consumer asked {looks} times for an event that was still written"
    );
}

/// Answers the sequence asked for once the cursor is one short of it: one
/// sequence too many. After an alert it answers as the crate's own do.
struct Ahead;

impl WaitStrategy for Ahead {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        loop {
            let alerted = barrier.is_alerted();
            let available = dependent.get_cursor();
            if available >= sequence {
                return Ok(available);
            }
            if alerted {
                return Err(AlertException);
            }
            if available + 1 == sequence {
                return Ok(sequence);
            }
            thread::yield_now();
        }
    }

    fn signal_all_when_blocking(&self) {}
}

#[test]
fn an_answer_that_is_too_high_is_cut_at_the_cursor() {
    let wait: Arc<dyn WaitStrategy> = Arc::new(Ahead);
    for many in [false, true] {
        let sequencer: Arc<dyn Sequencer> = if many {
            Arc::new(MultiProducerSequencer::new(4, wait.clone()))
        } else {
            Arc::new(SingleProducerSequencer::new(4, wait.clone()))
        };
        let barrier =
            ProcessingSequenceBarrier::new(wait.clone(), sequencer.clone(), sequencer.clone());
        assert_eq!(barrier.wait_for(0).ok(), Some(-1), "many: {many}");
        assert_eq!(sequencer.next(), 0);
        sequencer.publish(0);
        assert_eq!(barrier.wait_for(0).ok(), Some(0), "many: {many}");
        assert_eq!(barrier.wait_for(1).ok(), Some(0), "many: {many}");
    }
}

#[test]
fn an_answer_that_is_too_high_is_cut_at_the_consumer_in_front() {
    let wait: Arc<dyn WaitStrategy> = Arc::new(Ahead);
    let sequencer: Arc<dyn Sequencer> = Arc::new(SingleProducerSequencer::new(4, wait.clone()));
    let front = Arc::new(Sequence::new(-1));
    let barrier = ProcessingSequenceBarrier::new(
        wait,
        Arc::new(Progress {
            of: front.clone(),
            looks: Arc::new(AtomicUsize::new(0)),
        }),
        sequencer.clone(),
    );
    for _ in 0..2 {
        let sequence = sequencer.next();
        sequencer.publish(sequence);
    }
    // Two events are published and the consumer in front is done with none.
    assert_eq!(barrier.wait_for(0).ok(), Some(-1));
    front.set(0);
    assert_eq!(barrier.wait_for(0).ok(), Some(0));
    assert_eq!(barrier.wait_for(1).ok(), Some(0));
}

/// Records the highest sequence its handler was given.
struct Seen(Arc<AtomicI64>);

impl EventHandler<u64> for Seen {
    fn on_event(&self, _event: &u64, sequence: u64, _end_of_batch: bool) {
        self.0.fetch_max(sequence as i64, Ordering::SeqCst);
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn no_handler_gets_an_event_that_is_still_written() {
    let seen = Arc::new(AtomicI64::new(-1));
    let mut disruptor = Disruptor::builder(|| 0_u64)
        .buffer_size(4)
        .wait_strategy(Ahead)
        .build();
    disruptor.handle_events_with(Seen(seen.clone()));
    let mut producer = start::start(disruptor);

    producer.publish(|event| *event = 1);
    assert!(within(DEADLINE, || seen.load(Ordering::SeqCst) == 0));
    let early = AtomicBool::new(false);
    producer.publish(|event| {
        // The consumer asks for this event now, and its strategy says yes.
        early.store(
            within(WINDOW, || seen.load(Ordering::SeqCst) == 1),
            Ordering::SeqCst,
        );
        *event = 2;
    });
    assert!(within(DEADLINE, || seen.load(Ordering::SeqCst) == 1));
    drop(producer);
    assert!(
        !early.load(Ordering::SeqCst),
        "a handler was given an event while its publish was writing it"
    );
}

/// What a strategy may try on the sequencers it is handed.
#[derive(Clone, Copy, Debug)]
enum Try {
    Next,
    Publish,
    Gate,
    Read,
}

struct Meddler {
    tries: Try,
    /// What `Read` got from the ring's sequencer.
    read: AtomicI64,
}

impl WaitStrategy for Meddler {
    fn wait_for(
        &self,
        sequence: i64,
        cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        _barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        match self.tries {
            Try::Next => drop(cursor.next()),
            Try::Publish => dependent.publish(sequence),
            Try::Gate => cursor.add_gating_sequences(vec![Arc::new(Sequence::new(i64::MAX))]),
            Try::Read => self.read.store(
                cursor.get_highest_published_sequence(0, cursor.get_cursor()),
                Ordering::SeqCst,
            ),
        }
        Ok(sequence)
    }

    fn signal_all_when_blocking(&self) {}
}

#[test]
fn a_strategy_can_only_read_the_sequencers_it_is_handed() {
    for tries in [Try::Next, Try::Publish, Try::Gate, Try::Read] {
        let wait = Arc::new(Meddler {
            tries,
            read: AtomicI64::new(i64::MIN),
        });
        let sequencer: Arc<dyn Sequencer> = Arc::new(SingleProducerSequencer::new(
            4,
            Arc::new(BusySpinWaitStrategy),
        ));
        let barrier =
            ProcessingSequenceBarrier::new(wait.clone(), sequencer.clone(), sequencer.clone());
        assert_eq!(sequencer.next(), 0);
        sequencer.publish(0);

        let answer = catch_unwind(AssertUnwindSafe(|| barrier.wait_for(1)));
        if matches!(tries, Try::Read) {
            // Read through, and its answer cut: sequence 1 is not published.
            assert_eq!(wait.read.load(Ordering::SeqCst), 0);
            assert_eq!(answer.unwrap().ok(), Some(0));
        } else {
            let panic = answer.expect_err("the strategy changed a sequencer");
            assert_eq!(
                panic.downcast_ref::<&str>().copied(),
                Some("a wait strategy can only read the sequencers it is handed"),
                "{tries:?}"
            );
        }
        // Nothing was claimed, published or gated behind the ring's back.
        assert_eq!(sequencer.get_cursor(), 0, "{tries:?}");
        assert_eq!(sequencer.next(), 1, "{tries:?}");
    }
}
