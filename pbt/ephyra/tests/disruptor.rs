//! The disruptor.
//!
//! What is checked, and where kovan-queue says so:
//!
//! - Disruptor: every handler is handed every event published, in order, under consecutive
//!   sequence numbers, before the producer's drop returns, with every wait strategy and any
//!   ring size (`tests/disruptor_shutdown.rs` states it for a fixed run).
//! - The same with a wait strategy of the program's own that answers more than is published:
//!   a barrier cuts the answer (`tests/disruptor_wait.rs`).
//! - Consumers one behind the other, wired with the raw types: each is handed every event in
//!   order, none before the one in front is done with it, and a ring that fills up goes on,
//!   with every wait strategy (`tests/disruptor_wait.rs`).

use ephyra::prelude::*;
use kovan_pbt_ephyra::{DEADLINE, serial};
use kovan_queue::disruptor::{
    AlertException, BatchEventProcessor, BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor,
    EventHandler, MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequence,
    Sequencer, SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

struct Event {
    data: u64,
}

/// A handler that writes down what it is handed.
struct Recorder(Arc<Mutex<Vec<(u64, u64)>>>);

impl EventHandler<Event> for Recorder {
    fn on_event(&self, event: &Event, sequence: u64, _end_of_batch: bool) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((sequence, event.data));
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Wait {
    BusySpin,
    Yielding,
    Blocking,
}

#[derive(Debug, Clone, Arbitrary)]
struct Pipeline {
    #[ephyra(gen = gens::int(1usize..=40))]
    ring: usize,
    multi_producer: bool,
    wait: Wait,
    #[ephyra(gen = gens::int(1usize..=3))]
    handlers: usize,
    #[ephyra(gen = gens::vec(gens::int(0u64..=u64::MAX)).len(0..=200))]
    events: Vec<u64>,
}

/// A disruptor of `ring` slots and `wait`: every one of `handlers` handlers is handed
/// `events`, in order, before the producer's drop returns.
fn handed_in_order(
    ring: usize,
    multi_producer: bool,
    wait: impl WaitStrategy + 'static,
    handlers: usize,
    events: &[u64],
) {
    let builder = Disruptor::<Event>::builder(|| Event { data: 0 })
        .buffer_size(ring)
        .wait_strategy(wait);
    let builder = if multi_producer {
        builder.multi_producer()
    } else {
        builder.single_producer()
    };
    let mut disruptor = builder.build();
    let handed: Vec<_> = (0..handlers)
        .map(|_| Arc::new(Mutex::new(Vec::new())))
        .collect();
    for record in &handed {
        disruptor.handle_events_with(Recorder(Arc::clone(record)));
    }

    let mut producer = disruptor.start();
    for data in events {
        producer.publish(|event| event.data = *data);
    }
    // The drop alerts the consumers and joins them: all they were owed is handed by then.
    drop(producer);

    let published: Vec<(u64, u64)> = (0u64..).zip(events.iter().copied()).collect();
    for (handler, record) in handed.iter().enumerate() {
        let record = record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(*record, published, "handler {handler} of {handlers}");
    }
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 200)]
fn every_handler_of_a_disruptor_is_handed_every_event_in_order(pipeline: Pipeline) {
    let _serial = serial();
    let Pipeline {
        ring,
        multi_producer,
        wait,
        handlers,
        events,
    } = pipeline;
    match wait {
        Wait::BusySpin => handed_in_order(
            ring,
            multi_producer,
            BusySpinWaitStrategy,
            handlers,
            &events,
        ),
        Wait::Yielding => handed_in_order(
            ring,
            multi_producer,
            YieldingWaitStrategy,
            handlers,
            &events,
        ),
        Wait::Blocking => handed_in_order(
            ring,
            multi_producer,
            BlockingWaitStrategy::new(),
            handlers,
            &events,
        ),
    }
}

/// A wait strategy of the program's own. It waits as the busy-spin strategy does, with a
/// yield, and answers as many sequences more than the cursor it read holds: what a barrier
/// has to cut.
struct Over(i64);

impl WaitStrategy for Over {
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
                return Ok(available + self.0);
            }
            if alerted {
                return Err(AlertException);
            }
            thread::yield_now();
        }
    }

    fn signal_all_when_blocking(&self) {}
}

#[derive(Debug, Clone, Arbitrary)]
struct Overstated {
    #[ephyra(gen = gens::int(1usize..=40))]
    ring: usize,
    multi_producer: bool,
    #[ephyra(gen = gens::int(0i64..=64))]
    over: i64,
    #[ephyra(gen = gens::int(1usize..=3))]
    handlers: usize,
    #[ephyra(gen = gens::vec(gens::int(0u64..=u64::MAX)).len(0..=200))]
    events: Vec<u64>,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 100)]
fn a_wait_strategy_that_answers_too_much_hands_out_what_is_published(pipeline: Overstated) {
    let _serial = serial();
    handed_in_order(
        pipeline.ring,
        pipeline.multi_producer,
        Over(pipeline.over),
        pipeline.handlers,
        &pipeline.events,
    );
}

/// Waits until `done` says so. False when [`DEADLINE`] passed first.
fn in_time(done: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + DEADLINE;
    let mut pause = Duration::from_micros(50);
    while !done() {
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(5));
    }
    true
}

/// The progress of the consumer in front, as the sequencer a barrier depends on.
struct InFront(Arc<Sequence>);

impl Sequencer for InFront {
    fn next(&self) -> i64 {
        unreachable!("a barrier claims nothing")
    }

    fn publish(&self, _sequence: i64) {
        unreachable!("a barrier publishes nothing")
    }

    fn get_cursor(&self) -> i64 {
        self.0.get()
    }

    fn add_gating_sequences(&self, _sequences: Vec<Arc<Sequence>>) {
        unreachable!("a barrier gates nothing")
    }

    fn get_highest_published_sequence(&self, _next: i64, available: i64) -> i64 {
        available
    }
}

/// One consumer of a chain: it writes down what it is handed, and whether the consumer in
/// front was done with each event first.
struct Stage {
    handed: Arc<Mutex<Vec<(u64, u64)>>>,
    /// How many events this consumer is done with.
    done: Arc<AtomicU64>,
    /// The same of the consumer in front, if there is one.
    front: Option<Arc<AtomicU64>>,
    early: Arc<AtomicBool>,
}

impl EventHandler<Event> for Stage {
    fn on_event(&self, event: &Event, sequence: u64, _end_of_batch: bool) {
        if self
            .front
            .as_ref()
            .is_some_and(|front| front.load(Ordering::SeqCst) <= sequence)
        {
            self.early.store(true, Ordering::SeqCst);
        }
        self.handed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((sequence, event.data));
        self.done.store(sequence + 1, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum ChainWait {
    BusySpin,
    Yielding,
    Blocking,
    Over(#[ephyra(gen = gens::int(0i64..=8))] i64),
}

#[derive(Debug, Clone, Arbitrary)]
struct Chain {
    #[ephyra(gen = gens::int(1usize..=8))]
    ring: usize,
    multi_producer: bool,
    wait: ChainWait,
    #[ephyra(gen = gens::int(2usize..=3))]
    stages: usize,
    #[ephyra(gen = gens::vec(gens::int(0u64..=u64::MAX)).len(0..=100))]
    events: Vec<u64>,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 100)]
fn every_consumer_of_a_chain_is_handed_every_event_after_the_one_in_front(chain: Chain) {
    let _serial = serial();
    let wait: Arc<dyn WaitStrategy> = match chain.wait {
        ChainWait::BusySpin => Arc::new(BusySpinWaitStrategy),
        ChainWait::Yielding => Arc::new(YieldingWaitStrategy),
        ChainWait::Blocking => Arc::new(BlockingWaitStrategy::new()),
        ChainWait::Over(over) => Arc::new(Over(over)),
    };
    let sequencer: Arc<dyn Sequencer> = if chain.multi_producer {
        Arc::new(MultiProducerSequencer::new(chain.ring, wait.clone()))
    } else {
        Arc::new(SingleProducerSequencer::new(chain.ring, wait.clone()))
    };
    let ring = Arc::new(RingBuffer::new(
        || Event { data: 0 },
        chain.ring,
        sequencer.clone(),
    ));

    let early = Arc::new(AtomicBool::new(false));
    let mut handed = Vec::new();
    let mut barriers = Vec::new();
    let mut processors = Vec::new();
    let mut front: Option<(Arc<Sequence>, Arc<AtomicU64>)> = None;
    for _ in 0..chain.stages {
        let dependent: Arc<dyn Sequencer> = match &front {
            Some((sequence, _)) => Arc::new(InFront(sequence.clone())),
            None => sequencer.clone(),
        };
        let barrier = Arc::new(ProcessingSequenceBarrier::new(
            wait.clone(),
            dependent,
            sequencer.clone(),
        ));
        let record = Arc::new(Mutex::new(Vec::new()));
        let done = Arc::new(AtomicU64::new(0));
        let processor = BatchEventProcessor::new(
            ring.clone(),
            barrier.clone(),
            Arc::new(Stage {
                handed: record.clone(),
                done: done.clone(),
                front: front.as_ref().map(|(_, done)| done.clone()),
                early: early.clone(),
            }),
        );
        front = Some((processor.get_sequence(), done));
        handed.push(record);
        barriers.push(barrier);
        processors.push(processor);
    }
    // The last consumer is behind every other, so its sequence alone says which slots are
    // free; with every sequence in the list the answer is the same.
    ring.add_gating_sequences(processors.iter().map(|p| p.get_sequence()).collect());
    let consumers: Vec<_> = processors
        .into_iter()
        .map(|processor| thread::spawn(move || processor.run()))
        .collect();

    let producer = thread::spawn({
        let (ring, events) = (ring.clone(), chain.events.clone());
        move || {
            for data in events {
                let sequence = ring.next();
                // SAFETY: the sequence is claimed and not published, so the slot is this
                // thread's alone, and the gate kept the claim until every consumer was done
                // with the slot's last event.
                unsafe { ring.get_unchecked_mut(sequence).data = data };
                ring.publish(sequence);
            }
        }
    });
    let published = in_time(|| producer.is_finished());
    // Stage by stage: a consumer is alerted once the one in front has stopped, so it has
    // what that one handled.
    let mut stopped = published;
    for (barrier, consumer) in barriers.iter().zip(consumers) {
        if !stopped {
            break;
        }
        barrier.alert();
        stopped = in_time(|| consumer.is_finished()) && consumer.join().is_ok();
    }
    assert!(
        published,
        "the producer was still waiting after {DEADLINE:?}"
    );
    assert!(stopped, "a consumer did not stop, or its handler panicked");
    producer.join().expect("the producer panicked");

    assert!(
        !early.load(Ordering::SeqCst),
        "a consumer was handed an event before the one in front was done with it"
    );
    let events: Vec<(u64, u64)> = (0u64..).zip(chain.events.iter().copied()).collect();
    for (stage, record) in handed.iter().enumerate() {
        let record = record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(*record, events, "consumer {stage} of {}", chain.stages);
    }
}
