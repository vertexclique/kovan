//! The scenarios of the disruptor: through the facade, and through the raw API for what the
//! facade cannot do (several producers, a consumer behind another).

use kovan_queue::autospec;
use kovan_queue::disruptor::{
    BatchEventProcessor, BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor, EventHandler,
    MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequence, Sequencer,
    SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::thread::{self, JoinHandle};

pub struct Event {
    pub v: u64,
}

struct Handler {
    /// The event this handler panics at.
    panics_at: Option<i64>,
}

impl EventHandler<Event> for Handler {
    fn on_event(&self, event: &Event, sequence: u64, _end_of_batch: bool) {
        if self.panics_at == Some(sequence as i64) {
            autospec::op("HandlerPanics", format_args!(",\"seq\":{sequence}"));
            panic!("the handler of this scenario panics");
        }
        std::hint::black_box(event.v);
    }
}

/// What the trace says about its run. `breaks`: the invariants that a finding breaks in it.
struct About {
    n: usize,
    producers: usize,
    consumers: usize,
    chain: bool,
    multi: bool,
    blocking: bool,
    over: bool,
    breaks: &'static [&'static str],
}

impl About {
    fn text(&self) -> String {
        let names = |p: &str, numbers: RangeInclusive<usize>| {
            crate::list(&numbers.map(|i| format!("{p}{i}")).collect::<Vec<_>>())
        };
        // In a chain the second consumer is behind the first and gates alone.
        let (behind, gating) = match self.chain {
            true => (2..=2, 2..=2),
            false => (1..=0, 1..=self.consumers),
        };
        format!(
            "{{\"module\":\"disruptor\",\"producers\":{},\"consumers\":{},\"n\":{},\"multi\":{},\
             \"blocking\":{},\"behind\":{},\"gating\":{},\"stage\":{},\"over\":{},\"breaks\":{}}}",
            names("p", 1..=self.producers),
            names("c", 1..=self.consumers),
            self.n,
            self.multi,
            self.blocking,
            names("c", behind),
            names("c", gating),
            self.chain,
            self.over,
            crate::list(self.breaks)
        )
    }
}

/// One producer and `consumers` handlers through the facade, then the producer's drop. The
/// first handler panics at the event `panics_at`.
pub fn facade<W: WaitStrategy + 'static>(
    n: usize,
    consumers: usize,
    strategy: W,
    blocking: bool,
    events: u64,
    panics_at: Option<i64>,
) -> String {
    let mut d = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(n)
        .wait_strategy(strategy)
        .build();
    for c in 1..=consumers {
        d.handle_events_with(Handler {
            panics_at: panics_at.filter(|_| c == 1),
        });
    }
    autospec::thread("p1");
    let mut producer = d.start();
    for v in 1..=events {
        producer.publish(|event| event.v = v);
    }
    drop(producer);
    let about = About {
        n,
        producers: 1,
        consumers,
        chain: false,
        multi: false,
        blocking,
        over: false,
        breaks: &[],
    };
    about.text()
}

/// The dependent sequencer of a consumer behind another one: how far that one got.
struct Behind(Arc<Sequence>);

impl Sequencer for Behind {
    fn next(&self) -> i64 {
        unreachable!("only the ring's sequencer hands out sequences")
    }

    fn publish(&self, _sequence: i64) {}

    fn get_cursor(&self) -> i64 {
        self.0.get()
    }

    fn add_gating_sequences(&self, _sequences: Vec<Arc<Sequence>>) {}

    fn get_highest_published_sequence(&self, _next: i64, available: i64) -> i64 {
        available
    }
}

/// A disruptor put together from the raw API, with its consumers running.
pub struct Raw {
    ring: Arc<RingBuffer<Event>>,
    barriers: Vec<Arc<ProcessingSequenceBarrier>>,
    threads: Vec<Option<JoinHandle<()>>>,
    about: About,
}

impl Raw {
    /// `consumers` side by side.
    pub fn new(
        n: usize,
        producers: usize,
        consumers: usize,
        strategy: Arc<dyn WaitStrategy>,
        blocking: bool,
    ) -> Self {
        Self::build(n, producers, consumers, strategy, blocking, false, "")
    }

    /// Two consumers, the second behind the first. Only the second gates the ring, and they
    /// are stopped one after the other. The first waits before each step recorded as `stall`.
    pub fn chain(
        n: usize,
        strategy: Arc<dyn WaitStrategy>,
        blocking: bool,
        stall: &'static str,
    ) -> Self {
        Self::build(n, 1, 2, strategy, blocking, true, stall)
    }

    fn build(
        n: usize,
        producers: usize,
        consumers: usize,
        strategy: Arc<dyn WaitStrategy>,
        blocking: bool,
        chain: bool,
        stall: &'static str,
    ) -> Self {
        let multi = producers > 1;
        let sequencer: Arc<dyn Sequencer> = if multi {
            Arc::new(MultiProducerSequencer::new(n, strategy.clone()))
        } else {
            Arc::new(SingleProducerSequencer::new(n, strategy.clone()))
        };
        let ring = Arc::new(RingBuffer::new(|| Event { v: 0 }, n, sequencer.clone()));
        let (mut barriers, mut sequences, mut threads) = (Vec::new(), Vec::new(), Vec::new());
        for c in 1..=consumers {
            let dependent = match sequences.first() {
                Some(first) if chain => Arc::new(Behind(Arc::clone(first))) as Arc<dyn Sequencer>,
                _ => sequencer.clone(),
            };
            let barrier = Arc::new(ProcessingSequenceBarrier::new(
                strategy.clone(),
                dependent,
                sequencer.clone(),
            ));
            let handler = Arc::new(Handler { panics_at: None });
            let processor = BatchEventProcessor::new(ring.clone(), barrier.clone(), handler);
            barriers.push(barrier);
            sequences.push(processor.get_sequence());
            threads.push(Some(thread::spawn(move || {
                autospec::thread(&format!("c{c}"));
                if c == 1 {
                    autospec::stall_at(stall);
                }
                processor.run();
            })));
        }
        ring.add_gating_sequences(sequences.split_off(usize::from(chain)));
        let about = About {
            n,
            producers,
            consumers,
            chain,
            multi,
            blocking,
            over: false,
            breaks: &[],
        };
        Self {
            ring,
            barriers,
            threads,
            about,
        }
    }

    /// The run may break these invariants, because of a finding.
    pub fn breaks(mut self, invariants: &'static [&'static str]) -> Self {
        self.about.breaks = invariants;
        self
    }

    /// The strategy answers one sequence more than there is.
    pub fn over(mut self) -> Self {
        self.about.over = true;
        self
    }

    pub fn claim(&self) -> i64 {
        autospec::op("PublishStart", format_args!(""));
        self.ring.next()
    }

    pub fn write_and_publish(&self, sequence: i64, v: u64) {
        let start = autospec::start("Write");
        // SAFETY: this thread claimed the sequence and has not published it. (Where a
        // scenario breaks NoSlotRace this is not enough: that is its finding.)
        unsafe { self.ring.get_unchecked_mut(sequence).v = v };
        let end = autospec::now();
        autospec::emit(
            "Write",
            start,
            end,
            format_args!(",\"seq\":{sequence},\"v\":{v}"),
        );
        self.ring.publish(sequence);
    }

    pub fn publish(&self, v: u64) {
        self.write_and_publish(self.claim(), v);
    }

    /// Names the calling thread the one that stops the consumers.
    pub fn close_start(&self) {
        autospec::thread("m");
        autospec::op("CloseStart", format_args!(""));
    }

    pub fn alert(&self, c: usize) {
        autospec::set_index(c);
        self.barriers[c - 1].alert();
    }

    fn join(&mut self, c: usize) {
        let start = autospec::start("CloseJoin");
        let thread = self.threads[c - 1].take().expect("joined once");
        thread.join().expect("no handler panics");
        autospec::emit(
            "CloseJoin",
            start,
            autospec::now(),
            format_args!(",\"k\":{c}"),
        );
    }

    /// Joins the consumers, which were alerted.
    pub fn join_all(mut self) -> String {
        (1..=self.threads.len()).for_each(|c| self.join(c));
        self.about.text()
    }

    /// Stops the consumers: all at once, or in a chain one after the other.
    pub fn close(mut self) -> String {
        self.close_start();
        for c in 1..=self.threads.len() {
            self.alert(c);
            if self.about.chain {
                self.join(c);
            }
        }
        if self.about.chain {
            self.about.text()
        } else {
            self.join_all()
        }
    }
}

/// Each producer publishes `events`, then the consumers are stopped.
fn raw(raw: Raw, events: u64) -> String {
    crate::together("p", raw.about.producers, |p| {
        (1..=events).for_each(|i| raw.publish(p as u64 * 1000 + i));
    });
    raw.close()
}

pub fn run(scenario: &str) -> Option<String> {
    let yielding = || Arc::new(YieldingWaitStrategy);
    let blocking = || Arc::new(BlockingWaitStrategy::new());
    Some(match scenario {
        "disruptor_spin" => facade(4, 2, BusySpinWaitStrategy, false, 16, None),
        "disruptor_yield" => facade(2, 3, YieldingWaitStrategy, false, 10, None),
        "disruptor_block" => facade(2, 2, BlockingWaitStrategy::new(), true, 10, None),
        "disruptor_size1" => facade(1, 2, BusySpinWaitStrategy, false, 10, None),
        "disruptor_multi" => raw(Raw::new(4, 2, 2, yielding(), false), 8),
        // D-9: the strategy answers for an event that is claimed and not published.
        "disruptor_multi_block" => raw(
            Raw::new(4, 2, 2, blocking(), true).breaks(&["BlockingSleeps"]),
            6,
        ),
        "disruptor_chain" => raw(Raw::chain(2, yielding(), false, ""), 12),
        // D-5: the consumer behind sleeps on while the one in front finishes the last event.
        "disruptor_chain_block" => raw(
            Raw::chain(4, blocking(), true, "Handle").breaks(&["NoLostWakeup"]),
            4,
        ),
        _ => return crate::findings::run(scenario),
    })
}
