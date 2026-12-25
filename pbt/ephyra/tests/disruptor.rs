//! The disruptor.
//!
//! What is checked, and where kovan-queue says so:
//!
//! - Disruptor: every handler is handed every event published, in order, under consecutive
//!   sequence numbers, before the producer's drop returns, with every wait strategy and any
//!   ring size (`tests/disruptor_shutdown.rs` states it for a fixed run).

use ephyra::prelude::*;
use kovan_pbt_ephyra::serial;
use kovan_queue::disruptor::{
    BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor, EventHandler, YieldingWaitStrategy,
};
use std::sync::{Arc, Mutex};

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

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 200)]
fn every_handler_of_a_disruptor_is_handed_every_event_in_order(pipeline: Pipeline) {
    let _serial = serial();
    let builder = Disruptor::<Event>::builder(|| Event { data: 0 }).buffer_size(pipeline.ring);
    let builder = match pipeline.wait {
        Wait::BusySpin => builder.wait_strategy(BusySpinWaitStrategy),
        Wait::Yielding => builder.wait_strategy(YieldingWaitStrategy),
        Wait::Blocking => builder.wait_strategy(BlockingWaitStrategy::new()),
    };
    let builder = if pipeline.multi_producer {
        builder.multi_producer()
    } else {
        builder.single_producer()
    };
    let mut disruptor = builder.build();
    let handed: Vec<_> = (0..pipeline.handlers)
        .map(|_| Arc::new(Mutex::new(Vec::new())))
        .collect();
    for record in &handed {
        disruptor.handle_events_with(Recorder(Arc::clone(record)));
    }

    let mut producer = disruptor.start();
    for data in &pipeline.events {
        producer.publish(|event| event.data = *data);
    }
    // The drop alerts the consumers and joins them: all they were owed is handed by then.
    drop(producer);

    let published: Vec<(u64, u64)> = (0u64..).zip(pipeline.events.iter().copied()).collect();
    for (handler, record) in handed.iter().enumerate() {
        let record = record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(
            *record, published,
            "handler {handler} of {}",
            pipeline.handlers
        );
    }
}
