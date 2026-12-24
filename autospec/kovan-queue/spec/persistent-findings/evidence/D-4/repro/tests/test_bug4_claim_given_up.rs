//! D-4: with the many-producer sequencer, a consumer whose barrier is alerted does not stop if a
//! sequence was claimed and is never published. It is told that events are left, finds none it
//! can read, and asks again, for good.
//!
//! `after_alert`: "What a waiter for `sequence` answers once its barrier is alerted: the events
//! published before the alert, if any is left, else the alert."
//! `ProcessingSequenceBarrier::alert`: "Alerts the barrier, causing waiters to wake up."

mod common;

use common::{Event, LONG, Log, cpu_time, this_thread};
use kovan_queue::disruptor::{
    BatchEventProcessor, MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequencer,
    SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

/// One event is published, the next sequence is claimed and, if `publish_it`, published. Then
/// the consumer is alerted. Does it stop, and how many events did it handle?
fn alerted_consumer_stops(many: bool, publish_it: bool) -> (bool, usize) {
    let strategy: Arc<dyn WaitStrategy> = Arc::new(YieldingWaitStrategy);
    let sequencer: Arc<dyn Sequencer> = if many {
        Arc::new(MultiProducerSequencer::new(8, strategy.clone()))
    } else {
        Arc::new(SingleProducerSequencer::new(8, strategy.clone()))
    };
    let ring = Arc::new(RingBuffer::new(|| Event { v: 0 }, 8, sequencer.clone()));
    let barrier = Arc::new(ProcessingSequenceBarrier::new(
        strategy,
        sequencer.clone(),
        sequencer,
    ));
    let log = Log::default();
    let consumer = BatchEventProcessor::new(ring.clone(), barrier.clone(), Arc::new(log.clone()));
    ring.add_gating_sequences(vec![consumer.get_sequence()]);
    let (tell, told) = mpsc::channel();
    thread::spawn(move || {
        tell.send(this_thread()).unwrap();
        consumer.run();
        let _ = tell.send(this_thread());
    });
    let thread = told.recv().unwrap();

    ring.publish(ring.next());
    let claimed = ring.next();
    if publish_it {
        ring.publish(claimed);
    }
    barrier.alert();
    let stopped = told.recv_timeout(LONG).is_ok();
    if !stopped {
        let before = cpu_time(&thread);
        thread::sleep(LONG);
        println!(
            "the alerted consumer runs on: it used {:?} of processor time in the next {LONG:?}",
            cpu_time(&thread) - before
        );
    }
    (stopped, log.seen().len())
}

#[test]
fn an_alerted_consumer_stops_although_a_claimed_sequence_was_given_up() {
    let (stopped, handled) = alerted_consumer_stops(true, false);
    println!("stopped: {stopped}; it handled {handled} of 1 published events");
    assert!(stopped, "the alerted consumer did not stop");
    assert_eq!(handled, 1, "it stopped before the event published");
}

#[test]
fn control_an_alerted_consumer_stops_when_every_claim_was_published() {
    assert_eq!(alerted_consumer_stops(true, true), (true, 2));
}

#[test]
fn control_an_alerted_consumer_of_the_single_producer_sequencer_stops() {
    assert_eq!(alerted_consumer_stops(false, false), (true, 1));
}
