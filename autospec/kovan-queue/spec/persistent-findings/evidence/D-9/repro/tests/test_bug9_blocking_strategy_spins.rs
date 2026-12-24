//! D-9: with the many-producer sequencer a consumer waits for the claimed sequence, not for the
//! published one. While an event is claimed and still being written, the blocking strategy
//! answers at once, the barrier finds nothing to read, and the consumer asks again, at full
//! speed.
//!
//! `BlockingWaitStrategy`: "Uses a lock and condition variable. Lowest CPU usage."

mod common;

use common::{Event, cpu_time, this_thread};
use kovan_queue::disruptor::{BlockingWaitStrategy, Disruptor, EventHandler};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// How long one event takes to handle, and to write.
const HANDLE: Duration = Duration::from_millis(50);
const WRITE: Duration = Duration::from_millis(400);

/// Keeps its thread's processor time at the start and at the end of each event.
struct Meter(Arc<Mutex<Vec<(Duration, Duration)>>>);

impl EventHandler<Event> for Meter {
    fn on_event(&self, _event: &Event, _sequence: u64, _end_of_batch: bool) {
        let start = cpu_time(&this_thread());
        thread::sleep(HANDLE);
        self.0
            .lock()
            .unwrap()
            .push((start, cpu_time(&this_thread())));
    }
}

/// The processor time a consumer uses between its first and its second event, while the second
/// is written.
fn time_spent_waiting(many: bool) -> Duration {
    let times = Arc::new(Mutex::new(Vec::new()));
    let builder = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(8)
        .wait_strategy(BlockingWaitStrategy::new());
    let mut disruptor = if many {
        builder.multi_producer().build()
    } else {
        builder.single_producer().build()
    };
    disruptor.handle_events_with(Meter(times.clone()));
    let mut producer = disruptor.start();
    producer.publish(|event| event.v = 1);
    producer.publish(|event| {
        thread::sleep(WRITE);
        event.v = 2;
    });
    drop(producer);
    let times = times.lock().unwrap();
    times[1].0 - times[0].1
}

#[test]
fn a_consumer_of_the_blocking_strategy_sleeps_while_an_event_is_written_many_producers() {
    let spent = time_spent_waiting(true);
    println!("many-producer sequencer: {spent:?} of processor time in a wait of 350 ms");
    assert!(
        spent < WRITE / 10,
        "the consumer used the processor for {spent:?} while it waited"
    );
}

#[test]
fn control_a_consumer_of_the_blocking_strategy_sleeps_while_an_event_is_written_one_producer() {
    let spent = time_spent_waiting(false);
    println!("single-producer sequencer: {spent:?} of processor time in a wait of 350 ms");
    assert!(spent < WRITE / 10);
}
