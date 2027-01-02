//! D-3, the many-producer sequencer: as in the file for one producer, a `publish` that panics
//! for want of a thread ID leaves a sequence claimed and never published. No consumer passes it:
//! the events after it are never handled, and the producer's drop never returns.
//!
//! `Producer`: "When dropped, alerts all consumer barriers and joins the consumer threads,
//! ensuring a clean shutdown of the disruptor pipeline."

mod common;

use common::{Event, LONG, Log, MAX_IDS, is_no_id, keep_ids, message, soon, within};
use kovan_queue::disruptor::{Disruptor, YieldingWaitStrategy};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

/// Publishes 1 here, 2 on a thread that may find no ID left, and 3 here, then drops the
/// producer. Was every published event handled, and did the drop return?
fn three_publishes(ids_left: bool) -> (bool, bool) {
    let log = Log::default();
    let mut disruptor = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(8)
        .multi_producer()
        .wait_strategy(YieldingWaitStrategy)
        .build();
    disruptor.handle_events_with(log.clone());
    let mut producer = disruptor.start();
    producer.publish(|event| event.v = 1); // this thread has an ID from here on

    if !ids_left {
        keep_ids(MAX_IDS - 1);
    }
    let (mut producer, second) = thread::spawn(move || {
        let second = catch_unwind(AssertUnwindSafe(|| producer.publish(|event| event.v = 2)));
        (producer, second)
    })
    .join()
    .unwrap();
    assert_eq!(second.is_ok(), ids_left);
    let published = match second.map_err(message) {
        Ok(()) => vec![1, 2, 3],
        Err(m) => {
            assert!(is_no_id(&m), "another panic: {m}");
            vec![1, 3]
        }
    };
    producer.publish(|event| event.v = 3);
    let handled = soon(|| log.seen() == published);
    let ended = within(LONG, move || drop(producer)).is_some();
    println!(
        "published: {published:?}; the handler got: {:?}; the drop returned: {ended}",
        log.seen()
    );
    (handled, ended)
}

#[test]
fn events_are_handled_and_the_drop_returns_after_a_caught_panic() {
    // Control: the same calls with IDs left.
    assert_eq!(three_publishes(true), (true, true));

    assert_eq!(
        three_publishes(false),
        (true, true),
        "an event was not handled, or the producer's drop did not return"
    );
}
