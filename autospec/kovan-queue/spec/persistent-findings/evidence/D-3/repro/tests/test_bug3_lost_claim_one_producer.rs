//! D-3, one producer: `publish` claims its sequence before it loads the list of gating
//! sequences. That load pins, which panics when no thread ID is left. If the caller catches the
//! panic, the claimed sequence is never published by anybody, and the next `publish` hands the
//! handlers an event that nobody wrote.
//!
//! `Producer::publish`: "the consumers read every sequence in order, so one claimed and never
//! published would stop them".

mod common;

use common::{Event, Log, MAX_IDS, is_no_id, keep_ids, message};
use kovan_queue::disruptor::{Disruptor, YieldingWaitStrategy};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

/// Publishes 1 here, 2 on a thread that may find no ID left, and 3 here. What was published, and
/// what the handler got.
fn three_publishes(ids_left: bool) -> (Vec<u64>, Vec<u64>) {
    let log = Log::default();
    let mut disruptor = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(8)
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
    drop(producer); // hands every event left to the handler
    (published, log.seen())
}

#[test]
fn a_handler_gets_only_the_events_that_were_published() {
    // Control: the same calls with IDs left.
    assert_eq!(three_publishes(true), (vec![1, 2, 3], vec![1, 2, 3]));

    let (published, got) = three_publishes(false);
    println!("published: {published:?}; the handler got: {got:?}");
    assert_eq!(
        got, published,
        "the handler got an event that nobody published"
    );
}
