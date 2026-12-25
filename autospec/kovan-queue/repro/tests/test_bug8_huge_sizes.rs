//! D-8: a size above half the address space has no next power of two. A build without overflow
//! checks (the release profile) makes it 0: a ring with no slot and a mask of all ones. Without
//! a handler the first publish writes outside of it; with one it waits for good, as a ring with
//! no slot is always full.
//!
//! `DisruptorBuilder::buffer_size`: "Sets the buffer size, rounded up to a power of two (at least
//! one)." A size that cannot be had is refused by a panic elsewhere in the crate and in `Vec`.

mod common;

use common::{Event, LONG, Log, child, is_child, within};
use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::disruptor::{Disruptor, YieldingWaitStrategy};
use std::os::unix::process::ExitStatusExt;
use std::panic::{AssertUnwindSafe, catch_unwind};

const HUGE: usize = usize::MAX;

#[test]
fn a_ring_of_a_size_that_cannot_be_had_is_refused_no_handler() {
    if is_child() {
        let mut producer = Disruptor::builder(|| Event { v: 0 })
            .buffer_size(HUGE)
            .build()
            .start();
        println!("the ring was made");
        producer.publish(|event| event.v = 7);
        println!("the event was written");
        std::process::exit(0);
    }
    let out = child(
        "a_ring_of_a_size_that_cannot_be_had_is_refused_no_handler",
        "",
    );
    let text = String::from_utf8_lossy(&out.stdout);
    println!(
        "the ring was made: {}; the process ended by signal {:?}, code {:?}",
        text.contains("the ring was made"),
        out.status.signal(),
        out.status.code()
    );
    assert!(
        !text.contains("the ring was made"),
        "a ring with no slot was made, and a publish wrote outside of it"
    );
}

#[test]
fn a_ring_of_a_size_that_cannot_be_had_is_refused_one_handler() {
    let started = catch_unwind(|| {
        let mut disruptor = Disruptor::builder(|| Event { v: 0 })
            .buffer_size(HUGE)
            .wait_strategy(YieldingWaitStrategy)
            .build();
        disruptor.handle_events_with(Log::default());
        disruptor.start()
    });
    if let Ok(mut producer) = started {
        let returned = within(LONG, move || producer.publish(|event| event.v = 7)).is_some();
        println!("with a handler: the ring was made: true; the first publish returned: {returned}");
        panic!("a ring with no slot was made");
    }
}

#[test]
fn an_array_queue_of_a_size_that_cannot_be_had_is_refused() {
    let queue = catch_unwind(|| ArrayQueue::<u8>::new(HUGE));
    if let Ok(q) = &queue {
        let push = catch_unwind(AssertUnwindSafe(|| q.push(1)));
        println!(
            "a queue of capacity {} was made; push panicked: {}",
            q.capacity(),
            push.is_err()
        );
    }
    let made = queue.is_ok();
    let dropped = catch_unwind(AssertUnwindSafe(|| drop(queue)));
    println!("its drop panicked: {}", dropped.is_err());
    assert!(!made, "a queue that cannot hold anything was made");
}

#[test]
fn control_a_size_is_rounded_up_to_a_power_of_two() {
    let q = ArrayQueue::<u8>::new(1000);
    assert_eq!(q.capacity(), 1024);
    let mut producer = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(1000)
        .build()
        .start();
    producer.publish(|event| event.v = 7);
}
