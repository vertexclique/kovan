//! `Disruptor::start_with`: the program runs the processors. Every published
//! event is handled before the tasks end, `spawn` is called once a handler,
//! and dropping the producer ends the tasks. A start that panics half way
//! ends the tasks it had started.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_queue::disruptor::{BlockingWaitStrategy, Disruptor, EventHandler, YieldingWaitStrategy};
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

struct Event {
    value: u64,
}

/// What one handler saw: the number of events and their sum.
#[derive(Default)]
struct Seen {
    count: AtomicU64,
    sum: AtomicU64,
}

struct Count(Arc<Seen>);

impl EventHandler<Event> for Count {
    fn on_event(&self, event: &Event, _sequence: u64, _end_of_batch: bool) {
        self.0.count.fetch_add(1, Ordering::SeqCst);
        self.0.sum.fetch_add(event.value, Ordering::SeqCst);
    }
}

/// The answer of `run` on a thread of its own, within a minute.
fn within_a_minute<R: Send + 'static>(run: impl FnOnce() -> R + Send + 'static) -> R {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = done_tx.send(run());
    });
    done_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the disruptor did not finish")
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn every_published_event_is_handled_before_the_tasks_end() {
    const EVENTS: u64 = 2_500;
    for multi in [false, true] {
        for blocking in [false, true] {
            let seen = within_a_minute(move || {
                let builder = Disruptor::builder(|| Event { value: 0 }).buffer_size(8);
                let builder = if multi {
                    builder.multi_producer()
                } else {
                    builder.single_producer()
                };
                let builder = if blocking {
                    builder.wait_strategy(BlockingWaitStrategy::new())
                } else {
                    builder.wait_strategy(YieldingWaitStrategy)
                };
                let mut disruptor = builder.build();
                let seen = [Arc::new(Seen::default()), Arc::new(Seen::default())];
                for one in &seen {
                    disruptor.handle_events_with(Count(Arc::clone(one)));
                }
                let mut tasks = Vec::new();
                let mut producer = disruptor.start_with(|run| tasks.push(thread::spawn(run)));
                for value in 1..=EVENTS {
                    producer.publish(|e| e.value = value);
                }
                drop(producer);
                for task in tasks {
                    task.join().expect("a task panicked");
                }
                seen.map(|one| {
                    (
                        one.count.load(Ordering::SeqCst),
                        one.sum.load(Ordering::SeqCst),
                    )
                })
            });
            assert_eq!(
                seen,
                [(EVENTS, EVENTS * (EVENTS + 1) / 2); 2],
                "multi producer {multi}, blocking {blocking}: (count, sum) per handler"
            );
        }
    }
}

#[test]
fn spawn_is_called_once_a_handler() {
    for handlers in [0, 1, 3] {
        let mut disruptor = Disruptor::builder(|| Event { value: 0 }).build();
        for _ in 0..handlers {
            disruptor.handle_events_with(Count(Arc::default()));
        }
        let mut calls = 0;
        // The closures are dropped unrun: nothing is published.
        let producer = disruptor.start_with(|_run| calls += 1);
        drop(producer);
        assert_eq!(calls, handlers);
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn dropping_the_producer_lets_the_tasks_end() {
    within_a_minute(|| {
        let mut disruptor = Disruptor::builder(|| Event { value: 0 })
            .wait_strategy(BlockingWaitStrategy::new())
            .build();
        disruptor.handle_events_with(Count(Arc::default()));
        disruptor.handle_events_with(Count(Arc::default()));
        let mut tasks = Vec::new();
        let producer = disruptor.start_with(|run| tasks.push(thread::spawn(run)));
        drop(producer);
        for task in tasks {
            task.join().expect("a task panicked");
        }
    });
}

/// A `spawn` that fails at the second handler: the first handler's task was
/// started, and nothing the caller holds could end it. It ends, because the
/// start that unwinds alerts it.
#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn a_start_that_panics_half_way_ends_the_tasks_it_started() {
    let ended = within_a_minute(|| {
        // The default wait strategy: a task left running would spin for good.
        let mut disruptor = Disruptor::builder(|| Event { value: 0 }).build();
        let seen = Arc::new(Seen::default());
        disruptor.handle_events_with(Count(Arc::clone(&seen)));
        disruptor.handle_events_with(Count(Arc::clone(&seen)));
        let mut tasks = Vec::new();
        let started = panic::catch_unwind(AssertUnwindSafe(|| {
            disruptor.start_with(|run| {
                if !tasks.is_empty() {
                    panic!("no more tasks");
                }
                tasks.push(thread::spawn(run));
            })
        }));
        assert!(started.is_err(), "the start returned a producer");
        assert_eq!(tasks.len(), 1);
        tasks.into_iter().all(|task| task.join().is_ok())
    });
    assert!(ended, "the task that was started panicked");
}
