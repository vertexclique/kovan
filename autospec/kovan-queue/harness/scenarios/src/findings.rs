//! Runs that take the paths of the findings (`autospec/kovan-queue/confirmed-bugs.md`), as far
//! as such a run has an end: one that hangs for good leaves no trace to validate.

use crate::disruptor::{Raw, facade};
use crate::together;
use kovan_queue::autospec;
use kovan_queue::disruptor::{
    AlertException, ProcessingSequenceBarrier, Sequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

/// D-7: a strategy, in safe code, that answers one sequence more than there is.
struct Ahead;

impl WaitStrategy for Ahead {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        let look = |event: &str| {
            let start = autospec::start(event);
            let at = dependent.get_cursor();
            autospec::emit(event, start, autospec::now(), format_args!(",\"seq\":{at}"));
            at
        };
        loop {
            let start = autospec::start("SpinAlert");
            let alerted = barrier.is_alerted();
            let end = autospec::now();
            autospec::emit(
                "SpinAlert",
                start,
                end,
                format_args!(",\"alerted\":{alerted}"),
            );
            if alerted {
                let left = look("AfterAlert");
                return if left >= sequence {
                    Ok(left)
                } else {
                    Err(AlertException)
                };
            }
            let answer = look("SpinCursor") + 1;
            if answer >= sequence {
                return Ok(answer);
            }
        }
    }

    fn signal_all_when_blocking(&self) {}
}

fn one_consumer(producers: usize) -> Raw {
    Raw::new(4, producers, 1, Arc::new(YieldingWaitStrategy), false)
}

/// D-4: the consumer is alerted while a claimed sequence is not published. It runs on, at full
/// speed, until the sequence is published after all.
fn alerted_behind_a_claim() -> String {
    let raw = one_consumer(2).breaks(&["AlertStops"]);
    let claimed = Barrier::new(2);
    thread::scope(|s| {
        let (raw, claimed) = (&raw, &claimed);
        let first = s.spawn(move || {
            autospec::thread("p1");
            (1..=2).for_each(|i| raw.publish(1000 + i));
        });
        first.join().expect("two events are published");
        let second = s.spawn(move || {
            autospec::thread("p2");
            let sequence = raw.claim();
            claimed.wait();
            thread::sleep(Duration::from_millis(1));
            raw.write_and_publish(sequence, 2001);
        });
        claimed.wait();
        raw.close_start();
        raw.alert(1);
        second.join().expect("the event is published after all");
    });
    raw.join_all()
}

/// D-11: two producers and no consumer. The first holds its claim until the second has come
/// round to the same slot.
fn nobody_gates() -> String {
    let raw = Raw::new(2, 2, 0, Arc::new(YieldingWaitStrategy), false).breaks(&["NoSlotRace"]);
    let (claimed, round) = (Barrier::new(2), Barrier::new(2));
    together("p", 2, |p| {
        if p == 1 {
            let sequence = raw.claim();
            claimed.wait();
            round.wait();
            raw.write_and_publish(sequence, 1001);
        } else {
            claimed.wait();
            (1..=5).for_each(|i| raw.publish(2000 + i));
            round.wait();
        }
    });
    raw.close()
}

/// A claim that is not published makes the slot available as it was, with the next publish.
const UNWRITTEN: &[&str] = &["EventIntact", "OnlyPublished"];

/// The remark under D-4: one producer claims a sequence and gives it up.
fn claim_given_up() -> String {
    let raw = one_consumer(1).breaks(UNWRITTEN);
    together("p", 1, |_| {
        raw.publish(1001);
        raw.claim();
        autospec::op("Abandon", format_args!(""));
        (2..=5).for_each(|i| raw.publish(1000 + i));
    });
    raw.close()
}

/// Keeps a thread ID from a thread-local's destructor: such a section "keeps the reservation
/// and the ID for the rest of the process" (`kovan::Guard`'s docs).
struct Keep;

impl Drop for Keep {
    fn drop(&mut self) {
        std::mem::forget(kovan::pin());
    }
}

thread_local! {
    static KEEP: Keep = const { Keep };
}

/// D-3: a publish panics between its claim and its write, because no thread ID is left; the
/// caller catches the panic, and publishes again once there is one.
fn claim_panics() -> String {
    // This thread has an ID from here on.
    drop(kovan::pin());
    // The IDs kovan can hand out (`kovan/src/slot.rs`), but for this thread's and the last.
    for _ in 0..65_536 - 2 {
        let keeper = thread::spawn(|| {
            // Registered before kovan's own thread-local, so destroyed after it.
            KEEP.with(|_| {});
            drop(kovan::pin());
        });
        keeper.join().expect("an ID is left");
    }
    let raw = one_consumer(1).breaks(UNWRITTEN);
    let (held, tried) = (Barrier::new(2), Barrier::new(2));
    thread::scope(|s| {
        let last = s.spawn(|| {
            drop(kovan::pin());
            held.wait();
            tried.wait();
        });
        held.wait();
        let (raw, tried) = (&raw, &tried);
        let producer = s.spawn(move || {
            autospec::thread("p1");
            let claim = catch_unwind(AssertUnwindSafe(|| raw.claim()));
            assert!(claim.is_err(), "an ID was left");
            autospec::op("ClaimPanics", format_args!(""));
            tried.wait();
            last.join().expect("it only waited");
            (1..=4).for_each(|i| raw.publish(1000 + i));
        });
        producer.join().expect("the other events are published");
    });
    raw.close()
}

pub fn run(scenario: &str) -> Option<String> {
    // The panics of the scenarios are expected, and the trace tells of them.
    if matches!(
        scenario,
        "disruptor_handler_panic" | "disruptor_claim_panic"
    ) {
        std::panic::set_hook(Box::new(|_| {}));
    }
    Some(match scenario {
        // D-2: the consumer's thread ends, and nobody is told. The ring is large enough for
        // the events, or the producer would wait for good.
        "disruptor_handler_panic" => facade(4, 2, YieldingWaitStrategy, false, 4, Some(1)),
        "disruptor_claim_panic" => claim_panics(),
        "disruptor_late_publish" => alerted_behind_a_claim(),
        "disruptor_give_up" => claim_given_up(),
        "disruptor_over_answer" => {
            let raw = Raw::new(4, 1, 1, Arc::new(Ahead), false).over().breaks(&[
                "NoSlotRace",
                "EventIntact",
                "OnlyPublished",
            ]);
            together("p", 1, |_| (1..=8).for_each(|i| raw.publish(1000 + i)));
            raw.close()
        }
        "disruptor_no_gate" => nobody_gates(),
        _ => return None,
    })
}
