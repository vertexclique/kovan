//! How soon shuttle meets CH-2, and whether a candidate fix leaves it open: nine cases on one
//! `bounded(0)`, five seeds each, SCHEDULES schedules a seed (100,000 by default). Prints for
//! each seed the schedule that hung, or how many were run and did not. It passes either way:
//! `run.sh` shows the changes side by side.

use kovan_channel::bounded;
use shuttle::scheduler::PctScheduler;
use shuttle::{Runner, future, thread};
use std::panic::catch_unwind;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many values each sender sends, how many receivers take them all, whether every other
/// sender is a task, and the depth of the scheduler.
type Case = (&'static [u32], u32, bool, usize);

const CASES: [Case; 9] = [
    (&[1, 1], 1, false, 5),
    (&[1, 1], 1, true, 5),
    (&[1, 1, 1], 1, false, 5),
    (&[1, 1, 1], 1, true, 5),
    (&[1, 1, 1], 2, false, 5),
    (&[1, 1, 1, 1], 2, true, 5),
    (&[2, 1], 1, false, 3),
    (&[2, 1], 1, false, 5),
    (&[2, 1], 1, false, 8),
];

/// Schedules begun with the present seed.
static BEGUN: AtomicUsize = AtomicUsize::new(0);

fn run((sends, receivers, tasks, _): Case) {
    BEGUN.fetch_add(1, Ordering::Relaxed);
    let (tx, rx) = bounded::<u32>(0);
    let mut threads = Vec::new();
    for (sender, &values) in sends.iter().enumerate() {
        let tx = tx.clone();
        threads.push(thread::spawn(move || {
            (0..values).for_each(|v| {
                if tasks && sender % 2 == 0 {
                    future::block_on(tx.send_async(v))
                } else {
                    tx.send(v)
                }
            })
        }));
    }
    for receiver in 0..receivers {
        let rx = rx.clone();
        let takes = (sends.iter().sum::<u32>() + receiver) / receivers;
        threads.push(thread::spawn(move || {
            (0..takes).for_each(|_| assert!(rx.recv().is_some()))
        }));
    }
    threads.into_iter().for_each(|t| t.join().unwrap());
    // A handle of each kind lives until here, so no end of the channel wakes a send.
    drop((tx, rx));
}

fn first_hang(case: Case, seed: u64, schedules: usize) -> String {
    BEGUN.store(0, Ordering::Relaxed);
    let ended = catch_unwind(|| {
        let scheduler = PctScheduler::new_from_seed(seed, case.3, schedules);
        Runner::new(scheduler, Default::default()).run(move || run(case))
    });
    let begun = BEGUN.load(Ordering::Relaxed);
    let Err(why) = ended else {
        return format!("none in {begun}");
    };
    let why = why.downcast_ref::<String>().map_or("", |s| s);
    assert!(why.contains("deadlock"), "not a hang: {why}");
    format!("hangs at {begun}")
}

#[test]
fn seeds() {
    let schedules = std::env::var("SCHEDULES").map_or(100_000, |n| n.parse().unwrap());
    for case in CASES {
        let (sends, receivers, tasks, depth) = case;
        let hangs: Vec<_> = (1..=5).map(|s| first_hang(case, s, schedules)).collect();
        println!(
            "\nSEEDS senders of {sends:?} values{}, {receivers} receiver(s), depth {depth}: {}",
            if tasks { ", every other a task" } else { "" },
            hangs.join(", ")
        );
    }
}
