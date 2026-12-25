//! CH-2 on real threads, as a stress: the window is between two adjacent instructions of the
//! receive, so a run may well end without it (`shuttle/tests/` has the reproduction). Many
//! groups of two senders and one receiver on `bounded(0)`; in every round each sender sends one
//! value, the receiver takes both, and both sends have to return.
//!
//! Not run by `cargo test`: `SECONDS=120 cargo test --release --test
//! stress_bug2_rendezvous_on_real_threads -- --ignored --nocapture`.

use kovan_channel::bounded;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// How long a send may take to return once its value was taken.
const LIMIT: Duration = Duration::from_secs(10);

#[test]
#[ignore = "runs for SECONDS seconds, 60 by default"]
fn every_rendezvous_send_returns_once_its_value_is_taken() {
    let seconds = std::env::var("SECONDS").map_or(60, |s| s.parse().unwrap());
    let end = Instant::now() + Duration::from_secs(seconds);
    let groups = 2 * thread::available_parallelism().map_or(8, |n| n.get());
    let (stuck, rounds) = (AtomicBool::new(false), AtomicU64::new(0));
    thread::scope(|scope| {
        for _ in 0..groups {
            scope.spawn(|| {
                let (tx, rx) = bounded::<u64>(0);
                let (began, returned) = (AtomicU64::new(0), AtomicU64::new(0));
                thread::scope(|group| {
                    for sender in 0..2 {
                        let tx = tx.clone();
                        let (began, returned) = (&began, &returned);
                        group.spawn(move || {
                            for round in 1.. {
                                while began.load(Ordering::Acquire) < round {
                                    thread::yield_now();
                                }
                                if began.load(Ordering::Acquire) == u64::MAX {
                                    return;
                                }
                                tx.send(sender);
                                returned.fetch_add(1, Ordering::Release);
                            }
                        });
                    }
                    let mut round = 0;
                    while Instant::now() < end && !stuck.load(Ordering::Relaxed) {
                        round += 1;
                        began.store(round, Ordering::Release);
                        assert!(rx.recv().is_some() && rx.recv().is_some());
                        let limit = Instant::now() + LIMIT;
                        while returned.load(Ordering::Acquire) < 2 * round {
                            if Instant::now() >= limit {
                                stuck.store(true, Ordering::Relaxed);
                                break;
                            }
                            thread::yield_now();
                        }
                    }
                    rounds.fetch_add(round, Ordering::Relaxed);
                    began.store(u64::MAX, Ordering::Release);
                    // The end of the receivers is what frees a send that was left behind.
                    drop(rx);
                });
            });
        }
    });
    println!(
        "{groups} groups, {} rounds in {seconds} s",
        rounds.into_inner()
    );
    assert!(
        !stuck.into_inner(),
        "a send had not returned {LIMIT:?} after its value was taken"
    );
}
