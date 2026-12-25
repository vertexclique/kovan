//! CH-3 on real threads: a `recv_async` polled again with another waker, while a value is sent
//! and another receiver takes it, is not woken by the next value. The same under a scheduler
//! that searches the interleavings: `shuttle/tests/test_bug3_receive_polled_with_a_new_waker.rs`.

mod common;

use common::{Count, poll};
use kovan_channel::unbounded;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::Poll;
use std::thread;

const ROUNDS: u32 = 3_000_000;
/// Not a value of a round.
const LAST: u32 = u32::MAX;

fn wait_for(word: &AtomicU32, round: u32) {
    let mut spins = 0;
    while word.load(Ordering::Acquire) != round {
        spins += 1;
        if spins % 1_000 == 0 {
            thread::yield_now();
        }
        std::hint::spin_loop();
    }
}

fn pause(turns: u32) {
    (0..turns).for_each(|_| std::hint::spin_loop());
}

/// Plays rounds until one loses a wakeup, and returns that round. In each, a receive is polled
/// once and waits; then, at the same time, it is polled a second time, a value is sent and
/// another receiver tries to take it. If the receive still waits, and every wake of its waker
/// was answered with a poll, one more value has to wake that waker.
fn first_lost_wakeup(new_waker: bool) -> Option<u32> {
    let (tx, rx) = unbounded::<u32>();
    let (sender, other) = (tx.clone(), rx.clone());
    // The rounds that began, whose send returned, and whose value was taken.
    let (began, sent, taken) = (AtomicU32::new(0), AtomicU32::new(0), AtomicU32::new(0));
    thread::scope(|scope| {
        scope.spawn(|| {
            for round in 1.. {
                wait_for(&began, round);
                if sent.load(Ordering::Relaxed) == LAST {
                    return;
                }
                pause(round % 9);
                sender.send(round);
                sent.store(round, Ordering::Release);
            }
        });
        scope.spawn(|| {
            while sent.load(Ordering::Relaxed) != LAST {
                if taken.load(Ordering::Acquire) < began.load(Ordering::Acquire) {
                    if let Some(round) = other.try_recv() {
                        taken.store(round, Ordering::Release);
                    }
                }
                std::hint::spin_loop();
            }
        });
        let mut lost = None;
        for round in 1..ROUNDS {
            let mut receive = pin!(rx.recv_async());
            let (first, first_waker) = Count::new();
            assert!(poll(receive.as_mut(), &first_waker).is_pending());
            let (woken, waker) = if new_waker {
                Count::new()
            } else {
                (first, first_waker)
            };
            began.store(round, Ordering::Release);
            pause(round / 9 % 17);
            let mut answer = poll(receive.as_mut(), &waker);
            if answer.is_ready() {
                taken.store(round, Ordering::Release);
            }
            wait_for(&taken, round);
            wait_for(&sent, round);
            let mut polled = 0;
            while answer.is_pending() && woken.wakes() > polled {
                polled = woken.wakes();
                answer = poll(receive.as_mut(), &waker);
            }
            if answer.is_ready() {
                continue;
            }
            tx.send(LAST);
            if woken.wakes() == polled {
                lost = Some(round);
            }
            assert_eq!(poll(receive.as_mut(), &waker), Poll::Ready(Some(LAST)));
            if lost.is_some() {
                break;
            }
        }
        sent.store(LAST, Ordering::Relaxed);
        began.fetch_add(1, Ordering::Release);
        lost
    })
}

#[test]
fn a_receive_polled_with_a_new_waker_is_woken_by_the_next_value() {
    let lost = first_lost_wakeup(true);
    assert_eq!(
        lost, None,
        "in this round a value was sent to a receive that waits, and its waker was not woken"
    );
}

#[test]
fn control_a_receive_polled_with_one_waker_is_woken_by_the_next_value() {
    assert_eq!(first_lost_wakeup(false), None);
}
