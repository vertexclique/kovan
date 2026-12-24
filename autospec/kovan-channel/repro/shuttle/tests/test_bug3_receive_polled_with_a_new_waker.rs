//! CH-3: a `recv_async` polled again with another waker can lose its wakeup.
//!
//! The future is polled once with a waker that wakes nobody (what a `now_or_never` does), then
//! awaited. A send wakes the first waker between the second poll's look at its signal and
//! its store of the new waker, another receiver takes the value, and the second poll answers
//! `Pending` with nothing registered: the next value wakes nobody. The seed is fixed: with
//! `--test-threads 1` every run takes the same schedules (side by side the tests share kovan's
//! state, and each run takes others).

use kovan_channel::unbounded;
use shuttle::scheduler::PctScheduler;
use shuttle::{Runner, future, thread};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

const RUNS: usize = 200_000;
const SEED: u64 = 1;

fn check(case: fn()) {
    Runner::new(
        PctScheduler::new_from_seed(SEED, 5, RUNS),
        Default::default(),
    )
    .run(case);
}

struct Nobody;

impl Wake for Nobody {
    fn wake(self: Arc<Self>) {}
}

/// A receive awaited beside another receiver; whatever the other takes is sent once more, so
/// a value for the awaited receive always comes. `first_poll`: poll it once before.
fn a_receive_beside_another(first_poll: bool) {
    let (tx, rx) = unbounded::<u32>();
    let (tx2, rx2) = (tx.clone(), rx.clone());
    let awaited = thread::spawn(move || {
        let mut receive = Box::pin(rx.recv_async());
        if first_poll {
            let nobody = Waker::from(Arc::new(Nobody));
            if receive
                .as_mut()
                .poll(&mut Context::from_waker(&nobody))
                .is_ready()
            {
                return;
            }
        }
        assert!(future::block_on(receive).is_some());
    });
    let other = thread::spawn(move || rx2.try_recv());
    let sender = thread::spawn(move || tx.send(1));
    sender.join().unwrap();
    if other.join().unwrap().is_some() {
        tx2.send(2);
    }
    awaited.join().unwrap();
    drop(tx2);
}

#[test]
fn a_receive_polled_with_a_new_waker_is_woken_by_the_next_value() {
    check(|| a_receive_beside_another(true));
}

#[test]
fn control_a_receive_polled_with_one_waker_is_woken_by_the_next_value() {
    check(|| a_receive_beside_another(false));
}
