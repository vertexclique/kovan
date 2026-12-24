//! Futures polled by hand.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::Instant;

/// A waker that counts its wakes, and unparks the thread that made it.
#[derive(Debug)]
pub struct CountingWaker {
    wakes: AtomicUsize,
    thread: Thread,
}

impl CountingWaker {
    /// A waker of this thread with no wake yet.
    pub fn new() -> Arc<CountingWaker> {
        Arc::new(CountingWaker {
            wakes: AtomicUsize::new(0),
            thread: thread::current(),
        })
    }

    /// How often it was woken.
    pub fn wakes(&self) -> usize {
        self.wakes.load(Ordering::SeqCst)
    }
}

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.thread.unpark();
    }
}

/// Polls `future` once with `waker`.
pub fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

/// Runs `future`, polling it again only when its waker was woken. `None` at the deadline.
pub fn block_on<F: Future>(future: F, deadline: Instant) -> Option<F::Output> {
    let mut future = pin!(future);
    let counting = CountingWaker::new();
    let waker = Waker::from(Arc::clone(&counting));
    loop {
        let seen = counting.wakes();
        if let Poll::Ready(output) = poll_once(future.as_mut(), &waker) {
            return Some(output);
        }
        while counting.wakes() == seen {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            thread::park_timeout(left);
        }
    }
}
