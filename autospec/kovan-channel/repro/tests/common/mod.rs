//! What the reproductions share: a waker that counts its wakes, an executor that polls a
//! future only when it was woken, and a call that is given up at a deadline.

#![allow(dead_code)]

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

/// How long a test waits for something that should take microseconds.
pub const DEADLINE: Duration = Duration::from_secs(20);

/// A waker that counts its wakes and does nothing else.
#[derive(Default)]
pub struct Count(AtomicUsize);

impl Count {
    pub fn new() -> (Arc<Self>, Waker) {
        let count = Arc::new(Self::default());
        (count.clone(), Waker::from(count))
    }

    pub fn wakes(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Polls `future` once with `waker`.
pub fn poll<F: Future + ?Sized>(future: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(waker))
}

struct Unpark {
    thread: thread::Thread,
    woken: AtomicUsize,
}

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.woken.fetch_add(1, Ordering::SeqCst);
        self.thread.unpark();
    }
}

/// Runs `future` on this thread and polls it only when its waker was woken since the last
/// poll, as an executor may. `None`: no wake came before the deadline.
pub fn block_on<F: Future + ?Sized>(
    mut future: Pin<&mut F>,
    deadline: Instant,
) -> Option<F::Output> {
    let unpark = Arc::new(Unpark {
        thread: thread::current(),
        woken: AtomicUsize::new(1),
    });
    let waker = Waker::from(unpark.clone());
    loop {
        if unpark.woken.swap(0, Ordering::SeqCst) > 0 {
            if let Poll::Ready(output) = poll(future.as_mut(), &waker) {
                return Some(output);
            }
            continue;
        }
        let now = Instant::now();
        if now >= deadline {
            return None;
        }
        thread::park_timeout(deadline - now);
    }
}

/// Runs `call` on a thread of its own. `None`: it did not return within `limit` (the thread is
/// left behind).
pub fn within<R: Send + 'static>(
    limit: Duration,
    call: impl FnOnce() -> R + Send + 'static,
) -> Option<R> {
    let (tx, rx) = mpsc::channel();
    let t = thread::spawn(move || {
        let _ = tx.send(call());
    });
    match rx.recv_timeout(limit) {
        Ok(result) => {
            t.join()
                .expect("the call's thread panicked after it returned");
            Some(result)
        }
        Err(mpsc::RecvTimeoutError::Timeout) => None,
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(t.join().expect_err("the call returned nothing"))
        }
    }
}
