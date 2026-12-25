//! A task awaiting a channel of `after` or `tick` on a runtime's timer
//! (`set_timer`) is woken through the waker of its latest poll: a poll with
//! another waker before the message is due hands the timer that one, and so
//! does a poll that finds another due time. One test, in a file of its own:
//! the timer is the process's.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_channel::{Instant, after, set_timer, tick};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

static SCHEDULED: Mutex<Vec<Instant>> = Mutex::new(Vec::new());

/// The test's timer: records the due instant, and wakes the waker from a
/// thread of the test's own once it has passed.
fn test_timer(at: Instant, waker: Waker) {
    SCHEDULED.lock().unwrap().push(at);
    thread::spawn(move || {
        let now = Instant::now();
        if at > now {
            thread::sleep(at - now);
        }
        waker.wake();
    });
}

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Count {
    fn waker() -> (Arc<Self>, Waker) {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        (Arc::clone(&count), Waker::from(count))
    }

    fn wakes(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    /// Whether it was woken, within a minute.
    fn woken(&self) -> bool {
        let end = Instant::now() + Duration::from_secs(60);
        while self.wakes() == 0 && Instant::now() < end {
            thread::yield_now();
        }
        self.wakes() != 0
    }
}

fn scheduled() -> Vec<Instant> {
    SCHEDULED.lock().unwrap().clone()
}

#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_clock_receive_is_woken_through_the_waker_of_its_latest_poll() {
    assert!(set_timer(test_timer));

    // Polled with one waker, then with another (a task it moved to, a
    // `now_or_never` before the await): the timer wakes the second.
    let mut attempts = 100;
    let mut kinds = [after as fn(Duration) -> _, tick].into_iter().peekable();
    while let Some(&make) = kinds.peek() {
        let r = make(Duration::from_millis(30));
        SCHEDULED.lock().unwrap().clear();
        let due = r.next_due().expect("a clock channel with no due time");
        let (first, first_waker) = Count::waker();
        let (second, second_waker) = Count::waker();
        let mut fut = pin!(r.recv_async());
        let polls = [
            fut.as_mut().poll(&mut Context::from_waker(&first_waker)),
            fut.as_mut().poll(&mut Context::from_waker(&second_waker)),
            // The same waker again: nothing more scheduled.
            fut.as_mut().poll(&mut Context::from_waker(&second_waker)),
        ];
        if Instant::now() >= due {
            // A loaded machine reached the polls only once the message was
            // due: the case under test never arose, so take a fresh channel.
            assert!(attempts > 1, "every channel came due before its polls");
            attempts -= 1;
            continue;
        }
        assert!(polls.iter().all(Poll::is_pending));
        assert_eq!(scheduled(), vec![due, due], "one timer for each waker");
        assert!(second.woken(), "the waker of the latest poll was not woken");
        assert!(Instant::now() >= due);
        match fut.as_mut().poll(&mut Context::from_waker(&second_waker)) {
            Poll::Ready(Some(at)) => assert_eq!(at, due),
            other => panic!("a due clock answered {other:?}"),
        }
        assert!(first.woken(), "the timer of the first poll");
        kinds.next();
    }

    // The same waker and another due time: a tick another receiver took, so
    // the task's next one is an interval later, and the timer is told.
    let mut attempts = 100;
    loop {
        let r = tick(Duration::from_millis(30));
        SCHEDULED.lock().unwrap().clear();
        let due = r.next_due().expect("a tick with no due time");
        let (woken, waker) = Count::waker();
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(r.recv_async());
        let first = fut.as_mut().poll(&mut cx);
        if Instant::now() >= due {
            assert!(attempts > 1, "every tick came due before its poll");
            attempts -= 1;
            continue;
        }
        assert!(first.is_pending());
        assert!(woken.woken(), "the timer never woke the task");
        // Another receiver is first to the tick.
        assert_eq!(r.try_recv(), Some(due));
        let next = r.next_due().expect("a tick with no due time");
        assert!(next > due);
        if Instant::now() >= next {
            assert!(attempts > 1, "every tick came due before its poll");
            attempts -= 1;
            continue;
        }
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        assert_eq!(scheduled(), vec![due, next], "the next tick has its timer");
        let end = Instant::now() + Duration::from_secs(60);
        while woken.wakes() < 2 && Instant::now() < end {
            thread::yield_now();
        }
        assert_eq!(woken.wakes(), 2, "the timer never woke the task again");
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(Some(at)) => assert_eq!(at, next),
            other => panic!("a due tick answered {other:?}"),
        }
        break;
    }
}
