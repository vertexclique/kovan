//! What a poll of an awaited clock channel (`after`) costs with a runtime's timer installed, for
//! the fix of CH-4: instructions in user mode, and time, each the least of 15 batches.

use kovan_channel::{Instant, after, set_timer};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Waker};
use std::time::Duration;

static TIMERS: AtomicU64 = AtomicU64::new(0);

/// The test's timer: counts the call, and drops the waker.
fn count_timer(_at: Instant, _waker: Waker) {
    TIMERS.fetch_add(1, Ordering::Relaxed);
}

/// Counts the instructions this thread, and the threads it starts from now on, run in user mode.
struct Instructions(i32);

impl Instructions {
    fn new() -> Self {
        // A perf_event_attr: type 0 (hardware), config 1 (instructions).
        let mut attr = [0u64; 16];
        attr[0] = (size_of_val(&attr) as u64) << 32;
        attr[1] = 1;
        // Bits: inherit, exclude_kernel, exclude_hv.
        attr[5] = 1 << 1 | 1 << 5 | 1 << 6;
        // SAFETY: `attr` has the size it states, and lives across the call.
        let fd = unsafe { libc::syscall(libc::SYS_perf_event_open, attr.as_ptr(), 0, -1, -1, 0) };
        Self(fd as i32)
    }

    /// None where the system does not let this process count.
    fn read(&self) -> Option<u64> {
        let mut n = 0u64;
        // SAFETY: reads at most the eight bytes of `n`.
        let got = unsafe { libc::read(self.0, (&raw mut n).cast(), size_of_val(&n)) };
        (got == 8).then_some(n)
    }
}

/// Runs `values(n)` 15 times, and prints the least cost of one of its `n` values.
fn cost(what: &str, n: u64, mut values: impl FnMut(u64)) {
    let counter = Instructions::new();
    let (mut least_ns, mut least) = (u128::MAX, None);
    for _ in 0..15 {
        let (before, start) = (counter.read(), Instant::now());
        values(n);
        least_ns = least_ns.min(start.elapsed().as_nanos());
        let ran = counter.read().zip(before).map(|(now, before)| now - before);
        least = least.into_iter().chain(ran).min();
    }
    let instructions = least.map_or("not counted".into(), |i| {
        format!("{:.1}", i as f64 / n as f64)
    });
    let ns = least_ns as f64 / n as f64;
    println!("\nCOST {what}: {instructions} instructions, {ns:.1} ns");
}

#[test]
fn costs() {
    set_timer(count_timer);
    let mut cx = Context::from_waker(Waker::noop());
    let hour = Duration::from_secs(3600);
    cost("a clock receive polled once before it is due", 100_000, |n| {
        let rx = after(hour);
        for _ in 0..n {
            let mut recv = pin!(rx.recv_async());
            assert!(recv.as_mut().poll(&mut cx).is_pending());
        }
    });
    let polled_once = TIMERS.swap(0, Ordering::Relaxed);
    cost("a clock receive polled again before it is due", 100_000, |n| {
        let rx = after(hour);
        let mut recv = pin!(rx.recv_async());
        for _ in 0..n {
            assert!(recv.as_mut().poll(&mut cx).is_pending());
        }
    });
    // One call a future in the first case, one a batch in the second.
    println!("TIMERS {polled_once} {}", TIMERS.load(Ordering::Relaxed));
}
