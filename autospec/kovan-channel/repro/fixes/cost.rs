//! What one value costs on a `bounded(0)`, for the candidate fixes of CH-2: instructions in user
//! mode of all threads of the case, and time, each the least of 15 batches.

use kovan_channel::bounded;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Waker};
use std::thread;
use std::time::Instant;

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
    let mut cx = Context::from_waker(Waker::noop());
    let (tx, rx) = bounded(0);
    cost("a task waits for its value to be taken", 100_000, |n| {
        for v in 0..n {
            let mut send = pin!(tx.send_async(v));
            assert!(send.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.try_recv(), Some(v));
            assert!(send.as_mut().poll(&mut cx).is_ready());
        }
    });
    cost("no send waits", 100_000, |n| {
        for v in 0..n {
            {
                let mut send = pin!(tx.send_async(v));
                assert!(send.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(rx.try_recv(), Some(v));
        }
    });
    cost("a task polled again while it waits", 100_000, |n| {
        for v in 0..n {
            let mut send = pin!(tx.send_async(v));
            assert!(send.as_mut().poll(&mut cx).is_pending());
            assert!(send.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.try_recv(), Some(v));
            assert!(send.as_mut().poll(&mut cx).is_ready());
        }
    });
    let (tx, rx) = bounded(4);
    cost("bounded(4), for comparison", 100_000, |n| {
        (0..n).for_each(|v| {
            tx.send(v);
            assert_eq!(rx.try_recv(), Some(v));
        })
    });
    for senders in [1, 4] {
        cost(
            &format!("{senders} blocking sender(s), one receiver"),
            8_000,
            |n| {
                let (tx, rx) = bounded(0);
                thread::scope(|s| {
                    for _ in 0..senders {
                        s.spawn(|| (0..n / senders).for_each(|v| tx.send(v)));
                    }
                    s.spawn(|| (0..n).for_each(|_| assert!(rx.recv().is_some())));
                });
            },
        );
    }
}
