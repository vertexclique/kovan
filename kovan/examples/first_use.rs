//! The first use of kovan in a process and in a thread, one workload a run, for an
//! instruction count: `.github/workflows/first-use.sh` runs each under cachegrind and takes
//! the count of the workload that does nothing from its count.
//!
//! `first_use <workload>`, the workload one of:
//!
//! - `none`: nothing, the process alone.
//! - `pin`: one outermost `pin()` and the drop of its guard. In a process that is the first
//!   use: it makes the global table, the first page of slots and the thread's handle.
//! - `retire`: `pin`, then an `Atom` made, stored to once (the value it held is retired) and
//!   dropped, and a `flush()`.
//! - `idle`: eight threads one after the other, each doing nothing.
//! - `threads`: eight threads one after the other, each one `pin()` and its drop: a thread's
//!   first use, and the exit that gives its slots back.

use std::hint::black_box;

/// Threads `idle` and `threads` run, one after the other.
const THREADS: usize = 8;

fn pin_once() {
    let guard = kovan::pin();
    black_box(&guard);
    drop(guard);
}

fn in_turn(work: fn()) {
    for _ in 0..THREADS {
        std::thread::spawn(work)
            .join()
            .expect("the thread ran to its end");
    }
}

fn main() {
    let workload = std::env::args().nth(1).unwrap_or_default();
    match workload.as_str() {
        "none" => {}
        "pin" => pin_once(),
        "retire" => {
            pin_once();
            let atom = kovan::Atom::new(1_u64);
            atom.store(2);
            black_box(atom.load_clone());
            drop(atom);
            kovan::flush();
        }
        "idle" => in_turn(|| {}),
        "threads" => in_turn(pin_once),
        other => {
            eprintln!("first_use: unknown workload {other:?}: none, pin, retire, idle or threads");
            std::process::exit(2);
        }
    }
}
