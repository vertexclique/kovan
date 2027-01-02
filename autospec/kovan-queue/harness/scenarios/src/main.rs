//! Scenarios for the trace validation: each runs the instrumented copy of kovan-queue in one
//! process and writes its trace.
//!
//! Usage: `kovan-queue-autospec-harness <scenario> <directory> <seed>`.
//!
//! The recorder is a module of the copy (`kovan_queue::autospec`); the crate itself records
//! the events of its operations. A scenario names its threads, says what each call answered,
//! and records the few steps that the raw disruptor API leaves to its user.

mod disruptor;
mod findings;

use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::autospec;
use kovan_queue::seg_queue::{AUTOSPEC_CELLS, SegQueue, TryPopError};
use std::sync::Barrier;
use std::thread;
use std::time::Duration;

/// A JSON list of names.
fn list(names: &[impl AsRef<str>]) -> String {
    let quoted: Vec<_> = names
        .iter()
        .map(|n| format!("\"{}\"", n.as_ref()))
        .collect();
    format!("[{}]", quoted.join(","))
}

/// What a call answered.
fn answer(what: &str, v: u64) {
    autospec::op("Returned", format_args!(",\"r\":\"{what}\",\"v\":{v}"));
}

/// Runs `body` on `n` threads that start together, named by `letter` and their number.
fn together(letter: &str, n: usize, body: impl Fn(usize) + Sync) {
    let go = Barrier::new(n);
    thread::scope(|s| {
        let spawn = |t| {
            let (go, body) = (&go, &body);
            s.spawn(move || {
                autospec::thread(&format!("{letter}{t}"));
                go.wait();
                body(t);
            })
        };
        // Joined one by one: a scope ends before its threads' exits do, where kovan may free
        // segments and the recorder makes its last entry.
        let threads: Vec<_> = (1..=n).map(spawn).collect();
        for t in threads {
            t.join().expect("the thread ends");
        }
    });
}

fn push(q: &ArrayQueue<u64>, v: u64) {
    match q.push(v) {
        Ok(()) => answer("ok", 0),
        Err(back) => answer("full", back),
    }
}

fn pop(q: &ArrayQueue<u64>) {
    match q.pop() {
        Some(v) => answer("some", v),
        None => answer("none", 0),
    }
}

/// `pushers` threads push `ops` values each, `poppers` pop as often, `askers` ask is_empty
/// and is_full; then the queue is dropped with what is left in it.
fn array(
    cap: usize,
    start: usize,
    pushers: usize,
    poppers: usize,
    askers: usize,
    ops: u64,
) -> String {
    let q = ArrayQueue::<u64>::autospec_at(cap, start);
    together("t", pushers + poppers + askers, |t| {
        for n in 1..=ops {
            if t <= pushers {
                push(&q, t as u64 * 1000 + n);
            } else if t <= pushers + poppers {
                pop(&q);
            } else if n % 2 == 0 {
                answer(if q.is_empty() { "true" } else { "false" }, 0);
            } else {
                answer(if q.is_full() { "true" } else { "false" }, 0);
            }
        }
    });
    drop_array(q, start, askers > 0)
}

/// D-1: one thread pushes and pops in turn, so that a queue of two slots is never full, and
/// another asks whether it is, with a wait between its two loads.
fn array_never_full() -> String {
    let q = ArrayQueue::<u64>::autospec_at(2, 0);
    together("t", 2, |t| {
        if t == 1 {
            for v in 1..=16 {
                push(&q, v);
                thread::sleep(Duration::from_micros(40));
                pop(&q);
            }
        } else {
            autospec::stall_at("IsFullSecond");
            for _ in 0..12 {
                answer(if q.is_full() { "true" } else { "false" }, 0);
            }
        }
    });
    drop_array(q, 0, true)
}

/// The queue is dropped with what is left in it. `asked`: a thread asked `is_full`.
fn drop_array(q: ArrayQueue<u64>, start: usize, asked: bool) -> String {
    let cap = q.capacity();
    autospec::thread("t0");
    drop(q);
    autospec::op("Dropped", format_args!(""));
    // D-1: `is_full` can answer true for a queue that was never full.
    let breaks = if asked { &["IsFullTruthful"][..] } else { &[] };
    format!(
        "{{\"module\":\"array\",\"cap\":{cap},\"start\":{},\"breaks\":{}}}",
        start & 0xffff,
        list(breaks)
    )
}

#[derive(Clone, Copy)]
enum Role {
    Push,
    Pop,
    TryPop,
    Ask,
}

/// One thread a role, `ops` calls each, on a queue whose first segment has the id `id` and
/// `taken` cells already used. A popping thread hands its retired segments to kovan now and
/// then (`flush`), so that some are freed while the run goes on.
/// The first thread waits before each step recorded as `stall`, and the others between calls,
/// so that they come by while it waits.
fn seg_stalled(stall: &'static str, id: u64, taken: usize, roles: &[Role], ops: u64) -> String {
    let q = SegQueue::<u64>::autospec_at(id, taken);
    together("t", roles.len(), |t| {
        if t == 1 {
            autospec::stall_at(stall);
        }
        let paced = t > 1 && !stall.is_empty();
        for n in 1..=ops {
            if paced {
                thread::sleep(Duration::from_micros(60));
            }
            match roles[t - 1] {
                Role::Push => {
                    q.push(t as u64 * 1000 + n);
                    answer("ok", 0);
                }
                Role::Pop => match q.pop() {
                    Some(v) => answer("some", v),
                    None => answer("none", 0),
                },
                Role::TryPop => match q.try_pop() {
                    Ok(v) => answer("some", v),
                    Err(TryPopError::Empty) => answer("none", 0),
                    Err(TryPopError::Busy) => answer("busy", 0),
                },
                Role::Ask if n % 2 == 0 => {
                    answer(if q.is_empty() { "true" } else { "false" }, 0);
                }
                Role::Ask => answer("len", q.len() as u64),
            }
            if matches!(roles[t - 1], Role::Pop | Role::TryPop) && n % 4 == 0 {
                kovan::flush();
            }
        }
    });
    autospec::thread("t0");
    drop(q);
    kovan::flush();
    format!(
        "{{\"module\":\"seg\",\"k\":{AUTOSPEC_CELLS},\"start\":{},\"idx\":{taken},\"nodes\":{},\
         \"breaks\":[]}}",
        id & 0xffff,
        autospec::segments()
    )
}

fn seg(id: u64, taken: usize, roles: &[Role], ops: u64) -> String {
    seg_stalled("", id, taken, roles, ops)
}

fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(scenario), Some(dir), Some(seed)) = (args.next(), args.next(), args.next()) else {
        eprintln!("usage: kovan-queue-autospec-harness <scenario> <directory> <seed>");
        std::process::exit(2);
    };
    autospec::init(seed.parse().expect("the seed is a number"));
    use Role::{Ask, Pop, Push, TryPop};
    // The last ids before the segment ids wrap (they are counted modulo 2^44).
    let end = (1 << 44) - 3;
    let config = match scenario.as_str() {
        "array_cap1" => array(1, 0, 2, 1, 0, 14),
        "array_cap2" => array(2, 0, 2, 2, 0, 12),
        "array_cap4" => array(4, 0, 1, 2, 1, 16),
        "array_never_full" => array_never_full(),
        "array_wrap" => array(2, 0usize.wrapping_sub(8), 2, 1, 0, 14),
        "seg_full" => seg(0, 26, &[Push, Push, Pop, Pop], 12),
        "seg_full_try" => seg(0, 28, &[Push, Push, TryPop], 12),
        "seg_small" => seg(0, 0, &[Push, Push, Pop, Pop], 10),
        "seg_small_try" => seg(0, 1, &[Push, Pop, TryPop], 12),
        "seg_small_ask" => seg(0, 0, &[Push, Pop, Ask], 12),
        "seg_small_wrap" => seg(end, 0, &[Push, Push, Pop], 10),
        "seg_small_push" => seg(0, 0, &[Push, Push, Push, Pop], 6),
        // The tail pointer stays behind the tail word; a claim is made past the last cell and
        // no segment linked yet; a cell is claimed and not written.
        "seg_small_pointer" => seg_stalled("AdvancePointer", 0, 0, &[Push, Pop, Pop], 10),
        "seg_small_link" => seg_stalled("PushLink", 0, 0, &[Push, Pop, TryPop, Ask], 10),
        "seg_small_write" => seg_stalled("PushWrite", 0, 0, &[Push, TryPop, Ask, Pop], 8),
        other => disruptor::run(other).unwrap_or_else(|| {
            eprintln!("unknown scenario {other}");
            std::process::exit(2);
        }),
    };
    autospec::dump(&dir, &config).expect("the trace is written");
}
