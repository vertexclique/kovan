//! cost steps <loads> <stores> <transactions>: one thread runs a transaction that loads so many
//! variables and stores so many of them, so often. Counted from outside (steps.c).
//!
//! cost apart <threads> <engines>: the threads share the engines and no variable. Each adds to
//! its own for a second. Prints millions of transactions a second.
use kovan_stm::{Stm, TVar};
use std::hint::black_box;
use std::sync::Barrier;
use std::time::{Duration, Instant};

/// A value with its cache lines to itself.
#[repr(align(128))]
struct Alone<T>(T);

fn steps(loads: usize, stores: usize, transactions: usize) {
    let stm = Stm::new();
    let vars: Vec<TVar<u64>> = (0..8).map(|n| stm.tvar(n)).collect();
    for _ in 0..transactions {
        black_box(stm.atomically(|tx| {
            let mut sum = 0;
            for var in &vars[..loads] {
                sum += tx.load(var)?;
            }
            for var in &vars[..stores] {
                tx.store(var, sum)?;
            }
            Ok(sum)
        }));
    }
}

fn apart(threads: usize, engines: usize) {
    let engines: Vec<_> = (0..engines).map(|_| Alone(Stm::new())).collect();
    let start = Barrier::new(threads);
    let done: u64 = std::thread::scope(|s| {
        let threads: Vec<_> = (0..threads)
            .map(|t| {
                let (stm, start) = (&engines[t % engines.len()].0, &start);
                s.spawn(move || {
                    let own = stm.tvar(0u64);
                    start.wait();
                    let (from, mut done) = (Instant::now(), 0);
                    while from.elapsed() < Duration::from_secs(1) {
                        for _ in 0..1000 {
                            stm.atomically(|tx| {
                                let n = tx.load(&own)?;
                                tx.store(&own, n + 1)
                            });
                        }
                        done += 1000;
                    }
                    done
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    println!("{:.1}", done as f64 / 1e6);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let n = |i: usize| args[i].parse().expect("a number");
    match args[0].as_str() {
        "steps" => steps(n(1), n(2), n(3)),
        _ => apart(n(1), n(2)),
    }
}
