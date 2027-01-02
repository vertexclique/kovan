//! Transactions per second of threads that each load and store a variable of their own:
//! first with an engine a thread, then with one engine for all of them.
//!
//! ```sh
//! cargo run --release -p kovan-stm --example engines [threads] [transactions a thread]
//! ```

use kovan_stm::{Stm, TVar};
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

const RUNS: usize = 9;

fn run(threads: usize, txns: u64, engine_a_thread: bool) -> f64 {
    let shared = Stm::new();
    let start = Barrier::new(threads + 1);
    let began = thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                let own = Stm::new();
                let stm = if engine_a_thread { &own } else { &shared };
                let var = TVar::new(0u64);
                start.wait();
                for _ in 0..txns {
                    stm.atomically(|tx| {
                        let x = tx.load(&var)?;
                        tx.store(&var, x + 1)
                    });
                }
            });
        }
        start.wait();
        Instant::now()
    });
    // The scope has joined every thread.
    (threads as u64 * txns) as f64 / began.elapsed().as_secs_f64()
}

fn main() {
    let mut args = std::env::args().skip(1).map(|a| a.parse::<u64>());
    let threads = match args.next() {
        Some(n) => n.expect("the number of threads is a number") as usize,
        None => 8,
    };
    let txns = match args.next() {
        Some(n) => n.expect("the number of transactions is a number"),
        None => 1_000_000,
    };
    for (name, engine_a_thread) in [("an engine a thread", true), ("one engine", false)] {
        let mut rates: Vec<f64> = (0..RUNS)
            .map(|_| run(threads, txns, engine_a_thread))
            .collect();
        rates.sort_by(f64::total_cmp);
        println!(
            "{name}: {:.0} txn/s median of {RUNS} ({:.0} to {:.0}), {threads} threads",
            rates[RUNS / 2],
            rates[0],
            rates[RUNS - 1]
        );
    }
}
