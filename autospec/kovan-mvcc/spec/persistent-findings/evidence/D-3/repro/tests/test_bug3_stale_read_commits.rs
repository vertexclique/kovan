//! D-3: a Serializable transaction commits although a value it read was replaced by a commit
//! below its own, when the one that replaced it runs at the default level and has its commit
//! timestamp and no record yet, or commits between the validation and the commit timestamp.
//!
//! `IsolationLevel::Serializable`: "SI + detection of serialization anomalies (write skew
//! prevention)". The crate's own tests expect it to detect writes of default-level transactions
//! (`tests/isolation_levels.rs`, `tests/model_findings.rs`).

mod common;

use common::{Serial, one_of_each};
use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;
use std::cell::OnceCell;
use std::time::{Duration, Instant};

#[test]
fn serializable_transactions_have_a_serial_order() {
    let seen = one_of_each(READ_COMMITTED);
    println!("{seen:?}");
    assert!(
        seen.has_a_serial_order(),
        "no order of the three transactions explains what they answered: {seen:?}"
    );
}

/// The other window: all of U, and then R's `begin`, between T's validation and T's commit
/// timestamp. One thread runs the three; for T its timestamp service takes that long.
#[test]
fn a_commit_between_the_validation_and_its_timestamp_is_seen() {
    let db: &KovanMVCC = Box::leak(Box::new(on_a_device()));
    let r: &OnceCell<_> = Box::leak(Box::new(OnceCell::new()));
    let mut t = db.begin_with_isolation(SERIALIZABLE);
    let t_saw_u = t.read("a").expect("no lock").is_some();
    t.write("b", b"new".to_vec()).expect("buffered");
    when("before get_timestamp()", || {
        put(db, "a", "new").expect("no rival writes a");
        assert!(r.set(db.begin_with_isolation(SERIALIZABLE)).is_ok());
    });
    let t = t.commit().ok();
    let r = r.get().expect("T asked for a timestamp");
    let saw = |key: &str| r.read(key).expect("no lock").is_some();
    let seen = Serial {
        t,
        t_saw_u,
        r_saw_u: saw("a"),
        r_saw_t: saw("b"),
    };
    println!("{seen:?}");
    assert!(
        seen.has_a_serial_order(),
        "no order of the three transactions explains what they answered: {seen:?}"
    );
}

/// The same three on the crate's own oracle and storage, started together, with no help from
/// a test's oracle. The writer writes 64 keys, so that its records take a while.
#[test]
fn serializable_transactions_have_a_serial_order_under_load() {
    const KEYS: usize = 64;
    const ROUNDS: usize = 1000;
    let (start, mut rounds, mut broken) = (Instant::now(), 0, 0);
    while start.elapsed() < Duration::from_secs(10) {
        // A new database now and then keeps the memory of the run small.
        let db = &KovanMVCC::new();
        let gate = &Gate::new(3);
        // How late the second and the third leave the gate, in turns of an empty loop.
        let late = |round: usize, step: usize| {
            for _ in 0..(round * step) % 4096 {
                std::hint::spin_loop();
            }
        };
        let (read, saw) = std::thread::scope(|s| {
            s.spawn(move || {
                for round in 0..ROUNDS {
                    let mut txn = db.begin();
                    for key in 0..KEYS {
                        let key = format!("a{round}-{key}");
                        txn.write(key, b"new".to_vec()).expect("buffered");
                    }
                    gate.pass();
                    txn.commit().expect("no rival writes these keys");
                }
            });
            let t = s.spawn(move || {
                let commit = |round| {
                    let mut txn = db.begin_with_isolation(SERIALIZABLE);
                    let a = txn.read(format!("a{round}-{}", round % KEYS));
                    txn.write(format!("b{round}"), b"new".to_vec())
                        .expect("buffered");
                    gate.pass();
                    late(round, 61);
                    (a.expect("no lock yet").is_some(), txn.commit().ok())
                };
                (0..ROUNDS).map(commit).collect::<Vec<_>>()
            });
            let r = s.spawn(move || {
                let look = |round| {
                    gate.pass();
                    late(round, 37);
                    let txn = db.begin_with_isolation(SERIALIZABLE);
                    let a = txn.read(format!("a{round}-{}", round % KEYS));
                    let b = txn.read(format!("b{round}"));
                    Some((a.ok()?.is_some(), b.ok()?.is_some()))
                };
                (0..ROUNDS).map(look).collect::<Vec<_>>()
            });
            let wait = "a transaction's thread panicked";
            (t.join().expect(wait), r.join().expect(wait))
        });
        for ((t_saw_u, t), r) in read.into_iter().zip(saw) {
            let Some((r_saw_u, r_saw_t)) = r else {
                continue;
            };
            let seen = Serial {
                t,
                t_saw_u,
                r_saw_u,
                r_saw_t,
            };
            rounds += 1;
            broken += usize::from(!seen.has_a_serial_order());
        }
    }
    println!("D-3 under load: {broken} of {rounds} rounds have no serial order");
    assert_eq!(
        broken, 0,
        "of {rounds} rounds, {broken} have no serial order"
    );
}
