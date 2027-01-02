//! A transaction's ID is its own among all transactions that share a storage: equal IDs
//! mean "my own lock". With `std` it is a random UUID. Without, it is one timestamp of the
//! oracle, which the database takes at its first `begin`, and a count.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_mvcc::{InMemoryStorage, KovanMVCC, LocalTimestampOracle};
use std::collections::HashSet;
use std::sync::{Arc, Barrier};
use std::thread;

/// Two databases over one oracle and one storage, each begun on for the first time by
/// several threads at once: no two transactions share an ID.
#[test]
#[cfg_attr(miri, ignore)] // threads, and 1,600 transactions
fn transactions_of_two_databases_begun_at_once_share_no_id() {
    const THREADS: usize = 8;
    const EACH: usize = 200;
    let oracle = Arc::new(LocalTimestampOracle::new());
    let storage = Arc::new(InMemoryStorage::new());
    let dbs: Vec<_> = (0..2)
        .map(|_| {
            Arc::new(KovanMVCC::with_storage_and_oracle(
                storage.clone(),
                oracle.clone(),
            ))
        })
        .collect();
    let start = Arc::new(Barrier::new(THREADS));
    let threads: Vec<_> = (0..THREADS)
        .map(|n| {
            let db = dbs[n % 2].clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                (0..EACH).map(|_| db.begin().txn_id()).collect::<Vec<_>>()
            })
        })
        .collect();
    let mut seen = HashSet::new();
    for thread in threads {
        for id in thread.join().unwrap() {
            assert!(seen.insert(id), "two transactions have the ID {id:#x}");
        }
    }
    assert_eq!(seen.len(), THREADS * EACH);
}

/// Without `std`: the high half of an ID is the database's own timestamp, which no
/// transaction and no other database is answered, and the low half counts.
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[test]
fn an_id_is_the_databases_timestamp_and_a_count() {
    let oracle = Arc::new(LocalTimestampOracle::new());
    let first = KovanMVCC::with_oracle(oracle.clone());
    let second = KovanMVCC::with_oracle(oracle.clone());
    let (a, b, c) = (first.begin(), second.begin(), first.begin());

    let prefix = |id: u128| (id >> 64) as u64;
    let count = |id: u128| id as u64;
    assert_eq!(prefix(a.txn_id()), prefix(c.txn_id()));
    assert_eq!((count(a.txn_id()), count(c.txn_id())), (0, 1));
    assert_ne!(prefix(a.txn_id()), prefix(b.txn_id()));
    assert_eq!(count(b.txn_id()), 0);

    // The oracle answered five timestamps: a prefix and a `start_ts` for each database's
    // first transaction, and one `start_ts` more.
    let mut answered = vec![
        prefix(a.txn_id()),
        a.start_ts(),
        prefix(b.txn_id()),
        b.start_ts(),
        c.start_ts(),
    ];
    answered.sort_unstable();
    assert_eq!(answered, [1, 2, 3, 4, 5]);
}
