//! D-6: locking again a key the transaction holds is two steps; a lock another transaction takes
//! between them is overwritten, and both were answered `Ok`.
//!
//! `LockTable::try_lock`: "Returns Ok(()) if successful, Err if key is already locked".

use kovan_mvcc::{InMemoryStorage, LockInfo, LockTable, LockType, Storage};
use kovan_mvcc_autospec_repro::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

const KEY: &[u8] = b"k";

fn lock_of(txn_id: u128) -> LockInfo {
    LockInfo {
        txn_id,
        start_ts: txn_id as u64,
        primary_key: Arc::from(KEY),
        lock_type: LockType::Put,
        short_value: None,
    }
}

/// Rounds in which transaction 1 holds the key and locks it again, while another thread releases
/// that lock (its lease ran out, say) and locks the key for transaction 2. Answers in how many
/// both were told `Ok` and transaction 2, which released nothing, finds 1's lock.
fn overwritten(
    lock: impl Fn(u128) -> bool + Sync,
    unlock: impl Fn() + Sync,
    holder: impl Fn() -> Option<u128> + Sync,
) -> (usize, usize) {
    const ROUNDS: usize = 10_000;
    let (start, mut rounds, mut broken) = (Instant::now(), 0, 0);
    let (lock, unlock, holder) = (&lock, &unlock, &holder);
    while start.elapsed() < Duration::from_secs(5) {
        let gate = &Gate::new(2);
        broken += std::thread::scope(|s| {
            let one = s.spawn(move || {
                let mut again = Vec::with_capacity(ROUNDS);
                for _ in 0..ROUNDS {
                    assert!(lock(1), "the key is free");
                    gate.pass();
                    again.push(lock(1));
                    gate.pass();
                    // The other thread looks at the lock and releases it.
                    gate.pass();
                }
                again
            });
            let two = s.spawn(move || {
                let mut lost = Vec::with_capacity(ROUNDS);
                for _ in 0..ROUNDS {
                    gate.pass();
                    unlock();
                    let taken = lock(2);
                    gate.pass();
                    lost.push(taken && holder() == Some(1));
                    unlock();
                    gate.pass();
                }
                lost
            });
            let (again, lost) = (one.join().expect("one"), two.join().expect("two"));
            again.iter().zip(&lost).filter(|(a, l)| **a && **l).count()
        });
        rounds += ROUNDS;
    }
    (broken, rounds)
}

#[test]
fn a_lock_table_gives_a_key_to_one_transaction() {
    let table = LockTable::new();
    let (broken, rounds) = overwritten(
        |id| table.try_lock(KEY, lock_of(id)).is_ok(),
        || drop(table.unlock(KEY)),
        || table.get_lock(KEY).map(|lock| lock.txn_id),
    );
    println!("D-6 LockTable: {broken} of {rounds} rounds overwrote a lock");
    assert_eq!(
        broken, 0,
        "of {rounds} rounds, {broken} gave the key to both"
    );
}

#[test]
fn a_storage_gives_a_key_to_one_transaction() {
    let storage = InMemoryStorage::new();
    let (broken, rounds) = overwritten(
        |id| storage.put_lock(KEY, lock_of(id)).is_ok(),
        || storage.delete_lock(KEY),
        || storage.get_lock(KEY).map(|lock| lock.txn_id),
    );
    println!("D-6 InMemoryStorage: {broken} of {rounds} rounds overwrote a lock");
    assert_eq!(
        broken, 0,
        "of {rounds} rounds, {broken} gave the key to both"
    );
}
