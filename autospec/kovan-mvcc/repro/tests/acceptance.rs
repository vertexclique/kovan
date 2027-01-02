//! What the commit and the version lists that are to replace the crate's mutexes must keep
//! (`autospec/kovan-mvcc/without-the-mutexes.md`). These pass today. The other acceptance tests
//! of the new code are the reproductions of D-3, D-7 and D-9, which fail today.

use kovan_mvcc::{KovanMVCC, MvccError, Txn};
use kovan_mvcc_autospec_repro::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

type Ended = Result<u64, MvccError>;

/// A Serializable transaction that reads a key and writes it back holds the lock it finds there.
#[test]
fn a_key_read_and_written_back_commits() {
    let db = KovanMVCC::new();
    put(&db, "k", "old").expect("no rival");
    let mut txn = db.begin_with_isolation(SERIALIZABLE);
    txn.read("k").expect("no lock");
    txn.write("k", b"new".to_vec()).expect("buffered");
    txn.commit().expect("nobody else is there");
}

/// Two Serializable transactions that each read what the other writes: how each ended. The older
/// one writes `a`, the younger `b`, and with `both_write_b` the older one too. The younger one is
/// held where it has its locks and its values, until the older one is as far as it can get.
fn crossed(both_write_b: bool) -> (Ended, Ended) {
    let db = &on_a_device();
    let turns: &Turns = Box::leak(Box::default());
    let mut older = db.begin_with_isolation(SERIALIZABLE);
    let mut younger = db.begin_with_isolation(SERIALIZABLE);
    older.read("b").expect("no lock");
    younger.read("a").expect("no lock");
    older.write("a", b"older".to_vec()).expect("buffered");
    if both_write_b {
        older.write("b", b"older".to_vec()).expect("buffered");
    }
    younger.write("b", b"younger".to_vec()).expect("buffered");
    std::thread::scope(|s| {
        let younger = s.spawn(move || {
            when("after put_data(b)", || {
                turns.pass();
                turns.wait(2);
            });
            let ended = younger.commit();
            turns.pass();
            ended
        });
        let older = s.spawn(move || {
            turns.wait(1);
            // With `b` to write it is refused there, and still holds `a` at this point.
            let far = if both_write_b {
                "before delete_lock(a)"
            } else {
                "after put_data(a)"
            };
            when(far, || {
                turns.pass();
                turns.passed_within(3, Duration::from_secs(1));
            });
            older.commit()
        });
        let wait = "a transaction's thread panicked";
        (older.join().expect(wait), younger.join().expect(wait))
    })
}

#[test]
fn of_two_that_read_what_the_other_writes_one_commits() {
    let (older, younger) = crossed(false);
    assert!(older.is_ok() != younger.is_ok(), "{older:?} {younger:?}");
}

#[test]
fn of_two_that_also_write_one_key_one_commits() {
    let (older, younger) = crossed(true);
    assert!(older.is_ok() != younger.is_ok(), "{older:?} {younger:?}");
}

/// A collection at `min_active_ts_bounded` runs while a transaction that the bound leaves out looks
/// whether what it read is still current. It is not, and the collection removes the commit that
/// says so, since there is a later one: the transaction must be refused all the same.
#[test]
fn a_transaction_the_bound_leaves_out_is_still_refused() {
    let db: &KovanMVCC = Box::leak(Box::new(on_a_device()));
    put(db, "a", "old").expect("no rival");
    let mut txn = db.begin_with_isolation(SERIALIZABLE);
    txn.read("a").expect("no lock");
    txn.write("b", b"new".to_vec()).expect("buffered");
    put(db, "a", "newer").expect("no rival");
    when("before get_latest_commit(a)", move || {
        put(db, "a", "newest").expect("no rival");
        let now = db.ts_oracle().get_timestamp();
        let bound = db.active_txns().min_active_ts_bounded(now, 1);
        assert_eq!(bound, None, "the transaction is left out");
        assert!(collect(db, "a", now) > 0, "nothing was removed");
    });
    let ended = txn.commit();
    let refused = matches!(ended, Err(MvccError::SerializationFailure { .. }));
    assert!(refused, "{ended:?}");
}

/// What a key holds in the transaction's snapshot; a lock in the way is waited for.
fn look(txn: &Txn, key: &str) -> Vec<u8> {
    loop {
        match txn.read(key) {
            Err(MvccError::LockConflict { .. }) => {}
            answer => return answer.expect("no other error").expect("a value"),
        }
    }
}

/// Two threads collect the same keys, each at the watermark of its moment, while two write them
/// (some commits are refused and roll back) and two read them again and again at one snapshot.
#[test]
fn a_snapshot_stays_while_two_threads_collect() {
    const KEYS: [&str; 3] = ["a", "b", "c"];
    let db = &KovanMVCC::new();
    for key in KEYS {
        put(db, key, "0").expect("no rival");
    }
    let start = Instant::now();
    let on = || start.elapsed() < Duration::from_secs(2);
    let (looks, removed) = (&AtomicUsize::new(0), &AtomicUsize::new(0));
    std::thread::scope(|s| {
        for n in 0..2 {
            s.spawn(move || {
                for round in (n..).take_while(|_| on()) {
                    let level = [REPEATABLE_READ, SERIALIZABLE][round / 2 % 2];
                    let mut txn = db.begin_with_isolation(level);
                    let _ = txn.read(KEYS[round % 3]);
                    for key in [KEYS[(round + 1) % 3], KEYS[(round + 2) % 3]] {
                        let value = round.to_string().into_bytes();
                        txn.write(key, value).expect("buffered");
                    }
                    let _ = txn.commit();
                }
            });
            s.spawn(move || {
                while on() {
                    let watermark = db.gc_watermark();
                    let went = KEYS.map(|key| collect(db, key, watermark));
                    removed.fetch_add(went.iter().sum(), Ordering::Relaxed);
                }
            });
            s.spawn(move || {
                while on() {
                    let txn = db.begin_with_isolation(REPEATABLE_READ);
                    let first = KEYS.map(|key| look(&txn, key));
                    for _ in 0..20 {
                        assert_eq!(KEYS.map(|key| look(&txn, key)), first);
                    }
                    looks.fetch_add(20, Ordering::Relaxed);
                }
            });
        }
    });
    let (looks, removed) = (
        looks.load(Ordering::Relaxed),
        removed.load(Ordering::Relaxed),
    );
    println!("acceptance: {looks} looks, {removed} records and values removed");
    assert!(looks > 0 && removed > 0);
}
