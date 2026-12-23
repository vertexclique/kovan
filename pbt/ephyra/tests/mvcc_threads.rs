//! Transfers between keys of `KovanMVCC` on several threads.
//!
//! What is checked, and where kovan-mvcc says so:
//!
//! - On several threads, transfers that are tried again until they commit move exactly what
//!   they say at every isolation level, and a snapshot of all accounts holds their whole
//!   total.

use ephyra::prelude::*;
use kovan_mvcc::{IsolationLevel, KovanMVCC, MvccError, Txn};
use kovan_pbt_ephyra::{DEADLINE, serial, together};
use std::thread;
use std::time::Instant;

const KEYS: usize = 4;

fn key_bytes(key: usize) -> [u8; 2] {
    [b'k', b'0' + key as u8]
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Key(#[ephyra(gen = gens::int(0usize..=KEYS - 1))] usize);

#[derive(Debug, Clone, Copy, PartialEq, Arbitrary)]
enum Level {
    RepeatableRead,
    ReadCommitted,
    Serializable,
}

impl Level {
    fn isolation(self) -> IsolationLevel {
        match self {
            Level::RepeatableRead => IsolationLevel::RepeatableRead,
            Level::ReadCommitted => IsolationLevel::ReadCommitted,
            Level::Serializable => IsolationLevel::Serializable,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Transfer {
    from: Key,
    to: Key,
    #[ephyra(gen = gens::int(0u64..=9))]
    amount: u64,
}

/// What an account starts with: more than every transfer of a case can take from it.
const START: u64 = 10_000;

fn account(txn: &Txn, key: usize) -> Result<u64, MvccError> {
    let bytes = txn.read(key_bytes(key))?.expect("an account vanished");
    Ok(u64::from_le_bytes(
        bytes.try_into().expect("an account holds no balance"),
    ))
}

/// Every account read in one snapshot.
fn accounts(db: &KovanMVCC) -> Result<[u64; KEYS], MvccError> {
    let txn = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let mut now = [0; KEYS];
    for (key, balance) in now.iter_mut().enumerate() {
        *balance = account(&txn, key)?;
    }
    Ok(now)
}

/// One thread's work.
enum Work {
    Transfers(Level, Vec<Transfer>),
    Audits(usize),
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 500)]
fn transfers_on_several_threads_move_what_they_say_at_every_isolation_level(
    #[ephyra(gen = gens::vec((any::<Level>(), gens::vec(any::<Transfer>()).len(0..=30))).len(1..=4))]
    threads: Vec<(Level, Vec<Transfer>)>,
    #[ephyra(gen = gens::int(0usize..=40))] audits: usize,
) {
    let _serial = serial();
    let db = KovanMVCC::new();
    let mut open = db.begin();
    for key in 0..KEYS {
        open.write(key_bytes(key), START.to_le_bytes().to_vec())
            .expect("the first write of an account failed");
    }
    open.commit().expect("the first commit failed");

    let mut expected = [START; KEYS];
    for transfer in threads.iter().flat_map(|(_, transfers)| transfers) {
        expected[transfer.from.0] -= transfer.amount;
        expected[transfer.to.0] += transfer.amount;
    }
    let work: Vec<Work> = threads
        .into_iter()
        .map(|(level, transfers)| Work::Transfers(level, transfers))
        .chain([Work::Audits(audits)])
        .collect();

    together(work, |thread, work| match work {
        Work::Transfers(level, transfers) => {
            for (number, Transfer { from, to, amount }) in transfers.into_iter().enumerate() {
                let deadline = Instant::now() + DEADLINE;
                // Tried again until it commits: a conflict or a held lock fails the attempt.
                loop {
                    assert!(
                        Instant::now() < deadline,
                        "thread {thread}: transfer {number} at {level:?} never committed"
                    );
                    let mut txn = db.begin_with_isolation(level.isolation());
                    let moved = account(&txn, from.0).and_then(|source| {
                        txn.write(key_bytes(from.0), (source - amount).to_le_bytes().to_vec())?;
                        let target = account(&txn, to.0)?;
                        txn.write(key_bytes(to.0), (target + amount).to_le_bytes().to_vec())
                    });
                    if moved.is_ok() && txn.commit().is_ok() {
                        break;
                    }
                    thread::yield_now();
                }
            }
        }
        Work::Audits(audits) => {
            for audit in 0..audits {
                // A snapshot that met a lock answers an error instead of a guess: it is
                // taken again until it reads, so every audit is one snapshot checked.
                let deadline = Instant::now() + DEADLINE;
                let now = loop {
                    match accounts(&db) {
                        Ok(now) => break now,
                        Err(error) => assert!(
                            Instant::now() < deadline,
                            "thread {thread} audit {audit}: no snapshot could be read: {error}"
                        ),
                    }
                    thread::yield_now();
                };
                assert_eq!(
                    now.iter().sum::<u64>(),
                    START * KEYS as u64,
                    "thread {thread} audit {audit}: a snapshot holds a transfer halfway"
                );
            }
        }
    });

    let deadline = Instant::now() + DEADLINE;
    let last = loop {
        match accounts(&db) {
            Ok(now) => break now,
            Err(error) => assert!(
                Instant::now() < deadline,
                "the accounts cannot be read after every thread ended: {error}"
            ),
        }
    };
    assert_eq!(last, expected, "the accounts after every transfer");
}
