//! Transactions of `KovanMVCC` on several threads.
//!
//! What is checked, and where kovan-mvcc says so:
//!
//! - On several threads, transfers that are tried again until they commit move exactly what
//!   they say at every isolation level, and a snapshot of all accounts holds their whole
//!   total.
//! - Whatever transactions several threads run, beside a thread that collects below
//!   `KovanMVCC::gc_watermark`, what they report has a serial order: every read answered
//!   its snapshot ("Entire transaction uses one snapshot"), two writers of a key did not
//!   overlap (`MvccError::WriteConflict`), and nobody committed a key a `Serializable`
//!   transaction read between its two timestamps (`MvccError::SerializationFailure`). The
//!   check is `serial` of `kovan-mvcc/tests/support/serial.rs`, the one the crate's own
//!   schedules use.

/// The check of a history, shared with kovan-mvcc's tests.
#[path = "../../../kovan-mvcc/tests/support/serial.rs"]
mod history;

use ephyra::prelude::*;
use history::Did;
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

/// One step of a transaction.
#[derive(Debug, Clone, Copy, Arbitrary)]
enum Op {
    Read(Key),
    Write(Key),
}

/// One transaction: its steps, then its commit.
#[derive(Debug, Clone, Arbitrary)]
struct Program {
    level: Level,
    #[ephyra(gen = gens::vec(any::<Op>()).len(0..=5))]
    ops: Vec<Op>,
    /// Run once more, as a new transaction, when it did not commit.
    again: bool,
}

/// A value names its writer: the writer's `start_ts`.
fn writer_of(value: &[u8]) -> u64 {
    u64::from_le_bytes(value.try_into().expect("a value names no writer"))
}

/// Runs the program as one transaction and says what it did. A read that gave up on a lock
/// ends it there, with nothing committed.
fn attempt(db: &KovanMVCC, program: &Program) -> Did {
    let mut txn = db.begin_with_isolation(program.level.isolation());
    let mut did = Did {
        level: program.level.isolation(),
        start_ts: txn.start_ts(),
        commit_ts: None,
        reads: Vec::new(),
        writes: Vec::new(),
    };
    for op in &program.ops {
        match *op {
            Op::Read(Key(key)) => {
                let key = key_bytes(key).to_vec();
                // A read of its own write answers its buffer, and says nothing of others.
                if did.writes.contains(&key) {
                    continue;
                }
                match txn.read(&key) {
                    Ok(value) => did.reads.push((key, value.as_deref().map(writer_of))),
                    Err(MvccError::LockConflict { .. }) => return did,
                    Err(error) => panic!("a read failed with {error}"),
                }
            }
            Op::Write(Key(key)) => {
                let key = key_bytes(key).to_vec();
                txn.write(&key, did.start_ts.to_le_bytes().to_vec())
                    .expect("a write is buffered");
                if !did.writes.contains(&key) {
                    did.writes.push(key);
                }
            }
        }
    }
    match txn.commit() {
        Ok(commit_ts) => did.commit_ts = Some(commit_ts),
        Err(
            MvccError::WriteConflict { .. }
            | MvccError::SerializationFailure { .. }
            | MvccError::LockConflict { .. },
        ) => {}
        Err(error) => panic!("a commit failed with {error}"),
    }
    did
}

/// One thread's work.
enum Runs {
    Programs(Vec<Program>),
    Collections(usize),
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 500)]
fn histories_on_several_threads_have_a_serial_order(
    #[ephyra(gen = gens::vec(gens::vec(any::<Program>()).len(0..=12)).len(2..=4))] threads: Vec<
        Vec<Program>,
    >,
    #[ephyra(gen = gens::int(0usize..=20))] collections: usize,
) {
    let _serial = serial();
    let db = KovanMVCC::new();
    let seed = Program {
        level: Level::RepeatableRead,
        ops: (0..KEYS).map(|key| Op::Write(Key(key))).collect(),
        again: false,
    };
    let seeded = attempt(&db, &seed);
    assert!(seeded.commit_ts.is_some(), "the first commit failed");

    let work: Vec<Runs> = threads
        .into_iter()
        .map(Runs::Programs)
        .chain([Runs::Collections(collections)])
        .collect();
    let did: Vec<Vec<Did>> = together(work, |_, work| match work {
        Runs::Programs(programs) => {
            let mut did = Vec::new();
            for program in &programs {
                let first = attempt(&db, program);
                let failed = first.commit_ts.is_none();
                did.push(first);
                if failed && program.again {
                    thread::yield_now();
                    did.push(attempt(&db, program));
                }
            }
            did
        }
        Runs::Collections(collections) => {
            for _ in 0..collections {
                let watermark = db.gc_watermark();
                for key in 0..KEYS {
                    db.storage().gc_writes(&key_bytes(key), watermark);
                    db.storage().gc_data(&key_bytes(key), watermark);
                }
                thread::yield_now();
            }
            Vec::new()
        }
    });

    let all: Vec<Did> = [seeded]
        .into_iter()
        .chain(did.into_iter().flatten())
        .collect();
    if let Err(broken) = history::serial(&all) {
        panic!("{broken}\n{all:#?}");
    }
    assert!(db.active_txns().is_empty(), "a transaction is left active");
    assert!(
        db.inflight_writes().is_empty(),
        "a writer is left registered"
    );
}
