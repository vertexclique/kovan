//! `KovanMVCC` transactions, interleaved, against a model of snapshot isolation.
//!
//! What is checked, and where kovan-mvcc says so:
//!
//! - A read answers the transaction's own buffered write first; otherwise what was committed
//!   when the transaction began (`RepeatableRead`, `Serializable`: "Entire transaction uses
//!   one snapshot") or what is committed now (`ReadCommitted`: "Each statement sees a fresh
//!   snapshot").
//! - A commit applies all of the transaction's writes or none of them; a transaction that is
//!   dropped applies none.
//! - A commit fails when another transaction committed a write of one of its keys after it
//!   began (`MvccError::WriteConflict`: "another txn committed after our start_ts"), and for
//!   `Serializable` when one committed a key it read (`MvccError::SerializationFailure`: "a
//!   concurrent transaction modified a key we read"). Each error names a key for which that
//!   is so. A commit with no such key succeeds, unless a transaction that began later and
//!   failed left a rollback record on one of its keys (`MvccError::RollbackRecord`).
//! - Commit timestamps grow, and a transaction's is above its start.
//! - A collection below `KovanMVCC::gc_watermark` changes no read: "no active transaction
//!   reads below it, nor any that begins after".
//! - On several threads, transfers that are tried again until they commit move exactly what
//!   they say at every isolation level, and a snapshot of all accounts holds their whole
//!   total.

use ephyra::prelude::*;
use kovan_mvcc::{IsolationLevel, KovanMVCC, MvccError, Txn};
use kovan_pbt_ephyra::{DEADLINE, serial, together};
use std::collections::{BTreeMap, BTreeSet};
use std::thread;
use std::time::Instant;

const KEYS: usize = 4;

fn key_bytes(key: usize) -> [u8; 2] {
    [b'k', b'0' + key as u8]
}

/// The key an error names, as its number.
fn key_named(bytes: &[u8]) -> usize {
    assert!(
        bytes.len() == 2 && bytes[0] == b'k',
        "an error names a key no transaction used: {bytes:?}"
    );
    usize::from(bytes[1] - b'0')
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Key(#[ephyra(gen = gens::int(0usize..=KEYS - 1))] usize);

/// Which of the open transactions a step is for.
#[derive(Debug, Clone, Copy, Arbitrary)]
struct Slot(#[ephyra(gen = gens::int(0usize..=3))] usize);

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

#[derive(Debug, Clone, Arbitrary)]
enum Step {
    Begin(Level),
    Read(Slot, Key),
    Write(Slot, Key, u8),
    Delete(Slot, Key),
    Commit(Slot),
    /// Drops the transaction without committing it.
    Abandon(Slot),
    /// Collects every key's versions below the watermark.
    Collect,
}

/// An open transaction and what the model knows of it.
struct Open {
    txn: Txn,
    level: Level,
    start_ts: u64,
    /// The model's clock when the transaction began.
    began: u64,
    /// What was committed when it began.
    snapshot: BTreeMap<usize, u8>,
    /// Its buffered writes: `None` for a delete.
    writes: BTreeMap<usize, Option<u8>>,
    reads: BTreeSet<usize>,
}

/// What the model knows of the store.
#[derive(Default)]
struct World {
    committed: BTreeMap<usize, u8>,
    /// Counts the transactions begun and the commits made, in the order they happened.
    clock: u64,
    /// The clock at each key's last commit.
    last_commit: [u64; KEYS],
    /// The greatest `began` of a transaction that failed to commit a write of the key: it may
    /// have left a rollback record there.
    rolled_back: [u64; KEYS],
    last_commit_ts: u64,
}

impl World {
    /// What `open` has to read under `key`.
    fn read(&self, open: &Open, key: usize) -> Option<u8> {
        if let Some(written) = open.writes.get(&key) {
            return *written;
        }
        match open.level {
            Level::ReadCommitted => self.committed.get(&key).copied(),
            Level::RepeatableRead | Level::Serializable => open.snapshot.get(&key).copied(),
        }
    }
}

fn read(txn: &Txn, key: usize) -> Option<u8> {
    let value = txn
        .read(key_bytes(key))
        .unwrap_or_else(|error| panic!("a read of key {key} failed with no lock held: {error}"));
    value.map(|bytes| {
        assert_eq!(
            bytes.len(),
            1,
            "key {key} holds a value no transaction wrote"
        );
        bytes[0]
    })
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn interleaved_transactions_follow_snapshot_isolation(
    #[ephyra(gen = gens::vec(any::<Step>()).len(0..=80))] steps: Vec<Step>,
) {
    let _serial = serial();
    let db = KovanMVCC::new();
    let mut world = World::default();
    let mut open: Vec<Open> = Vec::new();

    for (at, step) in steps.iter().enumerate() {
        match *step {
            Step::Begin(level) => {
                if open.len() < 4 {
                    let txn = db.begin_with_isolation(level.isolation());
                    world.clock += 1;
                    assert!(
                        txn.start_ts() > world.last_commit_ts,
                        "step {at}: a transaction began at or below the last commit"
                    );
                    open.push(Open {
                        start_ts: txn.start_ts(),
                        txn,
                        level,
                        began: world.clock,
                        snapshot: world.committed.clone(),
                        writes: BTreeMap::new(),
                        reads: BTreeSet::new(),
                    });
                }
            }
            Step::Read(Slot(slot), Key(key)) => {
                if !open.is_empty() {
                    let slot = slot % open.len();
                    let expected = world.read(&open[slot], key);
                    let got = read(&open[slot].txn, key);
                    assert_eq!(
                        got, expected,
                        "step {at}: {step:?} at {:?}",
                        open[slot].level
                    );
                    open[slot].reads.insert(key);
                }
            }
            Step::Write(Slot(slot), Key(key), value) => {
                if !open.is_empty() {
                    let slot = slot % open.len();
                    let written = open[slot].txn.write(key_bytes(key), vec![value]);
                    assert!(written.is_ok(), "step {at}: {step:?} failed: {written:?}");
                    open[slot].writes.insert(key, Some(value));
                }
            }
            Step::Delete(Slot(slot), Key(key)) => {
                if !open.is_empty() {
                    let slot = slot % open.len();
                    let deleted = open[slot].txn.delete(key_bytes(key));
                    assert!(deleted.is_ok(), "step {at}: {step:?} failed: {deleted:?}");
                    open[slot].writes.insert(key, None);
                }
            }
            Step::Commit(Slot(slot)) => {
                if !open.is_empty() {
                    let Open {
                        txn,
                        level,
                        start_ts,
                        began,
                        writes,
                        reads,
                        ..
                    } = open.remove(slot % open.len());
                    // The keys whose state forbids, or may forbid, the commit.
                    let overwritten: BTreeSet<usize> = writes
                        .keys()
                        .copied()
                        .filter(|key| world.last_commit[*key] > began)
                        .collect();
                    let rolled_back: BTreeSet<usize> = writes
                        .keys()
                        .copied()
                        .filter(|key| world.rolled_back[*key] > began)
                        .collect();
                    let stale: BTreeSet<usize> = reads
                        .iter()
                        .copied()
                        .filter(|key| {
                            level == Level::Serializable
                                && !writes.is_empty()
                                && world.last_commit[*key] > began
                        })
                        .collect();

                    match txn.commit() {
                        Ok(commit_ts) => {
                            assert!(
                                overwritten.is_empty(),
                                "step {at}: a commit went over writes of keys {overwritten:?} \
                                 committed after it began"
                            );
                            assert!(
                                stale.is_empty(),
                                "step {at}: a serializable commit read keys {stale:?} that were \
                                 committed after it began"
                            );
                            // A commit with no write publishes nothing: its timestamp says nothing.
                            if !writes.is_empty() {
                                assert!(
                                    commit_ts > start_ts && commit_ts > world.last_commit_ts,
                                    "step {at}: commit timestamp {commit_ts} after {} and start \
                                     {start_ts}",
                                    world.last_commit_ts
                                );
                                world.last_commit_ts = commit_ts;
                                world.clock += 1;
                                for (key, written) in writes {
                                    world.last_commit[key] = world.clock;
                                    match written {
                                        Some(value) => world.committed.insert(key, value),
                                        None => world.committed.remove(&key),
                                    };
                                }
                            }
                        }
                        Err(error) => {
                            assert!(
                                !(overwritten.is_empty()
                                    && rolled_back.is_empty()
                                    && stale.is_empty()),
                                "step {at}: a commit that nothing stood against failed: {error}"
                            );
                            match &error {
                                MvccError::WriteConflict { key, .. } => assert!(
                                    overwritten.contains(&key_named(key)),
                                    "step {at}: {error}, but no one committed that key after the \
                                     transaction began"
                                ),
                                MvccError::RollbackRecord { key } => assert!(
                                    rolled_back.contains(&key_named(key)),
                                    "step {at}: {error}, but no later transaction failed on \
                                     that key"
                                ),
                                MvccError::SerializationFailure { key, .. } => assert!(
                                    stale.contains(&key_named(key)),
                                    "step {at}: {error}, but no one committed that key after the \
                                     transaction began, or it never read it"
                                ),
                                other => panic!("step {at}: a commit failed with {other}"),
                            }
                            for key in writes.keys() {
                                world.rolled_back[*key] = world.rolled_back[*key].max(began);
                            }
                        }
                    }
                }
            }
            Step::Abandon(Slot(slot)) => {
                if !open.is_empty() {
                    drop(open.remove(slot % open.len()));
                }
            }
            Step::Collect => {
                let watermark = db.gc_watermark();
                for key in 0..KEYS {
                    db.storage().gc_writes(&key_bytes(key), watermark);
                    db.storage().gc_data(&key_bytes(key), watermark);
                }
                // A read is recorded by a serializable transaction and counts at its commit:
                // those are read only where a step says so.
                for (slot, reader) in open.iter().enumerate() {
                    if reader.level != Level::Serializable {
                        for key in 0..KEYS {
                            assert_eq!(
                                read(&reader.txn, key),
                                world.read(reader, key),
                                "step {at}: transaction {slot} reads key {key} otherwise after \
                                 a collection below {watermark}"
                            );
                        }
                    }
                }
                let fresh = db.begin_with_isolation(IsolationLevel::RepeatableRead);
                for key in 0..KEYS {
                    assert_eq!(
                        read(&fresh, key),
                        world.committed.get(&key).copied(),
                        "step {at}: a new transaction reads key {key} otherwise after a \
                         collection below {watermark}"
                    );
                }
            }
        }
    }

    drop(open);
    let last = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    for key in 0..KEYS {
        assert_eq!(
            read(&last, key),
            world.committed.get(&key).copied(),
            "key {key} after the last step"
        );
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
