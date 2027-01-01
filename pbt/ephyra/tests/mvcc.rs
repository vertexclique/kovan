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
//!   is so. A commit with no such key succeeds: a transaction that failed leaves nothing on
//!   its keys.
//! - Commit timestamps grow, and a transaction's is above its start.
//! - A collection below `KovanMVCC::gc_watermark` changes no read: "no active transaction
//!   reads below it, nor any that begins after".
//! - A transaction that asked `Txn::safe_read_ts` is answered the timestamp below the oldest
//!   writer in flight that began at or below it, and reads the snapshot of every answer it
//!   was given until it ends, whatever was committed, applied and collected at
//!   `gc_watermark` meanwhile: "No collection at `KovanMVCC::gc_watermark` takes a version
//!   that a read at an answer of this method needs". The watermark is the least of what is
//!   waited for: the open transactions, the answers held and the writers in flight.
//! - `InMemoryStorage` by itself, called as the `Storage` trait allows and no transaction
//!   does (any timestamps, equal ones too, in any order, collections at any watermark),
//!   answers every read as two sorted maps of each key do: its records by `commit_ts`, its
//!   data by `start_ts`. Its `read_at` hands a key's lock to the read's wait where the
//!   lock's transaction began at or below the read, and only there, and answers what
//!   `read_committed` does.

use ephyra::prelude::*;
use kovan_mvcc::{
    InMemoryStorage, IsolationLevel, KovanMVCC, LockInfo, LockType, MvccError, Storage, Txn,
    WriteInfo, WriteKind,
};
use kovan_pbt_ephyra::serial;
use std::collections::{BTreeMap, BTreeSet};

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
                    // The keys whose state forbids the commit.
                    let overwritten: BTreeSet<usize> = writes
                        .keys()
                        .copied()
                        .filter(|key| world.last_commit[*key] > began)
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
                                !(overwritten.is_empty() && stale.is_empty()),
                                "step {at}: a commit that nothing stood against failed: {error}"
                            );
                            match &error {
                                MvccError::WriteConflict { key, .. } => assert!(
                                    overwritten.contains(&key_named(key)),
                                    "step {at}: {error}, but no one committed that key after the \
                                     transaction began"
                                ),
                                MvccError::SerializationFailure { key, .. } => assert!(
                                    stale.contains(&key_named(key)),
                                    "step {at}: {error}, but no one committed that key after the \
                                     transaction began, or it never read it"
                                ),
                                other => panic!("step {at}: a commit failed with {other}"),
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

/// A timestamp of the storage's calls: few, so that the calls meet at equal ones.
#[derive(Debug, Clone, Copy, Arbitrary)]
struct Ts(#[ephyra(gen = gens::int(0u64..=9))] u64);

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Kind {
    Put,
    Delete,
    Rollback,
}

impl Kind {
    fn of(self) -> WriteKind {
        match self {
            Kind::Put => WriteKind::Put,
            Kind::Delete => WriteKind::Delete,
            Kind::Rollback => WriteKind::Rollback,
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Call {
    PutData(Key, Ts, u8),
    DeleteData(Key, Ts),
    /// A record at the first timestamp that names the second as its `start_ts`.
    PutWrite(Key, Ts, Ts, Kind),
    CollectWrites(Key, Ts),
    CollectData(Key, Ts),
    /// The key's lock, of a transaction that began at the timestamp.
    Lock(Key, Ts),
    Unlock(Key),
}

/// A key of the storage as two sorted maps: its records by `commit_ts`, its data by
/// `start_ts`.
#[derive(Default)]
struct Sorted {
    writes: BTreeMap<u64, (u64, WriteKind)>,
    data: BTreeMap<u64, u8>,
    /// The `commit_ts` that hold an older record behind the one a read finds.
    hidden: BTreeSet<u64>,
    /// The greatest `commit_ts` a collection kept with a record behind it.
    floor: u64,
}

impl Sorted {
    fn write(&self, ts: u64) -> Option<(u64, u64, WriteKind)> {
        let latest = self.writes.range(..=ts).next_back();
        latest.map(|(commit_ts, (start_ts, kind))| (*commit_ts, *start_ts, *kind))
    }

    fn commit(&self, ts: u64) -> Option<(u64, u64, WriteKind)> {
        self.writes
            .range(..=ts)
            .rev()
            .find(|(_, (_, kind))| *kind != WriteKind::Rollback)
            .map(|(commit_ts, (start_ts, kind))| (*commit_ts, *start_ts, *kind))
    }

    /// The value, none, or `Err`: for a commit whose data is gone, and for no commit at `ts`
    /// under a collection's floor.
    fn read(&self, ts: u64) -> Result<Option<u8>, ()> {
        match self.commit(ts) {
            Some((_, start_ts, WriteKind::Put)) => {
                self.data.get(&start_ts).copied().map(Some).ok_or(())
            }
            Some(_) => Ok(None),
            // A collection took a record of the key: the commit of `ts` may be gone.
            None if self.floor != 0 => Err(()),
            None => Ok(None),
        }
    }
}

fn named(answer: Option<(u64, WriteInfo)>) -> Option<(u64, u64, WriteKind)> {
    answer.map(|(commit_ts, info)| (commit_ts, info.start_ts, info.kind))
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_storage_answers_what_two_sorted_maps_would(
    #[ephyra(gen = gens::vec(any::<Call>()).len(0..=60))] calls: Vec<Call>,
) {
    let _serial = serial();
    let store = InMemoryStorage::new();
    let mut sorted: [Sorted; KEYS] = Default::default();
    // The `start_ts` of each key's lock.
    let mut locks = [None; KEYS];
    for (at, call) in calls.iter().enumerate() {
        let key = match *call {
            Call::PutData(Key(key), Ts(start_ts), value) => {
                store.put_data(&key_bytes(key), start_ts, std::sync::Arc::new(vec![value]));
                sorted[key].data.insert(start_ts, value);
                key
            }
            Call::DeleteData(Key(key), Ts(start_ts)) => {
                store.delete_data(&key_bytes(key), start_ts);
                sorted[key].data.remove(&start_ts);
                key
            }
            Call::PutWrite(Key(key), Ts(commit_ts), Ts(start_ts), kind) => {
                let info = WriteInfo {
                    start_ts,
                    kind: kind.of(),
                };
                store.put_write(&key_bytes(key), commit_ts, info);
                // It goes in front of a record at the same `commit_ts`, which stays behind.
                let record = (start_ts, kind.of());
                if sorted[key].writes.insert(commit_ts, record).is_some() {
                    sorted[key].hidden.insert(commit_ts);
                }
                key
            }
            Call::CollectWrites(Key(key), Ts(watermark)) => {
                // The records under the latest commit at or below the watermark go.
                // The floor rises to the kept commit where it has a record behind it.
                let this = &mut sorted[key];
                let removed = match this.commit(watermark) {
                    Some((keep, _, _)) => {
                        let kept = this.writes.split_off(&keep);
                        let removed = std::mem::replace(&mut this.writes, kept).len();
                        if removed != 0 || this.hidden.contains(&keep) {
                            this.floor = this.floor.max(keep);
                        }
                        this.hidden = this.hidden.split_off(&(keep + 1));
                        removed
                    }
                    None => 0,
                };
                assert_eq!(
                    store.gc_writes(&key_bytes(key), watermark),
                    removed,
                    "call {at}: the records a collection at {watermark} removed"
                );
                key
            }
            Call::CollectData(Key(key), Ts(watermark)) => {
                // The data under that of the latest commit at or below the watermark goes.
                let removed = match sorted[key].commit(watermark) {
                    Some((_, start_ts, _)) => {
                        let kept = sorted[key].data.split_off(&start_ts);
                        std::mem::replace(&mut sorted[key].data, kept).len()
                    }
                    None => 0,
                };
                assert_eq!(
                    store.gc_data(&key_bytes(key), watermark),
                    removed,
                    "call {at}: the data a collection at {watermark} removed"
                );
                key
            }
            Call::Lock(Key(key), Ts(start_ts)) => {
                // One transaction holds every lock: a second lock of a key replaces its first.
                let lock = LockInfo {
                    txn_id: 1,
                    start_ts,
                    primary_key: key_bytes(key).as_slice().into(),
                    lock_type: LockType::Put,
                    short_value: None,
                };
                store.put_lock(&key_bytes(key), lock).unwrap();
                locks[key] = Some(start_ts);
                key
            }
            Call::Unlock(Key(key)) => {
                store.delete_lock(&key_bytes(key));
                locks[key] = None;
                key
            }
        };
        let (bytes, expected) = (key_bytes(key), &sorted[key]);
        assert_eq!(
            store.gc_floor(&bytes),
            Some(expected.floor),
            "call {at}: the floor of key {key}"
        );
        for ts in 0..=10 {
            assert_eq!(
                named(store.get_latest_write(&bytes, ts)),
                expected.write(ts),
                "call {at}: the latest record of key {key} at or below {ts}"
            );
            assert_eq!(
                named(store.get_latest_commit(&bytes, ts)),
                expected.commit(ts),
                "call {at}: the latest commit of key {key} at or below {ts}"
            );
            assert_eq!(
                store.get_data(&bytes, ts).map(|value| value[0]),
                expected.data.get(&ts).copied(),
                "call {at}: the data of key {key} at {ts}"
            );
            // `read_at` hands the key's lock to its wait where the lock's transaction began
            // at or below the read, and answers what `read_committed` does.
            let handed = std::cell::Cell::new(None);
            let wait = |lock: LockInfo| {
                assert_eq!(handed.replace(Some(lock.start_ts)), None, "handed twice");
                Ok(())
            };
            let at_once = store.read_at(&bytes, ts, &wait);
            assert_eq!(
                handed.get(),
                locks[key].filter(|start_ts| *start_ts <= ts),
                "call {at}: the lock of key {key} a read at {ts} hands to its wait"
            );
            let reads = [
                ("read_committed", store.read_committed(&bytes, ts)),
                ("read_at", at_once),
            ];
            for (call, read) in reads {
                match (read, expected.read(ts)) {
                    (Ok(read), Ok(value)) => assert_eq!(
                        read.map(|bytes| bytes[0]),
                        value,
                        "call {at}: what {call} finds committed under key {key} at {ts}"
                    ),
                    (Err(MvccError::StorageError(_)), Err(())) => {}
                    (read, value) => panic!(
                        "call {at}: {call} of key {key} at {ts} answered {read:?} for {value:?}"
                    ),
                }
            }
        }
    }

    let mut listed = store.scan_write_keys();
    listed.sort();
    let with_records = (0..KEYS).filter(|key| !sorted[*key].writes.is_empty());
    let expected: Vec<Vec<u8>> = with_records.map(|key| key_bytes(key).to_vec()).collect();
    assert_eq!(listed, expected, "the keys that have a record");
}

/// A step of the embedder's side: its writers in flight, the transactions that ask for their
/// horizon, and its collections.
#[derive(Debug, Clone, Arbitrary)]
enum Turn {
    /// A writer begins, and the embedder registers it in flight.
    Register,
    /// A registered writer writes a key and commits. With external apply it stays in flight.
    Commit(Slot, Key, u8),
    /// A registered writer drops its transaction.
    Abandon(Slot),
    /// The embedder has applied a committed writer.
    Apply(Slot),
    /// A transaction begins and asks for its horizon.
    Ask,
    /// One that asked asks again.
    AskAgain(Slot),
    /// One that asked ends.
    End(Slot),
    /// Collects every key's versions below the watermark, and reads at every answer held.
    Collect,
}

/// A transaction that asked, and the answers it was given.
struct Asked {
    txn: Txn,
    answers: Vec<u64>,
}

/// What the model knows of the embedder's side.
#[derive(Default)]
struct Flight {
    /// Each key's commits, oldest first: `commit_ts` and value.
    commits: [Vec<(u64, u8)>; KEYS],
    /// The writers registered and not taken out: id and `start_ts`.
    in_flight: Vec<(u128, u64)>,
    /// The greatest timestamp a transaction was given.
    last_ts: u64,
}

impl Flight {
    /// `safe_read_ts` of a transaction that began at `start_ts`.
    fn horizon(&self, start_ts: u64) -> u64 {
        let oldest = self.in_flight.iter().map(|(_, start_ts)| *start_ts).min();
        oldest
            .filter(|oldest| *oldest <= start_ts)
            .map_or(start_ts, |oldest| oldest - 1)
    }

    /// What a read of `key` at `ts` answers.
    fn at(&self, key: usize, ts: u64) -> Option<u8> {
        let commits = self.commits[key].iter().rev();
        commits
            .clone()
            .find(|(commit_ts, _)| *commit_ts <= ts)
            .map(|(_, value)| *value)
    }

    fn takes_out(&mut self, id: u128) {
        self.in_flight.retain(|(writer, _)| *writer != id);
    }
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_transaction_reads_at_every_horizon_it_was_answered(
    external: bool,
    #[ephyra(gen = gens::vec(any::<Turn>()).len(0..=60))] turns: Vec<Turn>,
) {
    let _serial = serial();
    let mut db = KovanMVCC::new();
    db.set_external_apply(external);
    let mut flight = Flight::default();
    let mut writing: Vec<Txn> = Vec::new();
    let mut unapplied: Vec<u128> = Vec::new();
    let mut asked: Vec<Asked> = Vec::new();

    for (at, turn) in turns.iter().enumerate() {
        match *turn {
            Turn::Register => {
                if writing.len() < 3 {
                    let txn = db.begin();
                    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
                    flight.in_flight.push((txn.txn_id(), txn.start_ts()));
                    flight.last_ts = txn.start_ts();
                    writing.push(txn);
                }
            }
            Turn::Commit(Slot(slot), Key(key), value) => {
                if !writing.is_empty() {
                    let mut txn = writing.remove(slot % writing.len());
                    let (id, start_ts) = (txn.txn_id(), txn.start_ts());
                    txn.write(key_bytes(key), vec![value]).expect("buffered");
                    let rival =
                        matches!(flight.commits[key].last(), Some((ts, _)) if *ts > start_ts);
                    match txn.commit() {
                        Ok(commit_ts) => {
                            assert!(
                                !rival,
                                "step {at}: a commit over a later commit of key {key}"
                            );
                            assert!(
                                commit_ts > flight.last_ts,
                                "step {at}: commit at {commit_ts}"
                            );
                            flight.commits[key].push((commit_ts, value));
                            flight.last_ts = commit_ts;
                            if external {
                                unapplied.push(id);
                            } else {
                                flight.takes_out(id);
                            }
                        }
                        Err(MvccError::WriteConflict { .. }) if rival => flight.takes_out(id),
                        Err(other) => panic!("step {at}: a commit failed with {other}"),
                    }
                }
            }
            Turn::Abandon(Slot(slot)) => {
                if !writing.is_empty() {
                    let txn = writing.remove(slot % writing.len());
                    flight.takes_out(txn.txn_id());
                }
            }
            Turn::Apply(Slot(slot)) => {
                if !unapplied.is_empty() {
                    let id = unapplied.remove(slot % unapplied.len());
                    db.mark_txn_applied(id);
                    flight.takes_out(id);
                }
            }
            Turn::Ask => {
                if asked.len() < 3 {
                    let mut txn = db.begin_with_isolation(IsolationLevel::RepeatableRead);
                    flight.last_ts = txn.start_ts();
                    let answer = txn.safe_read_ts();
                    assert_eq!(answer, flight.horizon(txn.start_ts()), "step {at}");
                    asked.push(Asked {
                        txn,
                        answers: vec![answer],
                    });
                }
            }
            Turn::AskAgain(Slot(slot)) => {
                if !asked.is_empty() {
                    let slot = slot % asked.len();
                    let again = &mut asked[slot];
                    let answer = again.txn.safe_read_ts();
                    assert_eq!(answer, flight.horizon(again.txn.start_ts()), "step {at}");
                    again.answers.push(answer);
                }
            }
            Turn::End(Slot(slot)) => {
                if !asked.is_empty() {
                    drop(asked.remove(slot % asked.len()));
                }
            }
            Turn::Collect => {
                let watermark = db.gc_watermark();
                let waited_for = (writing.iter().map(Txn::start_ts))
                    .chain(asked.iter().flat_map(|asked| asked.answers.iter().copied()))
                    .chain(flight.in_flight.iter().map(|(_, start_ts)| *start_ts))
                    .min();
                match waited_for {
                    Some(least) => assert_eq!(watermark, least, "step {at}: the watermark"),
                    None => assert!(watermark >= flight.last_ts, "step {at}: the watermark"),
                }
                for key in 0..KEYS {
                    db.storage().gc_writes(&key_bytes(key), watermark);
                    db.storage().gc_data(&key_bytes(key), watermark);
                }
                for (slot, reader) in asked.iter().enumerate() {
                    for (&answer, key) in reader
                        .answers
                        .iter()
                        .flat_map(|a| (0..KEYS).map(move |k| (a, k)))
                    {
                        let read = db.storage().read_committed(&key_bytes(key), answer);
                        let read = read.unwrap_or_else(|error| {
                            panic!(
                                "step {at}: transaction {slot} reads key {key} at its answer \
                                 {answer}, after a collection below {watermark}: {error}"
                            )
                        });
                        assert_eq!(
                            read,
                            flight.at(key, answer).map(|value| vec![value]),
                            "step {at}: transaction {slot} reads key {key} at its answer \
                             {answer} otherwise after a collection below {watermark}"
                        );
                    }
                }
            }
        }
        assert_eq!(
            db.inflight_writes().len(),
            flight.in_flight.len(),
            "step {at}: the writers in flight"
        );
    }
}
