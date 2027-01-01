//! One workload of kovan a run, a fixed amount of work each, so that the counts `run.sh`
//! takes of two trees can be compared. Only API that kovan 0.2.6 already has, so the same
//! source builds against every tree.
//!
//! `perf-ab <workload>`; it prints one line when the workload has run to its end. The
//! workloads that start no kovan are `none` (the process alone) and `idle-threads` (the
//! threads alone): `compare.py` takes them from the others.

use std::hint::black_box;
use std::sync::Arc;

use kovan::Atom;
use kovan_map::{HashMap, HopscotchMap};
use kovan_mvcc::{InMemoryStorage, IsolationLevel, KovanMVCC, Storage, WriteInfo, WriteKind};
use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::disruptor::{
    AlertException, BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor, DisruptorBuilder,
    MultiProducerSequencer, ProcessingSequenceBarrier, Sequence, Sequencer,
    SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use kovan_queue::seg_queue::SegQueue;
use kovan_stm::Stm;

/// Threads `idle-threads` and `threads` run, one after the other.
const THREADS: usize = 64;
/// Calls of `pin-loop`, `atom-load`, the two `disruptor-publish` workloads, the gets of the maps
/// and the pairs of the queues and channels.
const OPS: u64 = 1_000_000;
/// Stores of `atom-store`, keys of the maps and transactions of `stm`.
const WRITES: u64 = 100_000;
/// Transactions of `mvcc`, of `mvcc-read` and of `mvcc-serializable`.
const MVCC_TXNS: u64 = 10_000;
/// Keys of `mvcc-fill` and `mvcc-collect`, and the versions under each; `mvcc-keys` puts as
/// many versions, one under a key.
const MVCC_KEYS: u64 = 100;
const MVCC_VERSIONS: u64 = 1_000;
/// Capacity of the bounded queue and channel.
const CAPACITY: usize = 1024;

/// The keys of the mvcc workloads, at the start of a page. libc compares two short keys one
/// way when either lies in the last 32 bytes of a page and another way when neither does,
/// nine instructions and about six cycles apart, and where a literal lies is the linker's
/// choice: two trees whose reads run the same code counted differently for that alone.
#[repr(C, align(4096))]
struct Keys {
    key: [u8; 3],
    read: [u8; 4],
}

static KEYS: Keys = Keys {
    key: *b"key",
    read: *b"read",
};

/// The key every mvcc workload writes.
fn key() -> &'static str {
    std::str::from_utf8(&KEYS.key).expect("the key is ASCII")
}

/// The key `mvcc-serializable` reads.
fn read_key() -> &'static str {
    std::str::from_utf8(&KEYS.read).expect("the key is ASCII")
}
/// Keys of a small map, and the small maps made one after the other.
const SMALL: u64 = 1_000;

fn pin_once() {
    let guard = kovan::pin();
    black_box(&guard);
    drop(guard);
}

fn in_turn(work: fn()) {
    for _ in 0..THREADS {
        std::thread::spawn(work)
            .join()
            .expect("the thread ran to its end");
    }
}

fn atom_load() {
    let atom = Atom::new(1_u64);
    for _ in 0..OPS {
        black_box(*black_box(&atom).load());
    }
}

fn atom_store() {
    let atom = Atom::new(0_u64);
    for i in 0..WRITES {
        black_box(&atom).store(black_box(i));
    }
    kovan::flush();
}

/// Inserts, gets and removes, on one map type: the two have the same methods and no trait.
macro_rules! map_workload {
    ($map:expr) => {{
        let map = $map;
        for key in 0..WRITES {
            black_box(map.insert(black_box(key), key));
        }
        for i in 0..OPS {
            assert!(black_box(map.get(&black_box(i % WRITES))).is_some());
        }
        for key in 0..WRITES {
            assert!(black_box(map.remove(&black_box(key))).is_some());
        }
    }};
}

/// The inserts alone: with them, the tables the map grows through and what its drop frees.
macro_rules! map_fill {
    ($map:expr) => {{
        let map = $map;
        for key in 0..WRITES {
            black_box(map.insert(black_box(key), key));
        }
    }};
}

/// A small map made, filled and dropped, `SMALL` times over.
macro_rules! map_small {
    ($map:expr) => {{
        for _ in 0..SMALL {
            let map = $map;
            for key in 0..SMALL {
                black_box(map.insert(black_box(key), key));
            }
        }
    }};
}

/// Gets on a small map that stays as it is.
macro_rules! map_small_get {
    ($map:expr) => {{
        let map = $map;
        for key in 0..SMALL {
            map.insert(key, key);
        }
        for i in 0..OPS {
            assert!(black_box(map.get(&black_box(i % SMALL))).is_some());
        }
    }};
}

fn queue_array() {
    let queue = ArrayQueue::<u64>::new(CAPACITY);
    for i in 0..OPS {
        assert!(black_box(&queue).push(black_box(i)).is_ok());
        assert!(black_box(queue.pop()).is_some());
    }
}

fn queue_seg() {
    let queue = SegQueue::<u64>::new();
    for i in 0..OPS {
        black_box(&queue).push(black_box(i));
        assert!(black_box(queue.pop()).is_some());
    }
}

/// Publishes into a disruptor with no handler: nothing gates the producer, so it never waits.
fn disruptor_publish(builder: DisruptorBuilder<u64, fn() -> u64>) {
    let mut producer = builder.build().start();
    for i in 0..OPS {
        black_box(&mut producer).publish(|event| *event = black_box(i));
    }
}

/// One event through a ring on one thread: claimed, published, waited for through a
/// consumer's barrier, and the consumer's sequence stored. The event is there when the barrier
/// is asked, so this is what a consumer pays an event with no wait in it, and what a producer
/// pays in a ring that a consumer gates.
fn disruptor_pass(wait: Arc<dyn WaitStrategy>, many: bool) {
    let sequencer: Arc<dyn Sequencer> = if many {
        Arc::new(MultiProducerSequencer::new(CAPACITY, wait.clone()))
    } else {
        Arc::new(SingleProducerSequencer::new(CAPACITY, wait.clone()))
    };
    let barrier = ProcessingSequenceBarrier::new(wait, sequencer.clone(), sequencer.clone());
    let consumed = Arc::new(Sequence::new(-1));
    sequencer.add_gating_sequences(vec![consumed.clone()]);
    for _ in 0..OPS {
        let next = black_box(&sequencer).next();
        sequencer.publish(next);
        // The tests a processor makes of the answer (`BatchEventProcessor::run`).
        match black_box(&barrier).wait_for(next) {
            Ok(available) if next > available => panic!("the event is not there"),
            Ok(available) => consumed.set(available),
            Err(AlertException) => panic!("nobody alerted the barrier"),
        }
    }
}

/// A wait strategy of the program's own, which answers the cursor as the busy-spin strategy
/// of the crate does.
struct Plain;

impl WaitStrategy for Plain {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        loop {
            let alerted = barrier.is_alerted();
            let available = dependent.get_cursor();
            if available >= sequence {
                return Ok(available);
            }
            if alerted {
                return Err(AlertException);
            }
            std::hint::spin_loop();
        }
    }

    fn signal_all_when_blocking(&self) {}
}

/// Send and receive pairs on one thread: the channel holds at most one value, so neither
/// side waits. The two flavors have the same methods and no trait.
macro_rules! channel_workload {
    ($channel:expr) => {{
        let (sender, receiver) = $channel;
        for i in 0..OPS {
            black_box(&sender).send(black_box(i));
            assert!(black_box(receiver.try_recv()).is_some());
        }
    }};
}

fn stm() {
    let stm = Stm::new();
    let var = stm.tvar(0_u64);
    for _ in 0..WRITES {
        stm.atomically(|tx| {
            let value = tx.load(&var)?;
            tx.store(&var, value + 1)?;
            Ok(())
        });
    }
    assert_eq!(stm.atomically(|tx| tx.load(&var)), WRITES);
}

fn mvcc(db: &KovanMVCC) {
    let key = key();
    for i in 0..MVCC_TXNS {
        let mut txn = db.begin();
        txn.write(key, black_box(i.to_le_bytes().to_vec()))
            .expect("the write was buffered");
        black_box(txn.commit().expect("no transaction is in the way"));
    }
}

/// `MVCC_TXNS` Serializable transactions that each read one key and write another: every
/// commit validates the key it read. Its count less that of `mvcc` is the read's and the
/// validation's.
fn mvcc_serializable() {
    let db = KovanMVCC::new();
    let (key, read) = (key(), read_key());
    let mut seed = db.begin();
    seed.write(read, vec![0]).expect("the write was buffered");
    seed.commit().expect("no transaction is in the way");
    for i in 0..MVCC_TXNS {
        let mut txn = db.begin_with_isolation(IsolationLevel::Serializable);
        black_box(txn.read(black_box(read)).expect("no commit holds the key"));
        txn.write(key, black_box(i.to_le_bytes().to_vec()))
            .expect("the write was buffered");
        black_box(txn.commit().expect("no transaction is in the way"));
    }
}

/// The commits of `mvcc`, then one transaction reads the key's newest version `OPS` times:
/// its count less that of `mvcc` is the reads'.
fn mvcc_read() {
    let db = KovanMVCC::new();
    mvcc(&db);
    let reader = db.begin();
    let key = key();
    for _ in 0..OPS {
        black_box(
            reader
                .read(black_box(key))
                .expect("no commit holds the key"),
        );
    }
}

/// One committed version under one key, put by the storage's own calls, and `OPS` calls of
/// the storage's `read_committed` above it.
fn mvcc_committed() {
    let storage = InMemoryStorage::new();
    let key = key().as_bytes();
    storage.put_data(key, 1, Arc::new(1u64.to_le_bytes().to_vec()));
    let committed = WriteInfo {
        start_ts: 1,
        kind: WriteKind::Put,
    };
    storage.put_write(key, 2, committed);
    for _ in 0..OPS {
        black_box(
            storage
                .read_committed(black_box(key), 3)
                .expect("the data is there"),
        );
    }
    std::mem::forget(storage);
}

/// Four open transactions, and `OPS` calls of `gc_watermark` beside them. With `in_flight` a
/// writer is registered in flight for all of them, as an embedder with external apply has it;
/// without, no writer was ever registered.
fn mvcc_watermark(in_flight: bool) {
    let db = KovanMVCC::new();
    let open: Vec<_> = (0..4).map(|_| db.begin()).collect();
    if in_flight {
        db.inflight_writes()
            .register(open[0].txn_id(), open[0].start_ts());
    }
    for _ in 0..OPS {
        black_box(db.gc_watermark());
    }
    drop(open);
}

/// One transaction, no writer in flight, and `OPS` calls for its read horizon: the database's
/// `safe_read_ts` of its `start_ts`, or with `held` the transaction's own, which holds the
/// answer.
fn mvcc_horizon(held: bool) {
    let db = KovanMVCC::new();
    let mut txn = db.begin();
    for _ in 0..OPS {
        black_box(if held {
            txn.safe_read_ts()
        } else {
            db.safe_read_ts(black_box(txn.start_ts()))
        });
    }
}

/// `versions` committed versions under each of `keys` keys, put by the storage's own calls;
/// with `collect`, every key's versions but its newest are then collected. The count of
/// `mvcc-collect` less that of `mvcc-fill` is the collection's. No workload pays for the drop
/// of what is left.
fn mvcc_store(keys: u64, versions: u64, collect: bool) {
    let storage = InMemoryStorage::new();
    let mut ts = 1;
    for key in 0..keys {
        let key = key.to_le_bytes();
        for _ in 0..versions {
            storage.put_data(&key, ts, Arc::new(ts.to_le_bytes().to_vec()));
            let committed = WriteInfo {
                start_ts: ts,
                kind: WriteKind::Put,
            };
            storage.put_write(&key, ts + 1, committed);
            ts += 2;
        }
    }
    if collect {
        for key in 0..keys {
            let key = key.to_le_bytes();
            black_box(storage.gc_writes(&key, ts));
            black_box(storage.gc_data(&key, ts));
        }
    }
    std::mem::forget(storage);
}

fn main() {
    let workload = std::env::args().nth(1).unwrap_or_default();
    match workload.as_str() {
        "none" => {}
        "idle-threads" => in_turn(|| {}),
        "pin-first" => pin_once(),
        "pin-loop" => {
            pin_once();
            for _ in 0..OPS {
                pin_once();
            }
        }
        "atom-load" => atom_load(),
        "atom-store" => atom_store(),
        "threads" => in_turn(pin_once),
        "map-chained" => map_workload!(HashMap::<u64, u64>::new()),
        "map-hopscotch" => map_workload!(HopscotchMap::<u64, u64>::new()),
        "map-chained-fill" => map_fill!(HashMap::<u64, u64>::new()),
        "map-hopscotch-fill" => map_fill!(HopscotchMap::<u64, u64>::new()),
        "map-chained-small" => map_small!(HashMap::<u64, u64>::new()),
        "map-hopscotch-small" => map_small!(HopscotchMap::<u64, u64>::new()),
        "map-chained-small-get" => map_small_get!(HashMap::<u64, u64>::new()),
        "map-hopscotch-small-get" => map_small_get!(HopscotchMap::<u64, u64>::new()),
        "queue-array" => queue_array(),
        "queue-seg" => queue_seg(),
        "disruptor-publish" => disruptor_publish(Disruptor::builder(|| 0_u64)),
        "disruptor-publish-multi" => {
            disruptor_publish(Disruptor::builder((|| 0_u64) as fn() -> u64).multi_producer())
        }
        "disruptor-pass" => disruptor_pass(Arc::new(BusySpinWaitStrategy), false),
        "disruptor-pass-yield" => disruptor_pass(Arc::new(YieldingWaitStrategy), false),
        "disruptor-pass-block" => disruptor_pass(Arc::new(BlockingWaitStrategy::new()), false),
        "disruptor-pass-own" => disruptor_pass(Arc::new(Plain), false),
        "disruptor-pass-multi" => disruptor_pass(Arc::new(BusySpinWaitStrategy), true),
        "disruptor-pass-multi-block" => disruptor_pass(Arc::new(BlockingWaitStrategy::new()), true),
        "channel-unbounded" => channel_workload!(kovan_channel::unbounded::<u64>()),
        "channel-bounded" => channel_workload!(kovan_channel::bounded::<u64>(CAPACITY)),
        "stm" => stm(),
        "mvcc" => mvcc(&KovanMVCC::new()),
        "mvcc-read" => mvcc_read(),
        "mvcc-committed" => mvcc_committed(),
        "mvcc-serializable" => mvcc_serializable(),
        "mvcc-fill" => mvcc_store(MVCC_KEYS, MVCC_VERSIONS, false),
        "mvcc-collect" => mvcc_store(MVCC_KEYS, MVCC_VERSIONS, true),
        "mvcc-keys" => mvcc_store(MVCC_KEYS * MVCC_VERSIONS, 1, false),
        "mvcc-watermark" => mvcc_watermark(false),
        "mvcc-watermark-flight" => mvcc_watermark(true),
        "mvcc-horizon" => mvcc_horizon(false),
        "mvcc-horizon-held" => mvcc_horizon(true),
        other => {
            eprintln!("perf-ab: unknown workload {other:?}; the list is in run.sh");
            std::process::exit(2);
        }
    }
    println!("{workload} done");
}
