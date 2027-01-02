//! The costs of kovan-mvcc that a change to its commit or to its version store moves: reads at
//! several depths of a key's history, `begin`, commits, Serializable commits, commits on
//! threads that share no key, reads beside a writer, collections.
//!
//! It uses only API that 0.2.6 has, so that it runs on both sides of a change:
//! `tools/bench-ab.py --base <before> --head <after> -p kovan-mvcc --bench mvcc`.

use criterion::{BenchmarkId, Criterion, black_box, criterion_group, criterion_main};
use kovan_mvcc::{InMemoryStorage, IsolationLevel, KovanMVCC, Storage, WriteInfo, WriteKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const KEY: &[u8] = b"key";

fn value(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

/// Commits one more version of `key`.
fn put(db: &KovanMVCC, key: &[u8], v: u64) {
    let mut txn = db.begin();
    txn.write(key, value(v)).unwrap();
    txn.commit().unwrap();
}

/// Drops the versions of `key` that no transaction beginning now can read.
fn collect(db: &KovanMVCC, key: &[u8]) {
    let watermark = db.gc_watermark();
    db.storage().gc_writes(key, watermark);
    db.storage().gc_data(key, watermark);
}

/// A read of the newest version of a key that has 1, 16 and 1,000.
fn read_newest(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_read_newest");
    for versions in [1u64, 16, 1_000] {
        let db = KovanMVCC::new();
        for v in 0..versions {
            put(&db, KEY, v);
        }
        let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
        group.bench_function(BenchmarkId::from_parameter(versions), |b| {
            b.iter(|| black_box(reader.read(black_box(KEY))))
        });
    }
    group.finish();
}

/// A read 10, 100 and 500 versions back in a key's 1,000: the reader's snapshot is that old.
fn read_back(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_read_back");
    for back in [10u64, 100, 500] {
        let db = KovanMVCC::new();
        for v in 0..1_000 - back {
            put(&db, KEY, v);
        }
        let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
        for v in 1_000 - back..1_000 {
            put(&db, KEY, v);
        }
        group.bench_function(BenchmarkId::from_parameter(back), |b| {
            b.iter(|| black_box(reader.read(black_box(KEY))))
        });
    }
    group.finish();
}

/// A read of a key that was never written.
fn read_absent(c: &mut Criterion) {
    let db = KovanMVCC::new();
    for v in 0..16 {
        put(&db, KEY, v);
    }
    let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    c.bench_function("mvcc_read_absent", |b| {
        b.iter(|| black_box(reader.read(black_box(b"absent"))))
    });
}

/// A transaction begun and dropped.
fn begin(c: &mut Criterion) {
    let db = KovanMVCC::new();
    c.bench_function("mvcc_begin_drop", |b| {
        b.iter(|| drop(black_box(db.begin())))
    });
}

/// A transaction that writes 1 and 10 keys, from `begin` to the end of its commit.
fn commit(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_commit");
    for keys in [1usize, 10] {
        let db = KovanMVCC::new();
        let names: Vec<Vec<u8>> = (0..keys).map(|k| format!("key{k}").into_bytes()).collect();
        group.bench_function(BenchmarkId::from_parameter(keys), |b| {
            b.iter_custom(|iters| {
                let start = Instant::now();
                for i in 0..iters {
                    let mut txn = db.begin();
                    for name in &names {
                        txn.write(name, value(i)).unwrap();
                    }
                    black_box(txn.commit().unwrap());
                }
                let elapsed = start.elapsed();
                // Outside the measure: a key's history is as long as one sample makes it.
                for name in &names {
                    collect(&db, name);
                }
                elapsed
            })
        });
    }
    group.finish();
}

/// A Serializable transaction that reads 1, 10 and 100 keys and writes one, from `begin` to
/// the end of its commit.
fn serializable_commit(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_serializable_commit");
    for reads in [1usize, 10, 100] {
        let db = KovanMVCC::new();
        let names: Vec<Vec<u8>> = (0..reads)
            .map(|k| format!("read{k}").into_bytes())
            .collect();
        for name in &names {
            put(&db, name, 0);
        }
        group.bench_function(BenchmarkId::from_parameter(reads), |b| {
            b.iter_custom(|iters| {
                let start = Instant::now();
                for i in 0..iters {
                    let mut txn = db.begin_with_isolation(IsolationLevel::Serializable);
                    for name in &names {
                        black_box(txn.read(name).unwrap());
                    }
                    txn.write(b"written", value(i)).unwrap();
                    black_box(txn.commit().unwrap());
                }
                let elapsed = start.elapsed();
                collect(&db, b"written");
                elapsed
            })
        });
    }
    group.finish();
}

/// One commit of one key on each of 1, 4, 8 and 16 threads that share no key.
fn commit_threads(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_commit_threads");
    group.sample_size(20);
    for threads in [1usize, 4, 8, 16] {
        let db = Arc::new(KovanMVCC::new());
        let names: Vec<Vec<u8>> = (0..threads)
            .map(|t| format!("thread{t}").into_bytes())
            .collect();
        group.bench_function(BenchmarkId::from_parameter(threads), |b| {
            b.iter_custom(|iters| {
                let barrier = Arc::new(Barrier::new(threads + 1));
                let workers: Vec<_> = names
                    .iter()
                    .map(|name| {
                        let (db, barrier, name) = (db.clone(), barrier.clone(), name.clone());
                        thread::spawn(move || {
                            barrier.wait();
                            for i in 0..iters {
                                let mut txn = db.begin();
                                txn.write(&name, value(i)).unwrap();
                                black_box(txn.commit().unwrap());
                            }
                        })
                    })
                    .collect();
                barrier.wait();
                let start = Instant::now();
                for worker in workers {
                    worker.join().unwrap();
                }
                let elapsed = start.elapsed();
                for name in &names {
                    collect(&db, name);
                }
                elapsed
            })
        });
    }
    group.finish();
}

/// A transaction begun to read one key, while another thread commits that key in a loop. A
/// read that meets the writer's lock waits as the default back-off says, and may give up.
fn read_beside_writer(c: &mut Criterion) {
    let db = Arc::new(KovanMVCC::new());
    put(&db, KEY, 0);
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, stop) = (db.clone(), stop.clone());
        thread::spawn(move || {
            let mut v = 1u64;
            while !stop.load(Ordering::Relaxed) {
                let mut txn = db.begin();
                txn.write(KEY, value(v)).unwrap();
                let _ = black_box(txn.commit());
                v += 1;
                if v.is_multiple_of(256) {
                    collect(&db, KEY);
                }
            }
        })
    };
    c.bench_function("mvcc_read_beside_writer", |b| {
        b.iter(|| {
            let reader = db.begin();
            black_box(reader.read(black_box(KEY)))
        })
    });
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
}

/// The collection of a key's 1, 10 and 1,000 versions under the watermark, on the storage
/// itself: every version but the newest goes.
fn collection(c: &mut Criterion) {
    let mut group = c.benchmark_group("mvcc_collection");
    for versions in [1u64, 10, 1_000] {
        let storage = InMemoryStorage::new();
        let mut next = 1u64;
        group.bench_function(BenchmarkId::from_parameter(versions), |b| {
            b.iter_custom(|iters| {
                let mut measured = Duration::ZERO;
                for _ in 0..iters {
                    for _ in 0..versions {
                        // A version: its data at the writer's start, its record at the commit.
                        storage.put_data(KEY, next, Arc::new(value(next)));
                        let committed = WriteInfo {
                            start_ts: next,
                            kind: WriteKind::Put,
                        };
                        storage.put_write(KEY, next + 1, committed);
                        next += 2;
                    }
                    let start = Instant::now();
                    black_box(storage.gc_writes(KEY, next));
                    black_box(storage.gc_data(KEY, next));
                    measured += start.elapsed();
                }
                measured
            })
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    read_newest,
    read_back,
    read_absent,
    begin,
    commit,
    serializable_commit,
    commit_threads,
    read_beside_writer,
    collection
);
criterion_main!(benches);
