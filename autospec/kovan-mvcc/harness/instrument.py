#!/usr/bin/env python3
"""instrument.py <kovan-mvcc crate> <copy> [defect]: a private copy of the kovan-mvcc crate that
records a trace event at each call the model of autospec/kovan-mvcc/spec has an action for. With
a defect named (DEFECTS below), the copy also carries that planted defect: a negative control,
whose traces the validation has to refuse.

The crate in the repository is not changed. Every hook is one text replacement below, named by
the event it records; a replacement whose text is not found exactly as often as it says stops
the script, so a change of the code under test cannot go unnoticed.
"""
import re, shutil, sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
if dst.exists():
    shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
here = Path(__file__).resolve().parent
shutil.copy(here / "autospec.rs", dst / "src" / "autospec.rs")

T0 = "let autospec_t0 = crate::autospec::now();\n"
T1 = "let autospec_t1 = crate::autospec::now();\n"
A = "crate::autospec::"
files = {}

def text(name):
    if name not in files:
        files[name] = (dst / "src" / name).read_text()
    return files[name]

def sub(name, event, old, new, times=1):
    n = text(name).count(old)
    if n != times:
        sys.exit(f"instrument.py: {name}: {event}: found {n} times, expected {times}:\n{old}")
    files[name] = files[name].replace(old, new)

def fields(parts):
    """("X(t)", "K(k)", ("ts", "n"), ("kind", "s", "str")) -> the format_args! of an event."""
    fmt, args = "", []
    for p in parts:
        if isinstance(p, str):
            fmt += "{}"; args.append(A + p)
        elif len(p) == 2:
            fmt += ',\\"%s\\":{}' % p[0]; args.append(p[1])
        else:
            fmt += ',\\"%s\\":\\"{%s}\\"' % (p[0], p[2]); args.append(p[1])
    return 'format_args!("%s"%s)' % (fmt, "".join(", " + a for a in args))

def emit(event, *parts):
    return f'{A}emit("{event}", autospec_t0, autospec_t1, {fields(parts)});\n'

def op(event, *parts):
    return f'{A}op("{event}", {fields(parts)});\n'

def timed(call, event, *parts):
    """The call with its interval, then its event."""
    return T0 + call + "\n" + T1 + emit(event, *parts)

ME = "X(self.txn_id)"
P, S, L, O = "percolator.rs", "storage.rs", "lock_table.rs", "timestamp_oracle.rs"

# ---------------------------------------------------------------- lib.rs
sub("lib.rs", "module", "pub mod backoff;\n", "pub mod autospec;\npub mod backoff;\n")

# ---------------------------------------------------------------- timestamps, begin
sub(P, "Ts, Max", """fn take_timestamp(oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u64 {
    let ts = oracle.get_timestamp();
    issued.fetch_max(ts, Ordering::SeqCst);
""", """fn take_timestamp(autospec_x: u128, oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u64 {
""" + timed(f"let ts = {A}unwinds(autospec_x, || oracle.get_timestamp());", "Ts", "X(autospec_x)", ("ts", "ts"))
    + timed("let autospec_prev = issued.fetch_max(ts, Ordering::SeqCst);", "Max", "X(autospec_x)", ("prev", "autospec_prev")))
sub(P, "OpBegin, BgReg1, BgReg2", """        self.active_txns
            .register(txn_id, self.issued.load(Ordering::SeqCst));
        let start_ts = take_timestamp(&*self.ts_oracle, &self.issued);
        self.active_txns.register(txn_id, start_ts);
""", timed("let autospec_bound = self.issued.load(Ordering::SeqCst);", "OpBegin", "X(txn_id)",
           ("lvl", A + "level(isolation_level)", ""), ("bound", "autospec_bound"))
    + timed("self.active_txns.register(txn_id, autospec_bound);", "BgReg1", "X(txn_id)")
    + "let start_ts = take_timestamp(txn_id, &*self.ts_oracle, &self.issued);\n"
    + timed("self.active_txns.register(txn_id, start_ts);", "BgReg2", "X(txn_id)", ("start_ts", "start_ts")))

# ---------------------------------------------------------------- read, write, delete
sub(P, "OpRead", "            // Track in read_set for Serializable even on local hits\n",
    op("OpRead", ME, "K(key)", ("buffered", "true")))
sub(P, "OpRead", "        // Determine read timestamp based on isolation level\n",
    op("OpRead", ME, "K(key)", ("buffered", "false")))
sub(P, "Ts of a read", "IsolationLevel::ReadCommitted => take_timestamp(&*self.ts_oracle, &self.issued),",
    "IsolationLevel::ReadCommitted => take_timestamp(self.txn_id, &*self.ts_oracle, &self.issued),")
sub(P, "RdLock", """            if let Some(lock) = self.storage.get_lock(key)
                && lock.start_ts <= read_ts
            {
""", T0 + "let autospec_lock = self.storage.get_lock(key);\n" + T1
    + "let autospec_blocked = autospec_lock.as_ref().is_some_and(|l| l.start_ts <= read_ts);\n"
    + "let autospec_saw = |then: &str| { "
    + emit("RdLock", ME, "K(key)", "Lock(&autospec_lock)", ("then", "then", "")) + " };\n"
    + """if !autospec_blocked { autospec_saw("go"); }
            if let Some(lock) = autospec_lock.clone()
                && autospec_blocked
            {
""")
sub(P, "RdLock of its own", "                    // Read-your-own-writes (already prewritten)\n",
    f'{A}unmodeled("a read of a key the transaction holds locked");\n')
for action, then in (("Retry", "wait"), ("Yield", "wait"), ("Abort", "stop")):
    sub(P, "RdLock " + then, f"                    BackoffAction::{action} => {{\n",
        f'                    BackoffAction::{action} => {{\nautospec_saw("{then}");\n')
sub(P, "RdRec", "            if let Some((commit_ts, write_info)) = self.storage.get_latest_commit(key, read_ts) {\n",
    timed("let autospec_rec = self.storage.get_latest_commit(key, read_ts);", "RdRec", ME, "K(key)", "Rec(&autospec_rec)")
    + "            if let Some((commit_ts, write_info)) = autospec_rec {\n")
sub(P, "RdData", "                        return match self.storage.get_data(key, write_info.start_ts) {\n",
    timed("let autospec_data = self.storage.get_data(key, write_info.start_ts);", "RdData", ME, "K(key)",
          ("found", "autospec_data.is_some()"))
    + "                        return match autospec_data {\n")
sub(P, "OpWrite put", """    pub fn write(&mut self, key: impl AsRef<[u8]>, value: Vec<u8>) -> Result<(), MvccError> {
        let key = key.as_ref();
""", """    pub fn write(&mut self, key: impl AsRef<[u8]>, value: Vec<u8>) -> Result<(), MvccError> {
        let key = key.as_ref();
""" + op("OpWrite", ME, "K(key)", ("kind", '"put"', "")))
sub(P, "OpWrite del", """    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<(), MvccError> {
        let key = key.as_ref();
""", """    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<(), MvccError> {
        let key = key.as_ref();
""" + op("OpWrite", ME, "K(key)", ("kind", '"del"', "")))

# ---------------------------------------------------------------- commit
sub(P, "OpCommit", """        self.committed = true;
        let result = self.commit_registered();
""", op("OpCommit", ME) + """        self.committed = true;
        let result = self.commit_registered();
""")
sub(P, "CmUnreg, Answer", """        self.active_txns.unregister(self.txn_id);
        result
""", timed("self.active_txns.unregister(self.txn_id);", "CmUnreg", ME)
    + op("Answer", ME, ("err", A + "error(&result)", ""), ("ts", "result.as_ref().map_or(0, |ts| *ts)"))
    + "        result\n")
sub(P, "SsLock, CmSunlock", "            Some(self.ssi_commit_lock.lock())\n",
    timed("let autospec_guard = self.ssi_commit_lock.lock();", "SsLock", ME)
    + f"            Some({A}Held::new(autospec_guard, self.txn_id))\n")
sub(P, "SsVal", """                if let Some((commit_ts, _)) = self.storage.get_latest_commit(&key, u64::MAX)
                    && commit_ts > self.start_ts
""", timed("let autospec_rec = self.storage.get_latest_commit(&key, u64::MAX);", "SsVal", ME, "K(&key)", "Rec(&autospec_rec)")
    + """                if let Some((commit_ts, _)) = autospec_rec
                    && commit_ts > self.start_ts
""")
sub(P, "Ts of a commit", "        let commit_ts = take_timestamp(&*self.ts_oracle, &self.issued);\n",
    "        let commit_ts = take_timestamp(self.txn_id, &*self.ts_oracle, &self.issued);\n")
sub(P, "a primary that fails", "            // Failed commit: no visible effects; stop excluding this writer.\n",
    f'{A}unmodeled("a commit whose primary lock is gone");\n')
sub(P, "CmInflight", """        if !self.external_apply {
            self.inflight_writes.unregister(self.txn_id);
        }
""", timed("""        if !self.external_apply {
            self.inflight_writes.unregister(self.txn_id);
        }""", "CmInflight", ME))

sub(P, "PwLock", "            if let Err(e) = self.storage.put_lock(key, lock_info.clone()) {\n",
    timed("let autospec_put = self.storage.put_lock(key, lock_info.clone());", "PwLock", ME, "K(key)",
          ("holder", A + "taken(&autospec_put)", ":x"))
    + "            if let Err(e) = autospec_put {\n")
sub(P, "PwRel", "self.storage.delete_lock(acquired_key);\n",
    timed("self.storage.delete_lock(acquired_key);", "PwRel", ME, "K(acquired_key)"), times=3)
sub(P, "PwCheck", "            if let Some((commit_ts, write_info)) = self.storage.get_latest_write(key, u64::MAX) {\n",
    timed("let autospec_rec = self.storage.get_latest_write(key, u64::MAX);", "PwCheck", ME, "K(key)", "Rec(&autospec_rec)")
    + "            if let Some((commit_ts, write_info)) = autospec_rec {\n")
sub(P, "PwData", "                self.storage.put_data(key, self.start_ts, value.clone());\n",
    timed("self.storage.put_data(key, self.start_ts, value.clone());", "PwData", ME, "K(key)"))

sub(P, "CpGet", """        let lock =
            self.storage
                .get_lock(primary_key)
                .ok_or_else(|| MvccError::PrimaryLockMissing {
""", timed("let autospec_lock = self.storage.get_lock(primary_key);", "CpGet", ME, "K(primary_key)", "Lock(&autospec_lock)")
    + """        let lock = autospec_lock
                .ok_or_else(|| MvccError::PrimaryLockMissing {
""")
sub(P, "CpPut", "        self.storage.put_write(primary_key, commit_ts, write_info);\n",
    timed("self.storage.put_write(primary_key, commit_ts, write_info);", "CpPut", ME, "K(primary_key)",
          ("ts", "commit_ts"), ("kind", A + "kind(kind)", "")))
sub(P, "CpDel", "        self.storage.delete_lock(primary_key);\n",
    timed("self.storage.delete_lock(primary_key);", "CpDel", ME, "K(primary_key)"))
sub(P, "CsPut", "            self.storage.put_write(&key, commit_ts, write_info);\n",
    timed("self.storage.put_write(&key, commit_ts, write_info);", "CsPut", ME, "K(&key)",
          ("ts", "commit_ts"), ("kind", A + "kind(kind)", "")))
sub(P, "CsGet, CsDel", """            // Clean up the lock if it's still ours
            if let Some(lock) = self.storage.get_lock(&key)
                && lock.txn_id == self.txn_id
            {
                self.storage.delete_lock(&key);
            }
""", timed("let autospec_lock = self.storage.get_lock(&key);", "CsGet", ME, "K(&key)", "Lock(&autospec_lock)")
    + """            if let Some(lock) = autospec_lock
                && lock.txn_id == self.txn_id
            {
""" + timed("self.storage.delete_lock(&key);", "CsDel", ME, "K(&key)") + "            }\n")

# ---------------------------------------------------------------- rollback, drop
sub(P, "RbInflight", """        // A rolled-back writer has no visible effects: stop excluding it.
        self.inflight_writes.unregister(self.txn_id);
""", timed("self.inflight_writes.unregister(self.txn_id);", "RbInflight", ME))
sub(P, "RbGet, RbDLock, RbDData", """            // and must not write rollback records that could poison concurrent prewrites.
            if let Some(lock) = self.storage.get_lock(&key)
                && lock.txn_id == self.txn_id
            {
                self.storage.delete_lock(&key);
                self.storage.delete_data(&key, self.start_ts);
""", timed("let autospec_lock = self.storage.get_lock(&key);", "RbGet", ME, "K(&key)", "Lock(&autospec_lock)")
    + """            if let Some(lock) = autospec_lock
                && lock.txn_id == self.txn_id
            {
""" + timed("self.storage.delete_lock(&key);", "RbDLock", ME, "K(&key)")
    + timed("self.storage.delete_data(&key, self.start_ts);", "RbDData", ME, "K(&key)"))
sub(P, "RbRec", "                self.storage.put_write(&key, self.start_ts, rollback_info);\n",
    timed("self.storage.put_write(&key, self.start_ts, rollback_info);", "RbRec", ME, "K(&key)"))
sub(P, "OpDrop, CmUnreg", """        if !self.committed {
            self.rollback();
            // Unregistered once its data is rolled back, as in `commit`.
            self.active_txns.unregister(self.txn_id);
""", "        if !self.committed {\n" + f"if !{A}unwinding(self.txn_id) {{ " + op("OpDrop", ME) + "}\n"
    + "            self.rollback();\n" + timed("self.active_txns.unregister(self.txn_id);", "CmUnreg", ME))

# ---------------------------------------------------------------- the registries
WALKS = """for (_, ts) in self.%s.iter() {
"""
def walk(field):
    """One `next` of a walk, with its interval."""
    return (f"{A}walk();\nlet mut autospec_iter = self.{field}.iter();\nloop {{\n" + T0
            + "let Some((autospec_u, ts)) = autospec_iter.next() else { break };\n" + T1
            + f"{A}met(autospec_u, ts, autospec_t0, autospec_t1);\n")
sub(P, "OpRegister", "        self.writers.insert_if_absent(txn_id, start_ts);\n",
    timed("self.writers.insert_if_absent(txn_id, start_ts);", "OpRegister", "X(txn_id)"))
sub(P, "ErEpoch", "        self.insert_epoch.fetch_add(1, Ordering::Release);\n",
    timed("let autospec_e = self.insert_epoch.fetch_add(1, Ordering::Release);", "ErEpoch", "X(txn_id)", ("epoch", "autospec_e")))
sub(P, "SrE1", "            let before = self.insert_epoch.load(Ordering::Acquire);\n",
    T0 + "let before = self.insert_epoch.load(Ordering::Acquire);\n" + T1
    + "let autospec_pass = (autospec_t0, autospec_t1);\n")
sub(P, "SrWalk", "            " + WALKS % "writers", walk("writers"))
sub(P, "SrE2", """            if self.insert_epoch.load(Ordering::Acquire) == before {
""", f'{A}walked("SrE1", autospec_pass.0, autospec_pass.1, '
    + 'format_args!("{},\\"epoch\\":{before}", ' + A + 'caller()), "SrWalk", &' + A + "caller().to_string());\n"
    + timed("let autospec_after = self.insert_epoch.load(Ordering::Acquire);", "SrE2", "caller()", ("epoch", "autospec_after"))
    + "            if autospec_after == before {\n")
sub(P, "ApMark", """    pub fn mark_txn_applied(&self, txn_id: u128) {
        self.inflight_writes.unregister(txn_id);
""", "    pub fn mark_txn_applied(&self, txn_id: u128) {\n"
    + timed("self.inflight_writes.unregister(txn_id);", "ApMark", "X(txn_id)"))

# The first of the two walks of the active registry is gc_watermark's. The second, the one with an
# age, is called by a collector of its own, which records the walk (scenario `aged`).
sub(P, "GcWalk", """    pub fn min_active_ts(&self) -> Option<u64> {
        let mut min = None;
        """ + WALKS % "txns", "    pub fn min_active_ts(&self) -> Option<u64> {\n        let mut min = None;\n" + walk("txns"))
sub(P, "GcWalk with an age", "        " + WALKS % "txns" + "            if ts >= cutoff {\n", walk("txns") + "            if ts >= cutoff {\n")
sub(P, "GcLoad, GcMark", """        let bound = self.issued.load(Ordering::SeqCst);
        self.active_txns
            .min_active_ts()
            .map_or(bound, |least| least.min(bound))
""", T0 + "let bound = self.issued.load(Ordering::SeqCst);\n" + T1
    + "let autospec_w = self.active_txns.min_active_ts().map_or(bound, |least| least.min(bound));\n"
    + f'{A}walked("GcLoad", autospec_t0, autospec_t1, format_args!(",\\"bound\\":{{bound}}"), "GcWalk", "");\n'
    + op("GcMark", ("w", "autospec_w")) + "autospec_w\n")

# What the last event of a run compares, which the public API does not show.
sub(P, "Final", "impl Default for ActiveTxnRegistry {\n", """impl ActiveTxnRegistry {
    pub fn autospec_entries(&self) -> Vec<(u128, u64)> { self.txns.iter().collect() }
}
impl InflightWriteRegistry {
    pub fn autospec_entries(&self) -> Vec<(u128, u64)> { self.writers.iter().collect() }
}
impl KovanMVCC {
    pub fn autospec_mutex_free(&self) -> bool { self.ssi_commit_lock.try_lock().is_some() }
}

impl Default for ActiveTxnRegistry {
""")

# ---------------------------------------------------------------- storage.rs: the collector's calls
sub(S, "GcWrites", "    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {\n",
    "    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {\n" + T0 + "let autospec_removed = (|| {\n")
sub(S, "GcWrites", "        remove_below(&mut map, keep_ts)\n    }\n",
    "        remove_below(&mut map, keep_ts)\n        })();\n" + T1
    + emit("GcWrites", "K(key)", ("removed", "autospec_removed")) + "autospec_removed\n    }\n")
sub(S, "GcDataKeep", "        let keep_start = match self.writes.get(key) {\n",
    T0 + "        let keep_start = match self.writes.get(key) {\n")
sub(S, "GcDataKeep, nothing", """                None => return 0,
            },
            None => return 0,
        };
        let Some(map_mutex) = self.data.get(key) else {
            return 0;
        };
        remove_below(&mut map_mutex.lock(), keep_start)
""", f"""                None => return {A}keeps_nothing(key, autospec_t0),
            }},
            None => return {A}keeps_nothing(key, autospec_t0),
        }};
""" + T1 + emit("GcDataKeep", "K(key)", ("keep", "keep_start")) + T0
    + """        let autospec_removed = self.data.get(key)
            .map_or(0, |map_mutex| remove_below(&mut map_mutex.lock(), keep_start));
""" + T1 + emit("GcDataCut", "K(key)", ("removed", "autospec_removed")) + "autospec_removed\n")

# ---------------------------------------------------------------- lock_table.rs
sub(L, "Claim", "        match self.locks.insert_if_absent(key.to_vec(), lock_info.clone()) {\n",
    timed("let autospec_old = self.locks.insert_if_absent(key.to_vec(), lock_info.clone());", "Claim",
          "X(lock_info.txn_id)", "K(key)", "Lock(&autospec_old)")
    + "        match autospec_old {\n")
sub(L, "Insert", "                    self.locks.insert(key.to_vec(), lock_info);\n",
    "let autospec_x = lock_info.txn_id;\n"
    + timed("let autospec_old = self.locks.insert(key.to_vec(), lock_info);", "Insert", "X(autospec_x)", "K(key)", "Lock(&autospec_old)"))
sub(L, "Unlock", "        self.locks.remove(key)\n",
    timed("let autospec_old = self.locks.remove(key);", "Unlock", "K(key)", "Lock(&autospec_old)") + "autospec_old\n")

# ---------------------------------------------------------------- planted defects
def ts_repeats():
    """Two calls in a row get the same timestamp."""
    before = "        // Fetch-add ensures strictly increasing timestamps\n        "
    sub(O, "defect", before + "self.counter.fetch_add(1, Ordering::SeqCst) + 1\n",
        before + "(self.counter.fetch_add(1, Ordering::SeqCst) + 2) / 2\n")
def late_register():
    """begin registers the transaction only once it has its start_ts."""
    sub(P, "defect", timed("self.active_txns.register(txn_id, autospec_bound);", "BgReg1", "X(txn_id)"), "")
def read_past_lock():
    """A read does not wait for a lock."""
    sub(P, "defect", "is_some_and(|l| l.start_ts <= read_ts)", "is_some_and(|_| false)")
def blind_prewrite():
    """Prewrite looks for a newer record and ignores what it finds."""
    sub(P, "defect", "commit_ts >= self.start_ts {", "commit_ts == 0 {", times=2)
def no_mutex():
    """Each Serializable commit locks a mutex of its own."""
    sub(P, "defect", "let autospec_guard = self.ssi_commit_lock.lock();",
        "let autospec_guard = Box::leak(Box::new(parking_lot::Mutex::new(()))).lock();")
def secondaries_first():
    """The secondaries are committed before the primary."""
    sub(P, "defect", "        self.commit_secondaries(&primary_key, commit_ts);\n", "")
    sub(P, "defect", "        if let Err(e) = self.commit_primary(&primary_key, commit_ts) {\n",
        "        self.commit_secondaries(&primary_key, commit_ts);\n"
        "        if let Err(e) = self.commit_primary(&primary_key, commit_ts) {\n")
def rollback_keeps_data():
    """A rollback leaves the data it wrote."""
    sub(P, "defect", "self.storage.delete_data(&key, self.start_ts);", "")
def cuts_one_more():
    """gc_writes removes the record it has to keep."""
    sub(S, "defect", "        remove_below(&mut map, keep_ts)\n        })();\n", "        remove_below(&mut map, keep_ts + 1)\n        })();\n")
def cap_answers_now():
    """safe_read_ts gives up its wait and answers the time it was asked for."""
    sub(P, "defect", "return oracle_now.min(m.saturating_sub(1));", "return oracle_now;")
def split_claim():
    """try_lock looks the key up, then inserts."""
    sub(L, "defect", "let autospec_old = self.locks.insert_if_absent(key.to_vec(), lock_info.clone());",
        "let autospec_old = self.locks.get(key);\nif autospec_old.is_none() { std::thread::yield_now(); self.locks.insert(key.to_vec(), lock_info.clone()); }")

DEFECTS = {f.__name__: f for f in (ts_repeats, late_register, read_past_lock, blind_prewrite, no_mutex, secondaries_first,
                                   rollback_keeps_data, cuts_one_more, cap_answers_now, split_claim)}
if len(sys.argv) > 3:
    DEFECTS[sys.argv[3]]()

for name, s in files.items():
    (dst / "src" / name).write_text(s)
