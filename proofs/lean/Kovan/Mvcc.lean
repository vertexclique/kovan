/-!
# The multi-version store's timestamps, backoff, read horizon and version chains

This file checks the arithmetic `kovan-mvcc` rests on (`kovan-mvcc/src/timestamp_oracle.rs`,
`backoff.rs`, `percolator.rs`, `percolator/ids.rs`, `percolator/commit.rs`, `storage.rs`). The TLA+ model in
`proofs/tla/mvcc` checks how transactions interleave; it counts timestamps without wrapping, folds
the backoff's count and the spin caps, and takes each version-chain call as one step. Here the
code's own constants and formulas are taken as they are: the oracle's 64-bit counter,
`DefaultBackoff`'s schedule, `safe_read_ts`'s pin, a commit's comparisons on a key's records, and
the lookups and the garbage collection of `InMemoryStorage`'s version chains.

## The story in plain words

1. `LocalTimestampOracle::get_timestamp` is `counter.fetch_add(1) + 1` on a `u64`. From a counter
   at `c` (`with_initial(c)`, 0 by default), call number `k` (from 0) answers `c + k + 1` while
   that is below `2^64`, so every answer is greater than every earlier one. The call that finds
   the counter at `u64::MAX` overflows its `+ 1`, and the calls after it, the counter wrapped to
   0, answer 1, 2, ... again: unique and increasing holds for `2^64 - 1 - c` calls, 584 years at
   one call per nanosecond.
2. `DefaultBackoff` answers `Yield` for attempts 0 to 2, `Retry` after sleeping
   `100 << (attempt - 3)` microseconds for attempts 3 to 7, and `Abort` from attempt 8: a read that
   keeps meeting a lock gives up at its ninth look, after 3100 microseconds of sleep, and answers
   `Err(LockConflict)`. Neither shift (nor the spin's, which a wasm build and a build without
   `std` run in place of the sleep) overflows.
3. `safe_read_ts` answers at most `oracle_now`. Past its spin cap it pins below the oldest
   writer's `start_ts` `m`, answering `min(oracle_now, m.saturating_sub(1))`; either way it
   answers below the `commit_ts` of every writer still registered. It spins at most `SPIN_CAP`
   times, each time at most 64 PAUSEs, and `min_ts`'s merge of unstable passes is the least value
   any of them saw.
4. A key's records (`CF_WRITE`, the key's chain sorted by `commit_ts`) are looked up from the top:
   `get_latest_write(key, ts)` is the greatest record at or below `ts`, `get_latest_commit` the
   greatest Put or Delete. Prewrite rejects a key when the greatest record of any kind is at or
   after its `start_ts`, which is exactly when some record is.
5. A Serializable commit validates every key it read and did not write: it refuses when another
   transaction committed the key after its `start_ts` and at or before its `commit_ts`. The key's
   greatest Put or Delete of all tells, unless it is above `commit_ts`: that one is no conflict,
   and a second look finds the greatest at or below `commit_ts`. A second look that finds none
   asks the key's floor (point 6): zero says that no collection took a record of the key, which
   then had no commit there, and the key is good. Under another floor a collection may have taken
   what was there, and the key is refused. So the validation misses no commit between the two
   timestamps, whatever is committed and collected before its looks and between them, and it
   refuses one kind of key without such a commit: one that has commits, all of them above
   `commit_ts`, of which a collection past `commit_ts` took records. A key committed for the first
   time after `commit_ts` is good; over a storage that names no floor it is refused, as it was
   before the floor was asked. In 0.1.22 it looked at the greatest record of
   any kind, and a Rollback record above a commit hid the commit. The TLA+ model found that; it
   has no Rollback record now, since no commit writes one, and
   `kovan-mvcc/tests/model_findings.rs` holds the code to the rule for a record a storage holds.
6. `gc_writes(key, watermark)` keeps the greatest Put or Delete at or below the watermark and the
   records above it, and drops those below it: every read at or above the watermark finds the
   version it found before, and prewrite's check on the greatest record is unchanged. In 0.1.22
   it kept the greatest record of any kind, and a Rollback record took the commit under it: found
   by the TLA+ model and held by the same test file, and by `CutAtCommit` of
   `proofs/tla/mvcc/Versions.tla`. A collection that takes a record raises the key's floor to the
   commit it keeps: the floor never falls, and it is above zero once a commit was taken.
7. `gc_data` keeps the data version (`CF_DATA`, from `start_ts`) that the greatest commit at or
   below the watermark names, and those above it: a read at or above the watermark still finds
   its data. Before the fix it kept the greatest data version, and a prewrite not yet committed
   took the committed version's data under it (`gc_keeps_latest_data`).

8. Without `std` a transaction's ID is `(prefix << 64) | count`: the prefix is one timestamp
   the database took from its oracle, the count its own 64-bit counter. Two such IDs are equal
   only when both halves are. Two databases over one oracle have two prefixes (point 1), so they
   share no ID, and one database's IDs differ until its count wraps, after `2^64` transactions.
   With `std` the ID is a random UUID, which this file does not model.

9. A transaction that asks `Txn::safe_read_ts` stores the least of its answer and what its word
   held: the word is at or below its `start_ts` and every answer it was given. The watermark
   under horizons (`watermark_under_horizons`) is the least of its first walk's answer, the
   oldest writer in flight and the least word of its second walk. A writer's `start_ts` carries
   no commit, so a collection there is the collection one below it: a collection at that
   watermark changes no read at an answer a transaction holds, nor one at the answer below a
   writer still in flight.

## What the model leaves out

Timestamps are numbers, and `u64` arithmetic is arithmetic modulo `2^64` where the code wraps. A
version chain is a function from timestamps to entries: the code's chain holds finitely many,
newest first, and its walk to the first record at or below `ts` is the search from `ts` down.
That a key's commits come in the order of their `start_ts` (a commit on a key starts after the
one before it committed) is the protocol's, which the TLA+ model checks (`FirstCommitterWins`);
here it is a hypothesis of the one theorem that needs it. That a record is put above every one its
key has is the protocol's too (`AddsNewest`), and part of what `Later` says. The validation is
modelled from its looks at the key's records on: a commit whose record is not in the chain yet is
found before them, by the key's lock and the word of its holder, which is the TLA+ model's
(`SerialReads`). That a walk finds the word of the transaction that asked, or the writer above
its answer, is the TLA+ model's too (`PinnedRead`). Nothing here is about threads or memory
ordering: the chain's steps under every interleaving are `proofs/tla/mvcc/Versions.tla`.
-/

namespace Kovan.Mvcc

/-! ## The oracle -/

/-- `u64` arithmetic wraps modulo `2^64`. -/
def u64 : Nat := 2 ^ 64

/-- The counter after `k` calls from `c`: each `fetch_add(1)` wraps. -/
def counterAfter (c k : Nat) : Nat := (c + k) % u64

/-- Call `k`'s answer, `fetch_add(1) + 1`, before the `+ 1` is cut to 64 bits. -/
def answer (c k : Nat) : Nat := counterAfter c k + 1

theorem answer_eq {c k : Nat} (h : c + k + 1 < u64) : answer c k = c + k + 1 := by
  unfold answer counterAfter
  rw [Nat.mod_eq_of_lt (by omega)]

/-- Every answer is greater than every earlier one, while they fit in 64 bits: unique and
increasing. -/
theorem answer_increasing {c j k : Nat} (hjk : j < k) (h : c + k + 1 < u64) :
    answer c j < answer c k := by
  rw [answer_eq (by omega), answer_eq h]
  omega

/-- The call that finds the counter at `u64::MAX`: its `+ 1` does not fit in 64 bits (a panic in
a debug build). -/
theorem answer_overflows {c : Nat} (hc : c < u64) : answer c (u64 - 1 - c) = u64 := by
  unfold answer counterAfter
  rw [show c + (u64 - 1 - c) = u64 - 1 by omega, Nat.mod_eq_of_lt (by unfold u64; omega)]
  unfold u64
  omega

/-- After the wrap the answers start again from 1: a release build hands out timestamps twice. -/
theorem answer_repeats {c j : Nat} (hc : c < u64) : answer c (u64 - c + j) = answer 0 j := by
  unfold answer counterAfter
  rw [show c + (u64 - c + j) = u64 + j by omega, Nat.add_mod_left, Nat.zero_add]

/-- From 0, at one timestamp per nanosecond, the counter wraps after 584 years. -/
theorem years_to_wrap : u64 / (10 ^ 9 * 60 * 60 * 24 * 365) = 584 := by decide

/-! ## The transaction ID of a build without `std` -/

/-- `Ids::next` without `std`, `(prefix << 64) | count`: the prefix is one timestamp of the
oracle, the count the database's `fetch_add`, each a `u64`. -/
def txnId (pre count : Nat) : Nat := pre * u64 + count

/-- Two IDs are equal only when both halves are: no transaction of a database has the ID of
another database's, whose prefix is another timestamp, nor of another transaction of its own. -/
theorem txnId_inj {p q c d : Nat} (hc : c < u64) (hd : d < u64) :
    txnId p c = txnId q d ↔ p = q ∧ c = d := by
  unfold txnId
  unfold u64 at *
  omega

/-- An ID fits the 128 bits of `Txn::txn_id`. -/
theorem txnId_fits {p c : Nat} (hp : p < u64) (hc : c < u64) : txnId p c < u64 * u64 := by
  unfold txnId
  calc p * u64 + c < p * u64 + u64 := by omega
    _ = (p + 1) * u64 := by rw [Nat.add_mul, Nat.one_mul]
    _ ≤ u64 * u64 := Nat.mul_le_mul_right u64 (by omega)

/-! ## The backoff of a read that meets a lock -/

/-- `BackoffAction`. -/
inductive Action where
  | retry
  | yield
  | abort
  deriving DecidableEq

/-- `DefaultBackoff::backoff(attempt)`. -/
def backoff (attempt : Nat) : Action :=
  if attempt < 3 then .yield else if attempt < 8 then .retry else .abort

/-- The sleep of attempts 3 to 7, `100 << (attempt - 3)` microseconds. -/
def sleepMicros (attempt : Nat) : Nat := 100 <<< (attempt - 3)

/-- The spin of a wasm build and of a build without `std` instead, `64_u32 << (attempt - 3)`
PAUSEs. -/
def wasmSpins (attempt : Nat) : Nat := 64 <<< (attempt - 3)

/-- A read's attempt count starts at 0 and goes up by one each time it looks again: no count
below 8 aborts, and every count from 8 does, so the read gives up at its ninth look. -/
theorem gives_up_at_ninth_look :
    (∀ a, a < 8 → backoff a ≠ .abort) ∧ (∀ a, 8 ≤ a → backoff a = .abort) := by
  constructor
  · intro a ha
    unfold backoff
    by_cases h3 : a < 3
    · simp [h3]
    · simp [h3, ha]
  · intro a ha
    unfold backoff
    simp [show ¬a < 3 by omega, show ¬a < 8 by omega]

/-- The sleeps before the read gives up: 3100 microseconds in all (after three yields). -/
theorem sleep_before_giving_up :
    sleepMicros 3 + sleepMicros 4 + sleepMicros 5 + sleepMicros 6 + sleepMicros 7 = 3100 := by
  decide

/-- Neither shift overflows: the sleep fits a `u64`, the wasm spin count a `u32`. -/
theorem shifts_fit {a : Nat} (h1 : 3 ≤ a) (h2 : a < 8) :
    sleepMicros a ≤ 1600 ∧ wasmSpins a ≤ 1024 := by
  have : a = 3 ∨ a = 4 ∨ a = 5 ∨ a = 6 ∨ a = 7 := by omega
  rcases this with rfl | rfl | rfl | rfl | rfl <;> decide

/-! ## The read horizon of `safe_read_ts` -/

/-- `oracle_now.min(m.saturating_sub(1))`: `Nat` subtraction stops at 0 as `saturating_sub`
does. -/
def pin (now m : Nat) : Nat := min now (m - 1)

/-- One turn of `safe_read_ts`'s loop: an answer, or a spin and another `min_ts`. -/
inductive Turn where
  | answer (h : Nat)
  | spin

/-- The loop's decision on `min_ts`'s answer `m`, at spin `attempt` of `cap` (`SPIN_CAP`). -/
def turn (now : Nat) (m : Option Nat) (attempt cap : Nat) : Turn :=
  match m with
  | none => .answer now
  | some m => if now < m then .answer now else if cap ≤ attempt then .answer (pin now m) else .spin

/-- The horizon is never above `oracle_now`. -/
theorem turn_le_now {now attempt cap h : Nat} {m : Option Nat}
    (ht : turn now m attempt cap = .answer h) : h ≤ now := by
  unfold turn at ht
  cases m with
  | none => cases ht; exact Nat.le_refl _
  | some m =>
    simp only at ht
    by_cases hn : now < m
    · simp only [hn, ↓reduceIte, Turn.answer.injEq] at ht
      omega
    · by_cases hc : cap ≤ attempt
      · simp only [hn, hc, ↓reduceIte, Turn.answer.injEq] at ht
        unfold pin at ht
        omega
      · simp [hn, hc] at ht

/-- The horizon is below the `commit_ts` `c` of every registered writer: one whose `start_ts`
`s` is at least the least registered `start_ts` `m`. Timestamps start at 1, so `m ≥ 1`. -/
theorem turn_below_writers {now attempt cap h m s c : Nat}
    (ht : turn now (some m) attempt cap = .answer h) (hm : 1 ≤ m) (hs : m ≤ s) (hc : s < c) :
    h < c := by
  unfold turn at ht
  by_cases hn : now < m
  · simp only [hn, ↓reduceIte, Turn.answer.injEq] at ht
    omega
  · by_cases hcap : cap ≤ attempt
    · simp only [hn, hcap, ↓reduceIte, Turn.answer.injEq] at ht
      unfold pin at ht
      omega
    · simp [hn, hcap] at ht

/-- At spin `SPIN_CAP` the loop answers: it spins at most `SPIN_CAP` times. -/
theorem turn_at_cap (now cap : Nat) (m : Option Nat) : ∃ h, turn now m cap cap = .answer h := by
  unfold turn
  cases m with
  | none => exact ⟨now, rfl⟩
  | some m =>
    by_cases hn : now < m
    · exact ⟨now, by simp [hn]⟩
    · exact ⟨pin now m, by simp [hn]⟩

/-- Each spin's PAUSE loop, `1u32 << attempt.min(6)`, is at most 64 PAUSEs. -/
theorem pauses_le (attempt : Nat) : 1 <<< min attempt 6 ≤ 64 := by
  rw [Nat.shiftLeft_eq, Nat.one_mul]
  have : min attempt 6 ≤ 6 := Nat.min_le_right _ _
  calc 2 ^ min attempt 6 ≤ 2 ^ 6 := Nat.pow_le_pow_right (by decide) this
    _ = 64 := by decide

/-- `min_ts`'s merge of an unstable pass into the least value seen so far. -/
def merge : Option Nat → Option Nat → Option Nat
  | none, m => m
  | c, none => c
  | some c, some m => some (min c m)

/-- The merge is at or below every value it was given: a writer any pass saw pins the answer. -/
theorem merge_le {a b : Option Nat} {x : Nat} (hx : a = some x ∨ b = some x) :
    ∃ y, merge a b = some y ∧ y ≤ x := by
  cases a with
  | none =>
    cases b with
    | none => simp at hx
    | some m => simp at hx; exact ⟨m, rfl, by omega⟩
  | some c =>
    cases b with
    | none => simp at hx; exact ⟨c, rfl, by omega⟩
    | some m =>
      refine ⟨min c m, rfl, ?_⟩
      rcases hx with h | h <;> simp at h <;> omega

/-! ## Version chains -/

/-- The kind of a record: `WriteKind`. -/
inductive Kind where
  | put
  | del
  | rb
  deriving DecidableEq

/-- `WriteInfo`: the record's kind and the `start_ts` of the data it names. -/
structure Rec where
  kind : Kind
  start : Nat
  deriving DecidableEq

/-- A Put or a Delete: what `get_latest_commit` keeps and a Rollback record is not. -/
def isCommit : Option Rec → Bool
  | some ⟨.put, _⟩ => true
  | some ⟨.del, _⟩ => true
  | _ => false

/-- The greatest `t ≤ n` at which `p` holds: `range(..=n).next_back()`, searching from `n`
down. -/
def latest (p : Nat → Bool) : Nat → Option Nat
  | 0 => if p 0 then some 0 else none
  | n + 1 => if p (n + 1) then some (n + 1) else latest p n

theorem latest_some {p : Nat → Bool} {n t : Nat} (h : latest p n = some t) :
    t ≤ n ∧ p t = true ∧ ∀ u, t < u → u ≤ n → p u = false := by
  induction n with
  | zero =>
    unfold latest at h
    by_cases hp : p 0 = true
    · simp only [hp, ↓reduceIte, Option.some.injEq] at h
      subst h
      exact ⟨Nat.le_refl 0, hp, fun u hu hu' => absurd hu' (by omega)⟩
    · simp [hp] at h
  | succ n ih =>
    unfold latest at h
    by_cases hp : p (n + 1) = true
    · simp only [hp, ↓reduceIte, Option.some.injEq] at h
      subst h
      exact ⟨Nat.le_refl _, hp, fun u hu hu' => absurd hu' (by omega)⟩
    · simp only [hp, Bool.false_eq_true, ↓reduceIte] at h
      obtain ⟨h1, h2, h3⟩ := ih h
      refine ⟨by omega, h2, fun u hu hu' => ?_⟩
      by_cases hun : u = n + 1
      · subst hun
        simpa using hp
      · exact h3 u hu (by omega)

theorem latest_none {p : Nat → Bool} {n : Nat} (h : latest p n = none) :
    ∀ u, u ≤ n → p u = false := by
  induction n with
  | zero =>
    unfold latest at h
    intro u hu
    have : u = 0 := by omega
    subst this
    by_cases hp : p 0 = true
    · simp [hp] at h
    · simpa using hp
  | succ n ih =>
    unfold latest at h
    intro u hu
    by_cases hp : p (n + 1) = true
    · simp [hp] at h
    · simp only [hp, Bool.false_eq_true, ↓reduceIte] at h
      by_cases hun : u = n + 1
      · subst hun
        simpa using hp
      · exact ih h u (by omega)

/-- A point `k ≤ n` where `p` holds is at or below what the search answers. -/
theorem latest_ge {p : Nat → Bool} {n k : Nat} (hk : k ≤ n) (hp : p k = true) :
    ∃ t, latest p n = some t ∧ k ≤ t := by
  cases h : latest p n with
  | none => exact absurd (latest_none h k hk) (by simp [hp])
  | some t =>
    obtain ⟨_, _, h3⟩ := latest_some h
    refine ⟨t, rfl, ?_⟩
    by_cases hkt : k ≤ t
    · exact hkt
    · exact absurd (h3 k (by omega) hk) (by simp [hp])

/-- Two searches agree when their predicates agree from a point `k` where they hold up to `n`:
the search stops at or above `k`. -/
theorem latest_congr {p q : Nat → Bool} {k n : Nat} (hkn : k ≤ n) (hp : p k = true)
    (hpq : ∀ u, k ≤ u → u ≤ n → p u = q u) : latest p n = latest q n := by
  induction n with
  | zero =>
    have hk0 : k = 0 := by omega
    subst hk0
    unfold latest
    rw [← hpq 0 (Nat.le_refl 0) (Nat.le_refl 0)]
  | succ n ih =>
    unfold latest
    rw [← hpq (n + 1) hkn (Nat.le_refl _)]
    by_cases hpn : p (n + 1) = true
    · simp [hpn]
    · have hkn' : k ≤ n := by
        by_cases hkeq : k = n + 1
        · subst hkeq
          exact absurd hp hpn
        · omega
      simp only [hpn, Bool.false_eq_true, ↓reduceIte]
      exact ih hkn' (fun u hu hu' => hpq u hu (by omega))

/-- Two searches agree when their predicates agree up to `n`. -/
theorem latest_ext {p q : Nat → Bool} {n : Nat} (h : ∀ u, u ≤ n → p u = q u) :
    latest p n = latest q n := by
  induction n with
  | zero =>
    unfold latest
    rw [h 0 (Nat.le_refl 0)]
  | succ n ih =>
    unfold latest
    rw [h (n + 1) (Nat.le_refl _), ih (fun u hu => h u (by omega))]

/-- A key's records, from `commit_ts` (the chain of `CF_WRITE`). -/
abbrev Writes := Nat → Option Rec

/-- `get_latest_write(key, ts)`: the greatest record at or below `ts`, of any kind. -/
def latestWrite (m : Writes) (ts : Nat) : Option Nat := latest (fun t => (m t).isSome) ts

/-- `get_latest_commit(key, ts)`: the greatest Put or Delete at or below `ts`. -/
def latestCommit (m : Writes) (ts : Nat) : Option Nat := latest (fun t => isCommit (m t)) ts

/-- Prewrite's pass 2 on `get_latest_write(key, u64::MAX)`: a Rollback record or a commit at or
after `start_ts` rejects the key. -/
def prewriteRejects (m : Writes) (top start : Nat) : Bool :=
  match latestWrite m top with
  | some t => decide (start ≤ t)
  | none => false

/-- Checking only the greatest record is checking them all: pass 2 rejects exactly when some
record lies at or after `start_ts`. -/
theorem prewriteRejects_iff {m : Writes} {top start : Nat} :
    prewriteRejects m top start = true ↔ ∃ t, t ≤ top ∧ (m t).isSome = true ∧ start ≤ t := by
  unfold prewriteRejects latestWrite
  constructor
  · intro h
    cases hl : latest (fun t => (m t).isSome) top with
    | none => simp [hl] at h
    | some t =>
      simp only [hl, decide_eq_true_eq] at h
      obtain ⟨h1, h2, _⟩ := latest_some hl
      exact ⟨t, h1, h2, h⟩
  · rintro ⟨t, h1, h2, h3⟩
    obtain ⟨t', hl, ht'⟩ := latest_ge (p := fun t => (m t).isSome) h1 h2
    simp only [hl, decide_eq_true_eq]
    omega

theorem isCommit_isSome {r : Option Rec} (h : isCommit r = true) : r.isSome = true := by
  match r, h with
  | some _, _ => rfl

/-! ## The validation of a key that was read -/

/-- What the validation is for: some transaction committed the key after `start` and at or before
`commit`. A commit at `commit` itself counts, as in the code's comparisons; no other transaction
has one there, since no timestamp is handed out twice. -/
def committedBetween (m : Writes) (start commit : Nat) : Prop :=
  ∃ t, start < t ∧ t ≤ commit ∧ isCommit (m t) = true

/-- The key's latest commit at or below `commit` decides it. -/
theorem committedBetween_iff {m : Writes} {start commit : Nat} :
    committedBetween m start commit ↔ ∃ t, latestCommit m commit = some t ∧ start < t := by
  constructor
  · rintro ⟨t, h1, h2, h3⟩
    obtain ⟨u, hu, htu⟩ := latest_ge (p := fun t => isCommit (m t)) h2 h3
    exact ⟨u, hu, by omega⟩
  · rintro ⟨t, hu, hs⟩
    obtain ⟨h1, h2, _⟩ := latest_some hu
    exact ⟨t, hs, h1, h2⟩

/-- `validate_key`'s looks at a key's records, for a transaction that began at `start` and took
`commit` as its `commit_ts` before them: the `conflicting_ts` it refuses the key with, or `none`
for a good key. The first look, `get_latest_commit(key, u64::MAX)`, meets the chain `m` (`top`
stands for `u64::MAX`). A commit above `commit` is no conflict and hides what is under it: then a
second look, `get_latest_commit(key, commit_ts)`, meets the chain `m'` that `m` has become
meanwhile, and the key is refused when it finds none there. -/
def ssiConflict (m m' : Writes) (top start commit : Nat) : Option Nat :=
  match latestCommit m top with
  | none => none
  | some newest =>
    if commit < newest then
      match latestCommit m' commit with
      | some t => if t ≤ start then none else some t
      | none => some newest
    else if start < newest then some newest
    else none

/-- The validation refuses the key, its two looks meeting the same chain. -/
def ssiFails (m : Writes) (top start commit : Nat) : Bool :=
  (ssiConflict m m top start commit).isSome

/-- The key has commits, and none at or below `commit`. -/
def noneUnder (m : Writes) (top commit : Nat) : Prop :=
  (∃ t, t ≤ top ∧ isCommit (m t) = true) ∧ ∀ t, t ≤ commit → isCommit (m t) = false

/-- What the validation names: the latest commit at or below `commit_ts` when it is after
`start_ts`, and where the key has none at or below `commit_ts`, its latest of all, which is above
`commit_ts`. -/
theorem ssiConflict_iff {m : Writes} {top start commit c : Nat} (hc : commit ≤ top) :
    ssiConflict m m top start commit = some c ↔
      (latestCommit m commit = some c ∧ start < c)
        ∨ (latestCommit m commit = none ∧ latestCommit m top = some c) := by
  unfold ssiConflict
  cases hn : latestCommit m top with
  | none =>
    cases hu : latestCommit m commit with
    | none => simp
    | some t =>
      obtain ⟨h1, h2, _⟩ := latest_some hu
      exact absurd (latest_none hn t (by omega)) (by simp [h2])
  | some newest =>
    obtain ⟨h1, h2, h3⟩ := latest_some hn
    by_cases hab : commit < newest
    · cases hu : latestCommit m commit with
      | none => simp [hab]
      | some t =>
        by_cases ht : t ≤ start
        · simp only [hab, ht, ↓reduceIte, Option.some.injEq, reduceCtorEq, false_and, or_false,
            false_iff, not_and]
          omega
        · simp only [hab, ht, ↓reduceIte, Option.some.injEq, reduceCtorEq, false_and, or_false]
          omega
    · obtain ⟨t, hu, hnt⟩ := latest_ge (p := fun t => isCommit (m t)) (n := commit)
        (k := newest) (by omega) h2
      obtain ⟨ht1, ht2, _⟩ := latest_some hu
      have htn : t = newest := by
        by_cases h : newest < t
        · exact absurd (h3 t h (by omega)) (by simp [ht2])
        · omega
      subst htn
      have hu' : latestCommit m commit = some t := hu
      by_cases hs : start < t
      · simp only [hab, hs, hu', ↓reduceIte, Option.some.injEq, reduceCtorEq, false_and, or_false]
        omega
      · simp only [hab, hs, hu', ↓reduceIte, Option.some.injEq, reduceCtorEq, false_and, or_false,
          false_iff, not_and]
        omega

/-- When the validation refuses a key, whatever its chain: exactly when some transaction committed
it after `start_ts` and at or before `commit_ts`, or when it has commits and every one is above
`commit_ts`. -/
theorem ssiFails_iff {m : Writes} {top start commit : Nat} (hc : commit ≤ top) :
    ssiFails m top start commit = true ↔
      committedBetween m start commit ∨ noneUnder m top commit := by
  rw [committedBetween_iff, ssiFails, Option.isSome_iff_exists]
  constructor
  · rintro ⟨c, h⟩
    rcases (ssiConflict_iff hc).1 h with h | ⟨hu, hn⟩
    · exact Or.inl ⟨c, h⟩
    · obtain ⟨h1, h2, _⟩ := latest_some hn
      exact Or.inr ⟨⟨c, h1, h2⟩, latest_none hu⟩
  · rintro (⟨c, h⟩ | ⟨⟨t, h1, h2⟩, h3⟩)
    · exact ⟨c, (ssiConflict_iff hc).2 (Or.inl h)⟩
    · obtain ⟨c, hn, _⟩ := latest_ge (p := fun t => isCommit (m t)) h1 h2
      refine ⟨c, (ssiConflict_iff hc).2 (Or.inr ⟨?_, hn⟩)⟩
      cases hu : latestCommit m commit with
      | none => rfl
      | some u =>
        obtain ⟨h4, h5, _⟩ := latest_some hu
        exact absurd (h3 u h4) (by simp [h5])

/-- The validation is exact on every key but one that has commits, all of them above `commit_ts`: it
refuses the key exactly when some transaction committed it after `start_ts` and at or before
`commit_ts`, whatever commits and Rollback records lie above. A key that had a commit when the
transaction began is not left out, unless a collection took everything at or below `commit_ts`. -/
theorem ssiFails_exact {m : Writes} {top start commit : Nat} (hc : commit ≤ top)
    (h : ¬noneUnder m top commit) :
    ssiFails m top start commit = true ↔ committedBetween m start commit := by
  rw [ssiFails_iff hc, or_iff_left h]

/-- Why `ssiFails_exact` needs its hypothesis even where nothing was collected: a key that held
nothing when a transaction that began at 4 read it was committed for the first time at 8, after the
transaction took 6 as its `commit_ts` and before it looked. That is no conflict, and the validation
refuses the key, naming 8. -/
def newKey : Writes := fun t => if t = 8 then some ⟨.put, 7⟩ else none

theorem ssi_refuses_new_key :
    ¬committedBetween newKey 4 6 ∧ ssiConflict newKey newKey 10 4 6 = some 8 := by
  refine ⟨?_, by decide⟩
  rintro ⟨t, _, h2, h3⟩
  simp [newKey, show t ≠ 8 by omega, isCommit] at h3

/-- The rule before the fix: the validation on `get_latest_write(key, u64::MAX)`, the greatest
record of any kind, failing the key only when that record is a commit after `start_ts`. -/
def ssiFailsRecord (m : Writes) (top start : Nat) : Bool :=
  match latestWrite m top with
  | some t => isCommit (m t) && decide (start < t)
  | none => false

/-- The old rule, which had no bound above, was exact only while no Rollback record lay after
`start_ts`. -/
theorem ssiFailsRecord_exact {m : Writes} {top start : Nat}
    (hno : ∀ t r, start < t → t ≤ top → m t = some r → r.kind ≠ .rb) :
    ssiFailsRecord m top start = true ↔ committedBetween m start top := by
  unfold ssiFailsRecord latestWrite committedBetween
  constructor
  · intro h
    cases hl : latest (fun t => (m t).isSome) top with
    | none => simp [hl] at h
    | some t =>
      simp only [hl, Bool.and_eq_true, decide_eq_true_eq] at h
      obtain ⟨h1, _, _⟩ := latest_some hl
      exact ⟨t, h.2, h1, h.1⟩
  · rintro ⟨t, h3, h1, h2⟩
    obtain ⟨t', hl, ht'⟩ := latest_ge (p := fun t => (m t).isSome) h1 (isCommit_isSome h2)
    obtain ⟨h1', h2', _⟩ := latest_some hl
    simp only [hl, Bool.and_eq_true, decide_eq_true_eq]
    refine ⟨?_, by omega⟩
    cases hm : m t' with
    | none => simp [hm] at h2'
    | some r =>
      have hk := hno t' r (by omega) h1' hm
      cases r with
      | mk kind st => cases kind <;> simp_all [isCommit]

/-- The masked validation, the key of the trace the TLA+ model gave for 0.1.22: committed at 2
and at 5, then a Rollback record at 7. A Serializable transaction that began at 4 and took 6 as its
`commit_ts` read the key, and the commit at 5 is a conflict: the old rule passed the key, the new
one refuses it. -/
def maskedKey : Writes := fun t =>
  if t = 2 then some ⟨.put, 1⟩ else if t = 5 then some ⟨.put, 3⟩
  else if t = 7 then some ⟨.rb, 7⟩ else none

theorem ssi_masked :
    committedBetween maskedKey 4 6 ∧ ssiFailsRecord maskedKey 10 4 = false
      ∧ ssiFails maskedKey 10 4 6 = true :=
  ⟨⟨5, by decide, by decide, by decide⟩, by decide, by decide⟩

/-! ## Garbage collection -/

/-- `gc_writes(key, watermark)`: keep the greatest Put or Delete at or below the watermark and
every record above it, drop those below it. -/
def gcWrites (m : Writes) (w : Nat) : Writes :=
  match latestCommit m w with
  | none => m
  | some k => fun t => if t < k then none else m t

/-- Every read at or above the watermark finds the version it found before. -/
theorem gcWrites_keeps_reads {m : Writes} {w ts : Nat} (hts : w ≤ ts) :
    latestCommit (gcWrites m w) ts = latestCommit m ts := by
  unfold gcWrites
  cases hk : latestCommit m w with
  | none => rfl
  | some k =>
    obtain ⟨hkw, hc, _⟩ := latest_some hk
    unfold latestCommit
    symm
    apply latest_congr (k := k) (by omega) hc
    intro u hu _
    simp [show ¬u < k by omega]

/-- Prewrite's check, on the greatest record of any kind at or above the watermark, finds what
it found before: the commit kept is a record, and nothing at or above it goes. -/
theorem gcWrites_keeps_prewrite {m : Writes} {w top : Nat} (htop : w ≤ top) :
    latestWrite (gcWrites m w) top = latestWrite m top := by
  unfold gcWrites
  cases hk : latestCommit m w with
  | none => rfl
  | some k =>
    obtain ⟨hkw, hc, _⟩ := latest_some hk
    unfold latestWrite
    symm
    apply latest_congr (k := k) (by omega) (isCommit_isSome hc)
    intro u hu _
    simp [show ¬u < k by omega]

/-- The rule before the fix: keep the greatest record of any kind at or below the watermark. -/
def gcWritesRecord (m : Writes) (w : Nat) : Writes :=
  match latestWrite m w with
  | none => m
  | some k => fun t => if t < k then none else m t

/-- The key of the trace the TLA+ model gave for 0.1.22's collection: committed at 2, a Rollback
record at 4, the watermark 4. A read at 6 finds the commit at 2; after the old rule's pass it
found none, after the new one's it still finds it. -/
def rolledBackKey : Writes := fun t =>
  if t = 2 then some ⟨.put, 1⟩ else if t = 4 then some ⟨.rb, 4⟩ else none

theorem gcWrites_loses_under_rollback :
    latestCommit rolledBackKey 6 = some 2
      ∧ latestCommit (gcWritesRecord rolledBackKey 4) 6 = none
      ∧ latestCommit (gcWrites rolledBackKey 4) 6 = some 2 :=
  ⟨by decide, by decide, by decide⟩

/-- `gc_data(key, watermark)` on a key's data (`CF_DATA`, from `start_ts`): keep the data the
greatest commit at or below the watermark names, and every version above it; drop those below. -/
def gcData {α : Type} (d : Nat → Option α) (m : Writes) (w : Nat) : Nat → Option α :=
  match latestCommit m w with
  | none => d
  | some c =>
    match m c with
    | some r => fun s => if s < r.start then none else d s
    | none => d

/-- When the key's commits come in the order of their `start_ts`, a read at or above the
watermark still finds the data of the version it finds. -/
theorem gcData_keeps_reads {α : Type} {d : Nat → Option α} {m : Writes} {w ts j : Nat} {rj : Rec}
    (hmono : ∀ c1 c2 r1 r2, c1 ≤ c2 → m c1 = some r1 → m c2 = some r2 →
      isCommit (some r1) = true → isCommit (some r2) = true → r1.start ≤ r2.start)
    (hts : w ≤ ts) (hj : latestCommit m ts = some j) (hmj : m j = some rj) :
    gcData d m w rj.start = d rj.start := by
  cases hc : latestCommit m w with
  | none => simp [gcData, hc]
  | some c =>
    obtain ⟨hcw, hcc, _⟩ := latest_some hc
    obtain ⟨_, hjc, hjmax⟩ := latest_some hj
    have hcj : c ≤ j := by
      by_cases h : c ≤ j
      · exact h
      · exact absurd (hjmax c (by omega) (by omega)) (by simp [hcc])
    cases hmc : m c with
    | none => simp [gcData, hc, hmc]
    | some r =>
      rw [hmc] at hcc
      rw [hmj] at hjc
      have hst : r.start ≤ rj.start := hmono c j r rj hcj hmc hmj hcc hjc
      simp [gcData, hc, hmc, show ¬rj.start < r.start by omega]

/-- The rule before the fix: keep the greatest data version at or below the watermark, a
prewrite's too. -/
def gcDataLatest {α : Type} (d : Nat → Option α) (w : Nat) : Nat → Option α :=
  match latest (fun s => (d s).isSome) w with
  | none => d
  | some k => fun s => if s < k then none else d s

/-- The TLA+ trace of `gc_keeps_latest_data`'s key: the setup transaction's data at `start_ts` 1
(committed at 2), a prewrite's at 3 not committed, the watermark 3. A read at 4 finds the commit
at 2, which names `start_ts` 1: the old rule's pass dropped that data, the new one's keeps it. -/
def seedData : Nat → Option Nat := fun s => if s = 1 then some 0 else if s = 3 then some 1 else none

def seedWrites : Writes := fun t => if t = 2 then some ⟨.put, 1⟩ else none

theorem gcData_loses_under_prewrite :
    latestCommit seedWrites 4 = some 2 ∧ seedData 1 = some 0 ∧ gcDataLatest seedData 3 1 = none
      ∧ gcData seedData seedWrites 3 1 = some 0 :=
  ⟨by decide, by decide, by decide, by decide⟩

/-! ## The validation beside collections and later commits -/

/-- What a look finds after a collection that kept the commit at `k`: from `k` up what it found
before, and below `k` none. -/
theorem gcWrites_look {m : Writes} {w k ts : Nat} (hk : latestCommit m w = some k) :
    latestCommit (gcWrites m w) ts = if k ≤ ts then latestCommit m ts else none := by
  obtain ⟨_, hc, _⟩ := latest_some hk
  simp only [gcWrites, hk]
  by_cases h : k ≤ ts
  · simp only [h, ↓reduceIte]
    symm
    exact latest_congr h hc (fun u hu _ => by simp [show ¬u < k by omega])
  · simp only [h, ↓reduceIte]
    cases hl : latestCommit (fun t => if t < k then none else m t) ts with
    | none => rfl
    | some t =>
      obtain ⟨h1, h2, _⟩ := latest_some hl
      simp [show t < k by omega, isCommit] at h2

/-- What a collection at any watermark `w` does to the validation: it refuses the key after the
collection exactly when it refused it before, or when the key has a commit above `commit_ts` and at
or below `w`: the collection then took every commit under that one. So a collection hides no
conflict, and the refusals it adds are of keys without one. -/
theorem ssiFails_gcWrites {m : Writes} {top start commit w : Nat} (hw : w ≤ top) :
    ssiFails (gcWrites m w) top start commit = true ↔
      ssiFails m top start commit = true ∨ ∃ t, commit < t ∧ t ≤ w ∧ isCommit (m t) = true := by
  have htop : latestCommit (gcWrites m w) top = latestCommit m top := gcWrites_keeps_reads hw
  cases hk : latestCommit m w with
  | none =>
    simp only [gcWrites, hk]
    constructor
    · exact Or.inl
    · rintro (h | ⟨t, _, h2, h3⟩)
      · exact h
      · exact absurd (latest_none hk t h2) (by simp [h3])
  | some k =>
    obtain ⟨h1, h2, h3⟩ := latest_some hk
    by_cases hkc : k ≤ commit
    · have hcom : latestCommit (gcWrites m w) commit = latestCommit m commit := by
        simp [gcWrites_look hk, hkc]
      simp only [ssiFails, ssiConflict, htop, hcom]
      constructor
      · exact Or.inl
      · rintro (h | ⟨t, ht, htw, hct⟩)
        · exact h
        · exact absurd (h3 t (by omega) htw) (by simp [hct])
    · have hcom : latestCommit (gcWrites m w) commit = none := by simp [gcWrites_look hk, hkc]
      obtain ⟨n, hn, hkn⟩ := latest_ge (p := fun t => isCommit (m t)) (n := top) (k := k)
        (by omega) h2
      have hn' : latestCommit m top = some n := hn
      constructor
      · exact fun _ => Or.inr ⟨k, by omega, h1, h2⟩
      · intro _
        simp [ssiFails, ssiConflict, htop, hn', hcom, show commit < n by omega]

/-- `put_write`: the record `r` at the timestamp `c`. -/
def putWrite (m : Writes) (c : Nat) (r : Rec) : Writes := fun t => if t = c then some r else m t

/-- What a key's chain `m` can become: collections at watermarks up to `w`, and records put above
`low` and above every one that is there. -/
inductive Later (w low : Nat) (m : Writes) : Writes → Prop where
  | same : Later w low m m
  | gc {m' : Writes} {v : Nat} : Later w low m m' → v ≤ w → Later w low m (gcWrites m' v)
  | put {m' : Writes} {c : Nat} {r : Rec} : Later w low m m' → low < c →
      (∀ t, (m' t).isSome = true → t < c) → Later w low m (putWrite m' c r)

/-- A record put above every one there makes no refused key good. -/
theorem ssiFails_putWrite {m : Writes} {top start commit c : Nat} {r : Rec} (hc : commit ≤ top)
    (hnew : ∀ t, (m t).isSome = true → t < c) (h : ssiFails m top start commit = true) :
    ssiFails (putWrite m c r) top start commit = true := by
  have kept : ∀ t, isCommit (m t) = true → isCommit (putWrite m c r t) = true := by
    intro t ht
    have := hnew t (isCommit_isSome ht)
    simp [putWrite, show t ≠ c by omega, ht]
  rw [ssiFails_iff hc] at h ⊢
  rcases h with ⟨t, h1, h2, h3⟩ | ⟨⟨t, h1, h2⟩, h3⟩
  · exact Or.inl ⟨t, h1, h2, kept t h3⟩
  · refine Or.inr ⟨⟨t, h1, kept t h2⟩, fun u hu => ?_⟩
    have htc := hnew t (isCommit_isSome h2)
    have hct : commit < t := by
      by_cases h : t ≤ commit
      · exact absurd (h3 t h) (by simp [h2])
      · omega
    simp [putWrite, show u ≠ c by omega, h3 u hu]

/-- The validation misses no conflict, whatever is committed, and collected at any watermark, before
its first look and between its two. `m` is the chain at a moment when it holds a commit after
`start_ts` and at or before `commit_ts`, `m1` what the first look meets, `m2` what the second
does. -/
theorem ssi_looks_sound {m m1 m2 : Writes} {top low start commit : Nat} (hc : commit ≤ top)
    (h : committedBetween m start commit) (h1 : Later top low m m1) (h2 : Later top low m1 m2) :
    (ssiConflict m1 m2 top start commit).isSome = true := by
  have keeps : ∀ {a b : Writes}, Later top low a b → ssiFails a top start commit = true →
      ssiFails b top start commit = true := by
    intro a b hl ha
    induction hl with
    | same => exact ha
    | gc _ hv ih => exact (ssiFails_gcWrites hv).2 (Or.inl ih)
    | put _ _ hnew ih => exact ssiFails_putWrite hc hnew ih
  have f1 := keeps h1 ((ssiFails_iff hc).2 (Or.inl h))
  have f2 := keeps h2 f1
  unfold ssiFails ssiConflict at f1
  unfold ssiConflict
  cases hn : latestCommit m1 top with
  | none => simp [hn] at f1
  | some newest =>
    by_cases hab : commit < newest
    · cases hu : latestCommit m2 commit with
      | none => simp [hab]
      | some t =>
        obtain ⟨c, hc2⟩ := Option.isSome_iff_exists.1 f2
        rcases (ssiConflict_iff hc).1 hc2 with ⟨ht, hs⟩ | ⟨ht, _⟩
        · have : t = c := by simpa [hu] using ht
          simp [hab, show ¬t ≤ start by omega]
        · simp [hu] at ht
    · simpa [hn, hab] using f1

/-- Collections at or below `ts` and records put above it change nothing for a look at `ts`. -/
theorem later_look {m m' : Writes} {ts : Nat} (h : Later ts ts m m') :
    latestCommit m' ts = latestCommit m ts := by
  induction h with
  | same => rfl
  | gc _ hv ih => rw [gcWrites_keeps_reads hv, ih]
  | @put _ c _ _ hlow _ ih =>
    rw [← ih]
    exact latest_ext (fun u hu => by simp [putWrite, show u ≠ c by omega])

/-- Beside collections at or below `commit_ts` and commits above it the validation is exact on a key
with a commit at or below `commit_ts`: its two looks refuse the key exactly when some transaction
committed it after `start_ts` and at or before `commit_ts`. `m` is the chain once every commit at or
below `commit_ts` is in it. A watermark from `gc_watermark` is at or below `commit_ts`: a
transaction leaves the active registry, which holds the watermark at or below its `start_ts`, only
when its commit has ended. One from `min_active_ts_bounded`, which passes over old transactions, or
of the embedder's own can be above. -/
theorem ssi_looks_exact {m m1 m2 : Writes} {top start commit : Nat} (hc : commit ≤ top)
    (hunder : ∃ t, t ≤ commit ∧ isCommit (m t) = true) (h1 : Later commit commit m m1)
    (h2 : Later commit commit m1 m2) :
    (ssiConflict m1 m2 top start commit).isSome = true ↔ committedBetween m start commit := by
  have e1 := later_look h1
  have same : ssiConflict m1 m2 top start commit = ssiConflict m1 m1 top start commit := by
    unfold ssiConflict
    rw [later_look h2]
  have hsome : ¬noneUnder m1 top commit := by
    rintro ⟨_, hnone⟩
    obtain ⟨t, ht, hct⟩ := hunder
    obtain ⟨u, hu, _⟩ := latest_ge (p := fun t => isCommit (m t)) ht hct
    obtain ⟨h4, h5, _⟩ := latest_some (e1.trans hu)
    exact absurd (hnone u h4) (by simp [h5])
  rw [same, committedBetween_iff, ← e1, ← committedBetween_iff]
  exact ssiFails_exact hc hsome

/-- The TLA+ trace of `one_look_at_records`'s key
(`proofs/tla/mvcc/MV_mut_one_look_at_records_counterexample.txt`): committed at 2, at 5 and at 8,
then a collection at 8. For a transaction that began at 3 and took 6 as its `commit_ts` the commit
at 5 is a conflict. One look at or below 6 finds none, and the rule that took none for no conflict
passed the key; the validation refuses it. -/
def overwrittenKey : Writes := fun t =>
  if t = 2 then some ⟨.put, 1⟩ else if t = 5 then some ⟨.put, 4⟩
  else if t = 8 then some ⟨.put, 7⟩ else none

theorem ssi_none_under :
    committedBetween overwrittenKey 3 6
      ∧ latestCommit (gcWrites overwrittenKey 8) 6 = none
      ∧ ssiFails (gcWrites overwrittenKey 8) 10 3 6 = true :=
  ⟨⟨5, by decide, by decide, by decide⟩, by decide, by decide⟩

/-! ## The floor of a key -/

/-- `Chain::gc_writes`'s floor: a collection that keeps the commit at `k` and takes a record under
it raises the floor to `k` (KF, before the cut). One that finds nothing to take leaves the floor
as it is. -/
def gcFloor (m : Writes) (f w : Nat) : Nat :=
  match latestCommit m w with
  | none => f
  | some 0 => f
  | some (k + 1) => if (latestWrite m k).isSome then max f (k + 1) else f

/-- The floor never falls. -/
theorem gcFloor_ge (m : Writes) (f w : Nat) : f ≤ gcFloor m f w := by
  unfold gcFloor
  split
  · exact Nat.le_refl _
  · exact Nat.le_refl _
  · split
    · exact Nat.le_max_left _ _
    · exact Nat.le_refl _

/-- A collection that takes a commit leaves a floor above zero. -/
theorem gcFloor_pos {m : Writes} {f w t : Nat} (ht : isCommit (m t) = true)
    (hgone : isCommit (gcWrites m w t) = false) : 0 < gcFloor m f w := by
  cases hk : latestCommit m w with
  | none => simp [gcWrites, hk, ht] at hgone
  | some k =>
    by_cases htk : t < k
    · cases k with
      | zero => omega
      | succ j =>
        obtain ⟨u, hu, _⟩ := latest_ge (p := fun t => (m t).isSome) (n := j) (k := t)
          (by omega) (isCommit_isSome ht)
        have hsome : (latestWrite m j).isSome = true := by simp [latestWrite, hu]
        simp only [gcFloor, hk, hsome, ↓reduceIte]
        exact Nat.lt_of_lt_of_le (Nat.succ_pos j) (Nat.le_max_right f (j + 1))
    · simp [gcWrites, hk, htk, ht] at hgone

/-- What a key's chain and its floor can become: `Later`, with the floor each collection
leaves. -/
inductive LaterFloor (w low : Nat) (m : Writes) (f : Nat) : Writes → Nat → Prop where
  | same : LaterFloor w low m f m f
  | gc {m' : Writes} {f' v : Nat} : LaterFloor w low m f m' f' → v ≤ w →
      LaterFloor w low m f (gcWrites m' v) (gcFloor m' f' v)
  | put {m' : Writes} {f' c : Nat} {r : Rec} : LaterFloor w low m f m' f' → low < c →
      (∀ t, (m' t).isSome = true → t < c) → LaterFloor w low m f (putWrite m' c r) f'

/-- The chain of a `LaterFloor` is a `Later`. -/
theorem LaterFloor.later {w low f f' : Nat} {m m' : Writes} (h : LaterFloor w low m f m' f') :
    Later w low m m' := by
  induction h with
  | same => exact .same
  | gc _ hv ih => exact .gc ih hv
  | put _ hlow hnew ih => exact .put ih hlow hnew

/-- The floor of a `LaterFloor` is at or above the one it began with. -/
theorem LaterFloor.floor_le {w low f f' : Nat} {m m' : Writes} (h : LaterFloor w low m f m' f') :
    f ≤ f' := by
  induction h with
  | same => exact Nat.le_refl _
  | @gc a fa v _ _ ih => exact Nat.le_trans ih (gcFloor_ge a fa v)
  | put _ _ _ ih => exact ih

/-- A commit at or below `ts` stays, or a collection took it and left a floor above zero. -/
theorem LaterFloor.keeps {w low ts f f' : Nat} {m m' : Writes} (h : LaterFloor w low m f m' f')
    (hc : ∃ t, t ≤ ts ∧ isCommit (m t) = true) :
    (∃ t, t ≤ ts ∧ isCommit (m' t) = true) ∨ 0 < f' := by
  induction h with
  | same => exact Or.inl hc
  | @gc a fa v _ _ ih =>
    rcases ih with ⟨t, ht, hct⟩ | hpos
    · by_cases hkept : isCommit (gcWrites a v t) = true
      · exact Or.inl ⟨t, ht, hkept⟩
      · exact Or.inr (gcFloor_pos hct (by simpa using hkept))
    · exact Or.inr (Nat.lt_of_lt_of_le hpos (gcFloor_ge a fa v))
  | @put a fa c r _ _ hnew ih =>
    rcases ih with ⟨t, ht, hct⟩ | hpos
    · have := hnew t (isCommit_isSome hct)
      exact Or.inl ⟨t, ht, by simp [putWrite, show t ≠ c by omega, hct]⟩
    · exact Or.inr hpos

/-- `validate_key` over a storage that names its floors (`Storage::gc_floor`): `floor` is the
key's, read after the second look, `none` for a storage that names none. Where the second look
finds no commit at or below `commit_ts`, a floor of zero says that no collection took a record of
the key: it had no commit there, and the key is good. -/
def ssiConflictFloor (m m' : Writes) (floor : Option Nat) (top start commit : Nat) :
    Option Nat :=
  match latestCommit m top with
  | none => none
  | some newest =>
    if commit < newest then
      match latestCommit m' commit with
      | some t => if t ≤ start then none else some t
      | none => if floor = some 0 then none else some newest
    else if start < newest then some newest
    else none

/-- Over a storage that names no floor the validation is `ssiConflict`, as before. -/
theorem ssiConflictFloor_none (m m' : Writes) (top start commit : Nat) :
    ssiConflictFloor m m' none top start commit = ssiConflict m m' top start commit := by
  unfold ssiConflictFloor ssiConflict
  cases latestCommit m top with
  | none => rfl
  | some newest =>
    by_cases hab : commit < newest
    · cases latestCommit m' commit with
      | none => simp [hab]
      | some t => simp [hab]
    · simp [hab]

/-- With a floor of zero the validation is exact, whatever the chain: it refuses the key exactly
when some transaction committed it after `start_ts` and at or before `commit_ts`. A key committed
for the first time above `commit_ts` is good (`ssi_floor_passes_new_key`). -/
theorem ssiConflictFloor_exact {m : Writes} {top start commit : Nat} (hc : commit ≤ top) :
    (ssiConflictFloor m m (some 0) top start commit).isSome = true ↔
      committedBetween m start commit := by
  rw [committedBetween_iff]
  unfold ssiConflictFloor
  cases hn : latestCommit m top with
  | none =>
    constructor
    · intro h
      simp at h
    · rintro ⟨t, hu, _⟩
      obtain ⟨h1, h2, _⟩ := latest_some hu
      exact absurd (latest_none hn t (by omega)) (by simp [h2])
  | some newest =>
    obtain ⟨h1, h2, h3⟩ := latest_some hn
    by_cases hab : commit < newest
    · cases hu : latestCommit m commit with
      | none => simp [hab]
      | some t =>
        by_cases ht : t ≤ start
        · simp [hab, ht]
        · simp [hab, ht]
          omega
    · obtain ⟨t, hu, hnt⟩ := latest_ge (p := fun t => isCommit (m t)) (n := commit)
        (k := newest) (by omega) h2
      obtain ⟨ht1, ht2, _⟩ := latest_some hu
      have htn : t = newest := by
        by_cases h : newest < t
        · exact absurd (h3 t h (by omega)) (by simp [ht2])
        · omega
      subst htn
      have hu' : latestCommit m commit = some t := hu
      by_cases hs : start < t
      · simp [hab, hs, hu']
      · simp [hab, hs, hu']

/-- The validation over floors misses no conflict, whatever is committed, and collected at any
watermark, before its first look and between its two. `m` is the chain at a moment when it holds
a commit after `start_ts` and at or before `commit_ts`, `m1` what the first look meets, `m2` what
the second does, and `f3` the floor read after it, at or above the floor `f2` of that moment. -/
theorem ssi_floor_sound {m m1 m2 : Writes} {top low start commit f f1 f2 f3 : Nat}
    (hc : commit ≤ top) (h : committedBetween m start commit)
    (h1 : LaterFloor top low m f m1 f1) (h2 : LaterFloor top low m1 f1 m2 f2) (h3 : f2 ≤ f3) :
    (ssiConflictFloor m1 m2 (some f3) top start commit).isSome = true := by
  have old := ssi_looks_sound hc h h1.later h2.later
  have hpos : latestCommit m2 commit = none → 0 < f3 := by
    intro hnone
    obtain ⟨t, _, ht2, ht3⟩ := h
    rcases h1.keeps (ts := commit) ⟨t, ht2, ht3⟩ with hk | hf1
    · rcases h2.keeps (ts := commit) hk with ⟨u, hu, hcu⟩ | hf2
      · exact absurd (latest_none hnone u hu) (by simp [hcu])
      · omega
    · have := h2.floor_le
      omega
  unfold ssiConflict at old
  unfold ssiConflictFloor
  cases hn : latestCommit m1 top with
  | none => simp [hn] at old
  | some newest =>
    simp only [hn] at old
    by_cases hab : commit < newest
    · cases hu : latestCommit m2 commit with
      | none =>
        have := hpos hu
        simp [hab, show f3 ≠ 0 by omega]
      | some t => simpa [hab, hu] using old
    · simpa [hab] using old

/-- The key of `ssi_refuses_new_key` over a storage that names its floors: no collection took a
record of it, its floor is zero, and the validation passes it. -/
theorem ssi_floor_passes_new_key : ssiConflictFloor newKey newKey (some 0) 10 4 6 = none := by
  decide

/-- The key of `ssi_none_under` over floors: the collection at 8 keeps the commit at 8, takes
the two under it and raises the floor to 8, and the validation refuses the key. -/
theorem ssi_floor_none_under :
    gcFloor overwrittenKey 0 8 = 8
      ∧ ssiConflictFloor (gcWrites overwrittenKey 8) (gcWrites overwrittenKey 8) (some 8) 10 3 6
          = some 8 := by
  decide

/-! ## The answer a transaction holds, and the watermark under it -/

/-- `held.min(horizon)`: what `Txn::safe_read_ts` leaves in the transaction's word after an
answer. -/
def hold (held answer : Nat) : Nat := min held answer

/-- The word of a transaction that began at `start`, after the answers it was given, oldest
first. -/
def holds (start : Nat) (answers : List Nat) : Nat := answers.foldl hold start

/-- The word never rises above the transaction's `start_ts`. -/
theorem holds_le_start (start : Nat) (answers : List Nat) : holds start answers ≤ start := by
  unfold holds
  induction answers generalizing start with
  | nil => exact Nat.le_refl _
  | cons a rest ih =>
    simp only [List.foldl_cons]
    exact Nat.le_trans (ih (hold start a)) (Nat.min_le_left _ _)

/-- Every answer stays held: the word is at or below each one the transaction was given. -/
theorem holds_le_answer {start a : Nat} {answers : List Nat} (ha : a ∈ answers) :
    holds start answers ≤ a := by
  induction answers generalizing start with
  | nil => cases ha
  | cons b rest ih =>
    have hstep : holds start (b :: rest) = holds (hold start b) rest := rfl
    rw [hstep]
    rcases List.mem_cons.mp ha with hab | hrest
    · subst hab
      exact Nat.le_trans (holds_le_start (hold start a) rest) (Nat.min_le_right _ _)
    · exact ih hrest

/-- `watermark_under_horizons`: the least of the first walk's answer, the oldest writer in
flight and the second walk's answer, `[in_flight, held].flatten().fold(least, min)`. -/
def under (least : Nat) (inFlight held : Option Nat) : Nat :=
  match inFlight, held with
  | none, none => least
  | some w, none => min least w
  | none, some h => min least h
  | some w, some h => min (min least w) h

theorem under_le_least (least : Nat) (inFlight held : Option Nat) :
    under least inFlight held ≤ least := by
  cases inFlight <;> cases held <;> simp only [under] <;> omega

/-- The watermark is at or below the oldest writer the walk of the writers found. -/
theorem under_le_in_flight (least w : Nat) (held : Option Nat) :
    under least (some w) held ≤ w := by
  cases held <;> simp only [under] <;> omega

/-- And at or below the least word the second walk found: an answer held, or the 0 of a
transaction that asks. -/
theorem under_le_held (least h : Nat) (inFlight : Option Nat) :
    under least inFlight (some h) ≤ h := by
  cases inFlight <;> simp only [under] <;> omega

/-- No commit at `w`: the greatest commit at or below `w` is the one at or below `w - 1`. -/
theorem latestCommit_below {m : Writes} {w : Nat} (hno : isCommit (m w) = false) :
    latestCommit m w = latestCommit m (w - 1) := by
  cases w with
  | zero => rfl
  | succ n =>
    unfold latestCommit
    rw [latest]
    simp [hno]

/-- A collection at the `start_ts` `w` of a writer is the collection at `w - 1`: the oracle gave
`w` as a `start_ts`, so no commit is at it. -/
theorem gcWrites_at_writer {m : Writes} {w : Nat} (hno : isCommit (m w) = false) :
    gcWrites m w = gcWrites m (w - 1) := by
  unfold gcWrites
  rw [latestCommit_below hno]

theorem gcData_at_writer {α : Type} {d : Nat → Option α} {m : Writes} {w : Nat}
    (hno : isCommit (m w) = false) : gcData d m w = gcData d m (w - 1) := by
  unfold gcData
  rw [latestCommit_below hno]

/-- A collection at a watermark at or below the `start_ts` `w` of a writer changes no read at
the answer given below that writer, `w - 1`. -/
theorem gcWrites_keeps_read_below_writer {m : Writes} {wm w : Nat} (hwm : wm ≤ w)
    (hno : isCommit (m w) = false) :
    latestCommit (gcWrites m wm) (w - 1) = latestCommit m (w - 1) := by
  by_cases h : wm ≤ w - 1
  · exact gcWrites_keeps_reads h
  · have hw : wm = w := by omega
    subst hw
    rw [gcWrites_at_writer hno]
    exact gcWrites_keeps_reads (Nat.le_refl _)

/-- A read at an answer `a` that a transaction holds finds the version it found before a
collection at the watermark: the second walk found the transaction's word, at or below `a`
(`holds_le_answer`). -/
theorem under_keeps_held_read {m : Writes} {least word a : Nat} {inFlight : Option Nat}
    (hword : word ≤ a) :
    latestCommit (gcWrites m (under least inFlight (some word))) a = latestCommit m a :=
  gcWrites_keeps_reads (Nat.le_trans (under_le_held least word inFlight) hword)

/-- And a read at the answer below a writer `w` still in flight, whose walk found a writer `f`
at or below it. -/
theorem under_keeps_read_below_writer {m : Writes} {least f w : Nat} {held : Option Nat}
    (hf : f ≤ w) (hno : isCommit (m w) = false) :
    latestCommit (gcWrites m (under least (some f) held)) (w - 1) = latestCommit m (w - 1) :=
  gcWrites_keeps_read_below_writer (Nat.le_trans (under_le_in_flight least f held) hf) hno

end Kovan.Mvcc
