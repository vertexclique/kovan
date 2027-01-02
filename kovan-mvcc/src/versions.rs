//! A key's versions: the records of its commits and the data of its writes, with no lock.
//!
//! A [`Chain`] is two lists over one kind of node. The *records* are sorted by `commit_ts`,
//! newest first, the *data* by `start_ts`, newest first. `put_data` makes a [`Version`] and
//! puts it in the data; `put_write` of a Put claims that version and puts the same node in
//! the records, so a committed Put is one node and a read finds its value beside its record.
//!
//! What holds, and what each step rests on (`proofs/tla/mvcc/Versions.tla`, whose labels
//! the comments here name):
//!
//! - A link whose `FROZEN` flag is set never changes again: every compare-exchange compares
//!   the whole word. Nothing is put behind a version that left the data, and nothing behind
//!   a node a collection has passed.
//! - A version enters a list by one compare-exchange and leaves it by one, so a read answers
//!   what the store held at some moment of its call.
//! - Whoever takes a version out of a list releases that list's bit of its `state`, and
//!   whoever clears the last of the two retires it: once, and never while a list holds it.
//! - A record put at the head carries a jump, a pointer to an older record that a walk follows
//!   without loading a link to it. A collection raises the chain's `floor` to the `commit_ts`
//!   it keeps before it cuts, and no walk jumps to a record at or below the floor it loaded
//!   after the head: so never to one retired before its guard could cover it.
//!
//! Every operation runs under one guard of the caller, from its first load to its end.

use crate::storage::{Value, WriteInfo, WriteKind};
use crate::sync::{AtomicPtr, AtomicU32, AtomicU64};
use core::ptr::null_mut;
use core::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, SeqCst};
use kovan::{Atomic, Guard, RetiredNode, Shared, alloc_node, drop_node, retire_node};

/// Address bit 0 of a link word: the link never changes again.
const FROZEN: usize = 1;

/// `Version::state`: the lists the version is in, and the kind of its record.
const IN_DATA: u32 = 1;
const IN_RECORDS: u32 = 2;
const PUT: u32 = 1 << 2;
const DELETE: u32 = 2 << 2;
const ROLLBACK: u32 = 3 << 2;
const KIND: u32 = 3 << 2;

/// `Version::classes`: the class of the version's jump, and that of its target's, `TARGET`
/// bits up.
const TARGET: u32 = 16;
const CLASS: u32 = (1 << TARGET) - 1;

/// One version of a key: its data, its record, or both.
///
/// `commit_ts`, the kind in `state`, `jump`, `jump_ts` and `classes` are written before the
/// version enters the records and never afterwards, so they are loaded `Relaxed`: the
/// exchange that publishes the version releases them.
#[repr(C)]
pub(crate) struct Version {
    /// kovan's header, first, as `retire_node` asks.
    retired: RetiredNode,
    /// The next older record. Frozen, and null, behind a collection's cut.
    record_next: Atomic<Version>,
    /// An older record to skip to, null where the record has none.
    jump: AtomicPtr<Version>,
    /// The `commit_ts` of `jump`'s target, 0 where there is none.
    jump_ts: AtomicU64,
    commit_ts: AtomicU64,
    state: AtomicU32,
    classes: AtomicU32,
    /// The next older data. Frozen once the version left the data.
    data_next: Atomic<Version>,
    /// The bytes of a Put's data; `None` in a record that has a node of its own.
    value: Option<Value>,
    start_ts: u64,
}

// What a read of the newest version touches is one line of the chain and the version: the
// sizes are part of the design. Shuttle's atomics are larger.
#[cfg(all(target_pointer_width = "64", not(feature = "shuttle")))]
const _: () = {
    assert!(size_of::<Version>() == 104);
    assert!(size_of::<Chain>() == 64);
};

/// The versions of one key. Made with the key's first version; it never moves.
#[repr(C, align(64))]
pub(crate) struct Chain {
    /// The newest record.
    records: Atomic<Version>,
    /// The newest data.
    data: Atomic<Version>,
    /// The greatest `commit_ts` a collection of the records kept.
    floor: AtomicU64,
}

fn is_frozen(link: Shared<'_, Version>) -> bool {
    link.as_raw().addr() & FROZEN != 0
}

/// The pointer in a link word.
fn thawed(link: Shared<'_, Version>) -> Shared<'_, Version> {
    // SAFETY: the same allocation, or null.
    unsafe { Shared::from_raw(link.as_raw().map_addr(|addr| addr & !FROZEN)) }
}

/// The link word of a pointer, with the flag.
fn frozen(link: Shared<'_, Version>) -> Shared<'_, Version> {
    // SAFETY: the same allocation, or null.
    unsafe { Shared::from_raw(link.as_raw().map_addr(|addr| addr | FROZEN)) }
}

fn null<'g>() -> Shared<'g, Version> {
    // SAFETY: null.
    unsafe { Shared::from_raw(null_mut()) }
}

/// The version a link or a jump leads to, `None` at the end of a list: every walk reads a
/// version through here.
///
/// # Safety
///
/// `at` has no flag, and is null, or was loaded from a link under the guard `'g` borrows, or
/// is the target of a jump above the floor that guard's walk loaded.
#[inline(always)]
unsafe fn version<'g>(at: Shared<'g, Version>) -> Option<&'g Version> {
    // SAFETY: the caller's.
    let version = unsafe { at.as_ref() }?;
    #[cfg(test)]
    probe::read(version);
    Some(version)
}

impl Version {
    fn new(start_ts: u64, value: Option<Value>, commit_ts: u64, state: u32) -> Self {
        #[cfg(test)]
        probe::made();
        Self {
            retired: RetiredNode::new(),
            record_next: Atomic::null(),
            jump: AtomicPtr::new(null_mut()),
            jump_ts: AtomicU64::new(0),
            commit_ts: AtomicU64::new(commit_ts),
            state: AtomicU32::new(state),
            classes: AtomicU32::new(0),
            data_next: Atomic::null(),
            value,
            start_ts,
        }
    }

    pub(crate) fn commit_ts(&self) -> u64 {
        self.commit_ts.load(Relaxed)
    }

    /// The kind of its record. Only for a version met in the records.
    pub(crate) fn kind(&self) -> WriteKind {
        match self.state.load(Relaxed) & KIND {
            PUT => WriteKind::Put,
            DELETE => WriteKind::Delete,
            _ => WriteKind::Rollback,
        }
    }

    /// Its record as the storage answers it. Only for a version met in the records.
    pub(crate) fn record(&self) -> (u64, WriteInfo) {
        let info = WriteInfo {
            start_ts: self.start_ts,
            kind: self.kind(),
        };
        (self.commit_ts(), info)
    }

    /// RV: the value, unless the version left the data.
    fn live_value(&self, guard: &Guard) -> Option<&Value> {
        // SAFETY: only the flag is read.
        let link = unsafe { self.data_next.load_unprotected(Acquire, guard) };
        self.value.as_ref().filter(|_| !is_frozen(link))
    }
}

/// DO, KO, GO: takes the version out of `list`; whoever takes it out of its last one retires
/// it. The only place that retires a version.
///
/// # Safety
///
/// The caller took `version` out of `list` with an exchange of its own, and holds a guard
/// that covers it.
unsafe fn release(version: Shared<'_, Version>, list: u32) {
    // SAFETY: the caller's guard covers it.
    let was = unsafe { version.deref() }.state.fetch_and(!list, AcqRel);
    if was & (IN_DATA | IN_RECORDS) == list {
        // SAFETY: it is in no list, and only this call cleared the last bit.
        unsafe { retire_node(version.as_raw()) };
        #[cfg(test)]
        probe::retired();
    }
}

/// Where a walk of the data ended: the first version at or below a `start_ts`, the link that
/// led to it, and what its own link held.
struct Place<'g> {
    link: &'g Atomic<Version>,
    cur: Shared<'g, Version>,
    next: Shared<'g, Version>,
}

/// Where a walk of the records ended: the first record at or below a `commit_ts`, the last
/// one above it that the walk reached by a link, and the last Rollback record it passed over.
struct Found<'g> {
    above: Option<&'g Version>,
    at: Shared<'g, Version>,
    passed: *const Version,
}

impl<'g> Found<'g> {
    fn version(&self) -> Option<&'g Version> {
        // SAFETY: what `seek` read last, under the walk's guard.
        unsafe { self.at.as_ref() }
    }
}

impl Chain {
    pub(crate) fn new() -> Self {
        Self {
            records: Atomic::null(),
            data: Atomic::null(),
            floor: AtomicU64::new(0),
        }
    }

    /// Whether the key has a record.
    pub(crate) fn has_records(&self, guard: &Guard) -> bool {
        !self.records.load(Relaxed, guard).is_null()
    }

    // ------------------------------------------------------------------- the data

    /// DN, DU, DO: the first version of the data at or below `start_ts`, from `head`, a load
    /// of `self.data` by the caller (DH). A version that left the data and is still linked is
    /// taken off on the way.
    fn find<'g>(&'g self, head: Shared<'g, Version>, start_ts: u64, guard: &'g Guard) -> Place<'g> {
        let mut link = &self.data;
        let mut cur = head;
        loop {
            // SAFETY: loaded from a link under `guard`.
            let Some(at) = (unsafe { version(cur) }) else {
                return Place {
                    link,
                    cur,
                    next: null(),
                };
            };
            let next = at.data_next.load(Acquire, guard);
            #[cfg(test)]
            probe::still(at);
            if is_frozen(next) {
                let next = thawed(next);
                if link
                    .compare_exchange(cur, next, AcqRel, Acquire, guard)
                    .is_ok()
                {
                    // SAFETY: the exchange took it off the data.
                    unsafe { release(cur, IN_DATA) };
                    cur = next;
                } else {
                    link = &self.data;
                    cur = link.load(Acquire, guard);
                }
            } else if at.start_ts > start_ts {
                link = &at.data_next;
                cur = next;
            } else {
                return Place { link, cur, next };
            }
        }
    }

    /// DU, DO after the caller froze `place.cur`, which `next` follows: it returns once the
    /// version is off the data, by this exchange or by one more walk.
    fn unlink<'g>(&'g self, place: &Place<'g>, next: Shared<'g, Version>, guard: &'g Guard) {
        #[cfg(test)]
        probe::step("DU");
        if place
            .link
            .compare_exchange(place.cur, next, AcqRel, Acquire, guard)
            .is_ok()
        {
            // SAFETY: the exchange took it off the data.
            unsafe { release(place.cur, IN_DATA) };
        } else {
            // SAFETY: loaded under `guard`.
            let start_ts = unsafe { place.cur.deref() }.start_ts;
            self.find(self.data.load(Acquire, guard), start_ts, guard);
        }
    }

    /// The data of the transaction that began at `start_ts`: put, or put in the place of the
    /// data that was there.
    pub(crate) fn put_data(&self, start_ts: u64, value: Value, guard: &Guard) {
        let new = Version::new(start_ts, Some(value), 0, IN_DATA);
        // SAFETY: a fresh node, published by one of the two exchanges below, once.
        let node = unsafe { Shared::from_raw(alloc_node(new)) };
        // SAFETY: not published yet, or covered by the guard.
        let new = unsafe { node.deref() };
        loop {
            let place = self.find(self.data.load(Acquire, guard), start_ts, guard);
            // SAFETY: loaded under `guard`.
            match unsafe { version(place.cur) } {
                // DR: the old version leaves and the new one is there, in one step.
                Some(old) if old.start_ts == start_ts => {
                    new.data_next.store(place.next, Relaxed);
                    if old
                        .data_next
                        .compare_exchange(place.next, frozen(node), AcqRel, Acquire, guard)
                        .is_ok()
                    {
                        return self.unlink(&place, node, guard);
                    }
                }
                // DI
                _ => {
                    new.data_next.store(place.cur, Relaxed);
                    if place
                        .link
                        .compare_exchange(place.cur, node, AcqRel, Acquire, guard)
                        .is_ok()
                    {
                        return;
                    }
                }
            }
        }
    }

    /// Takes the data of the transaction that began at `start_ts` out, if it is there.
    pub(crate) fn delete_data(&self, start_ts: u64, guard: &Guard) {
        loop {
            let place = self.find(self.data.load(Acquire, guard), start_ts, guard);
            // SAFETY: loaded under `guard`.
            let Some(at) = (unsafe { version(place.cur) }) else {
                return;
            };
            if at.start_ts != start_ts {
                return;
            }
            // DX: the version is gone here.
            if at
                .data_next
                .compare_exchange(place.next, frozen(place.next), AcqRel, Acquire, guard)
                .is_ok()
            {
                return self.unlink(&place, place.next, guard);
            }
        }
    }

    /// The data of the transaction that began at `start_ts`.
    pub(crate) fn data_at<'g>(&'g self, start_ts: u64, guard: &'g Guard) -> Option<&'g Value> {
        // DH
        let head = self.data.load(Acquire, guard);
        #[cfg(test)]
        probe::step("DH");
        // No commit of a key lies between the `start_ts` and the `commit_ts` of another, so
        // the record above `start_ts` is the one that names this data, and the jumps lead
        // there.
        // SAFETY: loaded under `guard`.
        if unsafe { version(head) }.is_some_and(|newest| newest.start_ts > start_ts)
            && let Some(above) = self.seek(start_ts, false, guard).above
            && above.start_ts == start_ts
            && let Some(value) = above.live_value(guard)
        {
            return Some(value);
        }
        self.data_from(head, start_ts, guard)
    }

    fn data_from<'g>(
        &'g self,
        head: Shared<'g, Version>,
        start_ts: u64,
        guard: &'g Guard,
    ) -> Option<&'g Value> {
        // SAFETY: loaded under `guard`.
        unsafe { version(self.find(head, start_ts, guard).cur) }
            .filter(|at| at.start_ts == start_ts)
            .and_then(|at| at.value.as_ref())
    }

    /// The value the record `at` committed: beside it, or in the data.
    pub(crate) fn value_of<'g>(&'g self, at: &'g Version, guard: &'g Guard) -> Option<&'g Value> {
        at.live_value(guard)
            .or_else(|| self.data_from(self.data.load(Acquire, guard), at.start_ts, guard))
    }

    // ---------------------------------------------------------------- the records

    /// RH, RN, RF: the newest record at or below `ts`. With `commits`, Rollback records are
    /// passed over, by their link and never by their jump.
    #[inline]
    fn seek<'g>(&'g self, ts: u64, commits: bool, guard: &'g Guard) -> Found<'g> {
        let mut bound = ts;
        let mut floor = None;
        let mut above = None;
        let mut passed = core::ptr::null();
        let mut cur = self.records.load(Acquire, guard);
        #[cfg(test)]
        probe::step("RH");
        loop {
            // SAFETY: loaded under `guard`, or a jump's target above the floor.
            let Some(at) = (unsafe { version(cur) }) else {
                return Found {
                    above,
                    at: cur,
                    passed,
                };
            };
            let commit_ts = at.commit_ts();
            if commit_ts <= bound {
                if !(commits && at.kind() == WriteKind::Rollback) {
                    return Found {
                        above,
                        at: cur,
                        passed,
                    };
                }
                passed = at;
                let Some(below) = commit_ts.checked_sub(1) else {
                    return Found {
                        above,
                        at: null(),
                        passed,
                    };
                };
                bound = below;
            } else {
                let jump_ts = at.jump_ts.load(Relaxed);
                // The floor is loaded after the head, once a walk, and kept: a collection
                // that retired the target raised it before this walk's guard was published.
                if jump_ts > bound
                    && jump_ts > *floor.get_or_insert_with(|| self.floor.load(SeqCst))
                {
                    // SAFETY: a version of this chain. `above` stays: the target is above
                    // the bound, so the walk goes on over a link before it ends.
                    cur = unsafe { Shared::from_raw(at.jump.load(Relaxed)) };
                    #[cfg(test)]
                    probe::still(at);
                    continue;
                }
            }
            above = Some(at);
            #[cfg(test)]
            probe::step("RN");
            // A frozen link of the records is null: the end.
            cur = thawed(at.record_next.load(Acquire, guard));
            #[cfg(test)]
            probe::still(at);
        }
    }

    /// The newest record at or below `ts`, a Rollback record too.
    pub(crate) fn latest_write<'g>(&'g self, ts: u64, guard: &'g Guard) -> Option<&'g Version> {
        self.seek(ts, false, guard).version()
    }

    /// The newest Put or Delete at or below `ts`.
    ///
    /// While a walk is below a Rollback record it passed over, a record put under that one
    /// can be missed: a walk that passed one is made again until two in a row end alike.
    pub(crate) fn latest_commit<'g>(&'g self, ts: u64, guard: &'g Guard) -> Option<&'g Version> {
        let mut last = None;
        loop {
            let found = self.seek(ts, true, guard);
            let end = (found.passed, found.at);
            if found.passed.is_null() || last == Some(end) {
                return found.version();
            }
            last = Some(end);
        }
    }

    /// WC, WS: the version that carries the data of the transaction that began at `start_ts`,
    /// for its record. It succeeds once in the life of a version: the kind stays in the state.
    fn claim<'g>(&'g self, start_ts: u64, guard: &'g Guard) -> Option<Shared<'g, Version>> {
        let head = self.data.load(Acquire, guard);
        // SAFETY: loaded under `guard`.
        let at = unsafe { version(head) }.filter(|at| at.start_ts == start_ts)?;
        let claimed = at
            .state
            .compare_exchange(IN_DATA, IN_DATA | IN_RECORDS | PUT, AcqRel, Acquire)
            .is_ok()
            .then_some(head);
        #[cfg(test)]
        if claimed.is_some() {
            probe::claimed(at, guard);
        }
        claimed
    }

    /// The record of a commit at `commit_ts`. It goes in front of one with the same
    /// `commit_ts`, which it hides from every later walk.
    pub(crate) fn put_write(&self, commit_ts: u64, info: &WriteInfo, guard: &Guard) {
        let (kind, claimed) = match info.kind {
            WriteKind::Put => (PUT, self.claim(info.start_ts, guard)),
            WriteKind::Delete => (DELETE, None),
            WriteKind::Rollback => (ROLLBACK, None),
        };
        let node = claimed.unwrap_or_else(|| {
            let own = Version::new(info.start_ts, None, commit_ts, IN_RECORDS | kind);
            // SAFETY: a fresh node, published by the exchange below, once.
            unsafe { Shared::from_raw(alloc_node(own)) }
        });
        // SAFETY: this call's own node, or covered by the guard.
        let record = unsafe { node.deref() };
        record.commit_ts.store(commit_ts, Relaxed);
        loop {
            let found = self.seek(commit_ts, false, guard);
            record.record_next.store(found.at, Relaxed);
            // A record that goes in the middle has no jump, and an earlier round may have
            // set one.
            let (jump, jump_ts, classes) = match found.above {
                None => self.jump_over(found.at),
                Some(_) => (null_mut(), 0, 0),
            };
            record.jump.store(jump, Relaxed);
            record.jump_ts.store(jump_ts, Relaxed);
            record.classes.store(classes, Relaxed);
            // WP at the head, WI in the middle.
            let link = found
                .above
                .map_or(&self.records, |above| &above.record_next);
            if link
                .compare_exchange(found.at, node, AcqRel, Acquire, guard)
                .is_ok()
            {
                return;
            }
        }
    }

    /// WF, and the jump of a new head over `head`: its target, the target's `commit_ts`, the
    /// classes. The rule of skew-binary lists: a jump joins two jumps of one class, so a walk
    /// to any record of `n` passes about `3 lg n` at most.
    fn jump_over(&self, head: Shared<'_, Version>) -> (*mut Version, u64, u32) {
        // SAFETY: loaded under the caller's guard.
        let Some(over) = (unsafe { version(head) }) else {
            return (null_mut(), 0, 0);
        };
        let (jump, jump_ts) = (over.jump.load(Relaxed), over.jump_ts.load(Relaxed));
        let classes = over.classes.load(Relaxed);
        let class = classes & CLASS;
        if !jump.is_null()
            && class == classes >> TARGET
            && jump_ts > self.floor.load(SeqCst)
            // SAFETY: above the floor: not retired before the guard covers it.
            && let Some(target) = unsafe { version(Shared::from_raw(jump)) }
        {
            let past = target.classes.load(Relaxed) & !CLASS;
            (
                target.jump.load(Relaxed),
                target.jump_ts.load(Relaxed),
                past | (class + 1),
            )
        } else {
            (head.as_raw(), over.commit_ts(), class << TARGET | 1)
        }
    }

    // ------------------------------------------------------------ the collections

    /// RC: the greatest `commit_ts` a collection of the records kept with a record behind it:
    /// every record under it is cut, or about to be (KF comes before the cut). 0 while no
    /// collection took any. A walk that found no commit asks after it: under a floor above 0
    /// the commit it looked for may be gone. The commit a floor names is still there, so a
    /// walk at or above it that found none looked under a Rollback record put over it.
    pub(crate) fn floor(&self) -> u64 {
        self.floor.load(SeqCst)
    }

    /// Removes the records older than the newest commit at or below `watermark`, and answers
    /// how many `commit_ts` they were.
    ///
    /// One walk, not [`latest_commit`](Self::latest_commit)'s repetition: where it misses a
    /// commit that was just put, it keeps an older one and takes less.
    pub(crate) fn gc_writes(&self, watermark: u64, guard: &Guard) -> usize {
        let Some(keep) = self.seek(watermark, true, guard).version() else {
            return 0;
        };
        let kept_ts = keep.commit_ts();
        let mut cur = loop {
            // KL
            let next = keep.record_next.load(Acquire, guard);
            if thawed(next).is_null() {
                return 0;
            }
            // KF, before the cut: a walk that begins after the cut sees it.
            self.floor.fetch_max(kept_ts, SeqCst);
            // KC: every record behind `keep` is gone here.
            if keep
                .record_next
                .compare_exchange(next, null(), AcqRel, Acquire, guard)
                .is_ok()
            {
                break next;
            }
        };
        let (mut last, mut removed) = (kept_ts, 0);
        // SAFETY: the cut detached them; each is released once, by this walk.
        while let Some(at) = unsafe { version(cur) } {
            // KZ: nothing is put behind it from here on, and a walk that meets it ends.
            let next = at.record_next.swap(frozen(null()), AcqRel, guard);
            let commit_ts = at.commit_ts();
            removed += usize::from(commit_ts != last);
            last = commit_ts;
            // SAFETY: KO, as above.
            unsafe { release(cur, IN_RECORDS) };
            cur = thawed(next);
        }
        removed
    }

    /// Removes the data older than that of the newest commit at or below `watermark`, and
    /// answers how many versions.
    pub(crate) fn gc_data(&self, watermark: u64, guard: &Guard) -> usize {
        let Some(keep) = self.seek(watermark, true, guard).version() else {
            return 0;
        };
        if keep.value.is_some() {
            // GL: the kept version is in the data: the cut is at its own link.
            let next = keep.data_next.load(Acquire, guard);
            if next.is_null() {
                return 0;
            }
            // GC
            if !is_frozen(next)
                && keep
                    .data_next
                    .compare_exchange(next, null(), AcqRel, Acquire, guard)
                    .is_ok()
            {
                return self.sweep_data(next, guard);
            }
        }
        // A Delete, a Put with a record of its own, or a version that left the data: the cut
        // is where a walk finds the first data below it.
        let Some(below) = keep.start_ts.checked_sub(1) else {
            return 0;
        };
        loop {
            let place = self.find(self.data.load(Acquire, guard), below, guard);
            if place.cur.is_null() {
                return 0;
            }
            // GC
            if place
                .link
                .compare_exchange(place.cur, null(), AcqRel, Acquire, guard)
                .is_ok()
            {
                return self.sweep_data(place.cur, guard);
            }
        }
    }

    /// GF, GO: the versions behind a cut of the data. One that was deleted or replaced before
    /// is not counted.
    fn sweep_data<'g>(&self, mut cur: Shared<'g, Version>, guard: &'g Guard) -> usize {
        let mut removed = 0;
        // SAFETY: the cut detached them; each is released once, by this walk.
        while let Some(at) = unsafe { version(cur) } {
            let next = at.data_next.swap(frozen(null()), AcqRel, guard);
            removed += usize::from(!is_frozen(next));
            // SAFETY: as above.
            unsafe { release(cur, IN_DATA) };
            cur = thawed(next);
        }
        removed
    }
}

impl Drop for Chain {
    /// Frees every version the chain holds. With `&mut self` nobody else reaches them, so the
    /// links are read without a guard: the drop needs no thread ID.
    fn drop(&mut self) {
        let mut cur = self.records.load_mut();
        while !cur.is_null() {
            // SAFETY: a version of this chain, which no other thread reaches any more.
            let at = unsafe { &mut *cur };
            let next = at.record_next.load_mut().map_addr(|addr| addr & !FROZEN);
            let state = at.state.get_mut();
            *state &= !IN_RECORDS;
            if *state & IN_DATA == 0 {
                // SAFETY: as above, and it is in no other list.
                unsafe { drop_node(cur) };
            }
            cur = next;
        }
        let mut cur = self.data.load_mut();
        while !cur.is_null() {
            // SAFETY: as above.
            let next = unsafe { &mut *cur }
                .data_next
                .load_mut()
                .map_addr(|addr| addr & !FROZEN);
            // SAFETY: as above: the walk of the records left it to this one.
            unsafe { drop_node(cur) };
            cur = next;
        }
    }
}

/// What a test build keeps of the versions: how many are alive, how many a thread's walks
/// read, and a mark in a dropped one, which no walk may read. It hands every retired version
/// to the reclamation at once, checks that a version is claimed once, and lets a test hold a
/// thread at a named step of a walk.
#[cfg(test)]
pub(crate) mod probe {
    use super::{Chain, IN_DATA, IN_RECORDS, Version, is_frozen, version};
    use core::cell::Cell;
    use core::sync::atomic::AtomicIsize;
    use core::sync::atomic::Ordering::{Acquire, Relaxed};
    use kovan::Guard;
    use std::sync::OnceLock;

    /// `Version::state` of a version that was dropped.
    const FREED: u32 = 1 << 31;

    /// The versions made and not yet dropped, in the whole process.
    pub(crate) static ALIVE: AtomicIsize = AtomicIsize::new(0);

    std::thread_local! {
        /// The versions this thread's walks read.
        pub(crate) static READS: Cell<usize> = const { Cell::new(0) };
    }

    /// What a test does at a named step: `RH` once a walk has loaded the head of the records,
    /// `RN` before it loads a record's link, `DH` once `data_at` has loaded the head of the
    /// data, `DU` before the exchange that takes a version off the data.
    pub(crate) static STEP: OnceLock<fn(&'static str)> = OnceLock::new();

    pub(super) fn step(label: &'static str) {
        if let Some(at) = STEP.get() {
            at(label);
        }
    }

    pub(super) fn made() {
        ALIVE.fetch_add(1, Relaxed);
    }

    /// The batch a thread keeps would cover a walk that reaches a version after its retire:
    /// here every retired version goes to the reclamation at once.
    pub(super) fn retired() {
        kovan::flush();
    }

    /// A version becomes a record once: the link of one that was a record is frozen.
    pub(super) fn claimed(version: &Version, guard: &Guard) {
        let link = version.record_next.load(Acquire, guard);
        assert!(!is_frozen(link), "a version was claimed again");
    }

    /// The state, by a load that is not a step of a shuttle schedule: the test build runs
    /// the schedules of the other.
    fn state(version: &Version) -> u32 {
        #[cfg(feature = "shuttle")]
        // SAFETY: the load of a word, as `raw_load` asks.
        return unsafe { version.state.raw_load() };
        #[cfg(not(feature = "shuttle"))]
        version.state.load(Relaxed)
    }

    pub(super) fn read(version: &Version) {
        still(version);
        READS.with(|reads| reads.set(reads.get() + 1));
    }

    /// A walk looks at a version once more when it leaves it by a link or a jump: other
    /// threads ran since it came there.
    pub(super) fn still(version: &Version) {
        assert!(
            state(version) & FREED == 0,
            "a version was read after it was freed"
        );
    }

    /// The lists once every call has returned: a version that left the data is linked no
    /// more, and each version has the state of the lists it is in.
    // The tests of a shuttle build are outside the crate.
    #[allow(dead_code)]
    pub(crate) fn settled(chain: &Chain, guard: &Guard) {
        let mut cur = chain.data.load(Acquire, guard);
        // SAFETY: loaded from a link under `guard`.
        while let Some(at) = unsafe { version(cur) } {
            let next = at.data_next.load(Acquire, guard);
            assert!(!is_frozen(next), "a version that left the data is linked");
            assert!(
                state(at) & IN_DATA != 0,
                "a version in the data, not by its state"
            );
            cur = next;
        }
        let mut cur = chain.records.load(Acquire, guard);
        // SAFETY: as above.
        while let Some(at) = unsafe { version(cur) } {
            let next = at.record_next.load(Acquire, guard);
            assert!(!is_frozen(next), "a record behind a cut is linked");
            assert!(state(at) & IN_RECORDS != 0, "a record, not by its state");
            cur = next;
        }
    }

    impl Drop for Version {
        fn drop(&mut self) {
            let state = self.state.get_mut();
            assert!(*state & FREED == 0, "a version was freed twice");
            *state |= FREED;
            ALIVE.fetch_sub(1, Relaxed);
        }
    }
}

// Not under shuttle: its atomics work inside an execution of a shuttle test only.
#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;
    use core::mem::offset_of;

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_version_is_104_bytes_and_a_chain_one_line() {
        assert_eq!(size_of::<Version>(), 104);
        assert_eq!(offset_of!(Version, retired), 0);
        assert_eq!(offset_of!(Version, record_next), 40);
        assert_eq!(offset_of!(Version, jump), 48);
        assert_eq!(offset_of!(Version, jump_ts), 56);
        assert_eq!(offset_of!(Version, commit_ts), 64);
        assert_eq!(offset_of!(Version, state), 72);
        assert_eq!(offset_of!(Version, classes), 76);
        assert_eq!(offset_of!(Version, data_next), 80);
        assert_eq!(offset_of!(Version, value), 88);
        assert_eq!(offset_of!(Version, start_ts), 96);
        assert_eq!((size_of::<Chain>(), align_of::<Chain>()), (64, 64));
    }

    /// The versions a walk to the record at `ts` reads.
    fn reads_to(chain: &Chain, ts: u64, guard: &Guard) -> usize {
        let before = probe::READS.with(|reads| reads.get());
        let found = chain.latest_write(ts, guard).map(Version::commit_ts);
        assert_eq!(found, Some(ts));
        probe::READS.with(|reads| reads.get()) - before
    }

    #[test]
    fn a_walk_to_any_record_of_n_reads_at_most_three_lg_n_and_three() {
        let records = if cfg!(miri) { 64u64 } else { 2_000 };
        let chain = Chain::new();
        let guard = kovan::pin();
        for n in 1..=records {
            let record = WriteInfo {
                start_ts: n,
                kind: WriteKind::Delete,
            };
            chain.put_write(n, &record, &guard);
            let bound = (3.0 * (n as f64).log2() + 3.0) as usize;
            for ts in 1..=n {
                let reads = reads_to(&chain, ts, &guard);
                assert!(reads <= bound, "{reads} reads to {ts} of {n}");
            }
        }
        // The jumps are there: by links alone the walk to the oldest reads every record.
        let reads = reads_to(&chain, 1, &guard);
        assert!(reads < records as usize / 2, "{reads} reads to the oldest");
    }

    #[test]
    fn a_record_put_in_the_middle_is_found_and_has_no_jump() {
        let chain = Chain::new();
        let guard = kovan::pin();
        for ts in (2..=40).step_by(2) {
            let record = WriteInfo {
                start_ts: ts,
                kind: WriteKind::Delete,
            };
            chain.put_write(ts, &record, &guard);
        }
        let record = WriteInfo {
            start_ts: 21,
            kind: WriteKind::Rollback,
        };
        chain.put_write(21, &record, &guard);
        let middle = chain.latest_write(21, &guard).expect("the record at 21");
        assert_eq!(middle.record().0, 21);
        assert_eq!(middle.kind(), WriteKind::Rollback);
        assert!(middle.jump.load(Relaxed).is_null());
        // Every other record is still found, the ones below it too.
        for ts in (2..=40).step_by(2) {
            assert_eq!(
                chain.latest_write(ts, &guard).map(Version::commit_ts),
                Some(ts)
            );
        }
        assert_eq!(
            chain.latest_commit(21, &guard).map(Version::commit_ts),
            Some(20)
        );
        probe::settled(&chain, &guard);
    }
}
