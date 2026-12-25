#!/usr/bin/env python3
"""instrument.py <kovan-queue crate> <copy> [defect]: a private copy of the kovan-queue crate
that records a trace event at each operation the models under autospec/kovan-queue/spec have
an action for. With a defect named (DEFECTS below), the copy also carries that seeded defect:
a negative control, whose traces the validation has to refuse.

The crate in the repository is not changed. Every hook is one text replacement below, named
by the event it records; a replacement whose text is not found exactly as often as expected
stops the script, so a change of the code under test cannot go unnoticed.

Beside the hooks the copy differs from the crate in three ways, all needed by the harness:
constructors that start a queue at a given position or segment id (autospec_at); a segment
size of 2 when it is built with AUTOSPEC_SMALL set; and a segment that kovan frees keeps its
memory, so that a pointer names one segment for the whole run.
"""
import shutil, sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
if dst.exists():
    shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target", "tests", "benches"))
here = Path(__file__).resolve().parent
shutil.copy(here / "autospec.rs", dst / "src" / "autospec.rs")

def t0(event):
    return f'let autospec_t0 = crate::autospec::start("{event}");'
T1 = "let autospec_t1 = crate::autospec::now();"
files = {}

def sub(name, event, old, new, times=1):
    path = dst / name
    s = files.setdefault(name, path.read_text())
    n = s.count(old)
    if n != times:
        sys.exit(f"instrument.py: {name}: {event}: found {n} times, expected {times}:\n{old}")
    files[name] = s.replace(old, new)

def ev(event, fields="", args=""):
    """The call that records an event, its interval read before."""
    fmt = 'format_args!("%s"%s)' % (fields.replace('"', '\\"'), (", " + args) if args else "")
    return f'crate::autospec::emit("{event}", autospec_t0, autospec_t1, {fmt});'

def op(event, fields="", args=""):
    fmt = 'format_args!("%s"%s)' % (fields.replace('"', '\\"'), (", " + args) if args else "")
    return f'crate::autospec::op("{event}", {fmt});'

def around(stmt, event, fields="", args=""):
    """A statement with its interval and its event."""
    return f"{t0(event)}\n{stmt}\n{T1}\n{ev(event, fields, args)}"

def value(expr, event, fields="", args="", name="autospec_v"):
    """An expression, evaluated once, with its interval and its event; args may name it."""
    return f"{{ {t0(event)} let {name} = {expr}; {T1} {ev(event, fields, args)} {name} }}"

NUM = "unsafe { crate::autospec::number(%s) }"

# ---------------------------------------------------------------- lib.rs, Cargo.toml
sub("src/lib.rs", "module", "pub mod array_queue;\n", "pub mod autospec;\npub mod array_queue;\n")
bench = '\n[[bench]]\nname = "seg_queue"\nharness = false\n'
sub("Cargo.toml", "no bench", bench, "\n")

# ---------------------------------------------------------------- array_queue.rs
A = "src/array_queue.rs"
LOW = "%s & 0xffff"      # positions are recorded modulo 2^16 (Trace_array.cfg: Mod)
sub(A, "autospec_at", "    /// The head/tail value that starts the lap after the one containing\n",
    "    /// Harness: a queue whose positions start at `start`, a multiple of two capacities.\n"
    "    pub fn autospec_at(cap: usize, start: usize) -> ArrayQueue<T> {\n"
    "        let mut q = Self::new(cap);\n"
    "        for (i, slot) in q.buffer.iter_mut().enumerate() {\n"
    "            slot.stamp = AtomicUsize::new(start.wrapping_add(i));\n"
    "        }\n"
    "        q.head = CacheAligned::new(AtomicUsize::new(start));\n"
    "        q.tail = CacheAligned::new(AtomicUsize::new(start));\n"
    "        q\n    }\n\n"
    "    /// The head/tail value that starts the lap after the one containing\n")
sub(A, "PushStart, PushLoadTail",
    "        let backoff = crossbeam_utils::Backoff::new();\n        let mut tail = self.tail.load(Ordering::Relaxed);\n",
    op("PushStart", ',"v":{}', NUM % "&value") + "\n"
    "        let backoff = crossbeam_utils::Backoff::new();\n" +
    around("let mut tail = self.tail.load(Ordering::Relaxed);", "PushLoadTail", ',"pos":{}', LOW % "tail") + "\n")
sub(A, "PushLoadTail (loop)", "            tail = self.tail.load(Ordering::Relaxed);\n",
    around("tail = self.tail.load(Ordering::Relaxed);", "PushLoadTail", ',"pos":{}', LOW % "tail") + "\n")
STAMP = "            let stamp = slot.stamp.load(Ordering::Acquire);\n\n"
for who, test in (("Push", "            if tail == stamp {\n"), ("Pop", "            if head + 1 == stamp {\n")):
    sub(A, f"{who}LoadStamp", STAMP + test,
        around("let stamp = slot.stamp.load(Ordering::Acquire);", f"{who}LoadStamp", ',"stamp":{}', LOW % "stamp") + "\n" + test)
sub(A, "PushCas, PushValue, PushStamp",
    "                if self\n                    .tail\n"
    "                    .compare_exchange_weak(tail, next, Ordering::SeqCst, Ordering::Relaxed)\n"
    "                    .is_ok()\n                {\n"
    "                    unsafe {\n                        slot.value.get().write(MaybeUninit::new(value));\n                    }\n"
    "                    slot.stamp.store(tail + 1, Ordering::Release);\n",
    "if " + value("self.tail.compare_exchange_weak(tail, next, Ordering::SeqCst, Ordering::Relaxed).is_ok()",
                  "PushCas", ',"ok":{},"to":{}', "autospec_v, " + LOW % "next") + " {\n" +
    "let autospec_n = " + NUM % "&value" + ";\n" +
    around("unsafe { slot.value.get().write(MaybeUninit::new(value)); }", "PushValue", ',"v":{}', "autospec_n") + "\n" +
    around("slot.stamp.store(tail + 1, Ordering::Release);", "PushStamp", ',"stamp":{}', LOW % "(tail + 1)") + "\n")
sub(A, "PushLoadHead", "                let head = self.head.load(Ordering::Relaxed);\n",
    around("let head = self.head.load(Ordering::Relaxed);", "PushLoadHead", ',"pos":{}', LOW % "head") + "\n")
sub(A, "PopStart, PopLoadHead",
    "        let backoff = crossbeam_utils::Backoff::new();\n        let mut head = self.head.load(Ordering::Relaxed);\n",
    op("PopStart") + "\n        let backoff = crossbeam_utils::Backoff::new();\n" +
    around("let mut head = self.head.load(Ordering::Relaxed);", "PopLoadHead", ',"pos":{}', LOW % "head") + "\n")
sub(A, "PopLoadHead (loop)", "            head = self.head.load(Ordering::Relaxed);\n",
    around("head = self.head.load(Ordering::Relaxed);", "PopLoadHead", ',"pos":{}', LOW % "head") + "\n")
sub(A, "PopCas, PopValue, PopStamp",
    "                if self\n                    .head\n"
    "                    .compare_exchange_weak(head, next, Ordering::SeqCst, Ordering::Relaxed)\n"
    "                    .is_ok()\n                {\n"
    "                    let value = unsafe { slot.value.get().read().assume_init() };\n"
    "                    // Free the slot for the push one lap ahead, whose tail\n"
    "                    // will equal exactly `head + one_lap`.\n"
    "                    slot.stamp\n                        .store(head.wrapping_add(self.one_lap), Ordering::Release);\n",
    "if " + value("self.head.compare_exchange_weak(head, next, Ordering::SeqCst, Ordering::Relaxed).is_ok()",
                  "PopCas", ',"ok":{},"to":{}', "autospec_v, " + LOW % "next") + " {\n" +
    around("let value: T = unsafe { slot.value.get().read().assume_init() };", "PopValue", ',"v":{}', NUM % "&value") + "\n" +
    around("slot.stamp.store(head.wrapping_add(self.one_lap), Ordering::Release);", "PopStamp", ',"stamp":{}',
           LOW % "head.wrapping_add(self.one_lap)") + "\n")
sub(A, "PopLoadTail", "                let tail = self.tail.load(Ordering::Relaxed);\n",
    around("let tail = self.tail.load(Ordering::Relaxed);", "PopLoadTail", ',"pos":{}', LOW % "tail") + "\n")
TWO = ("        let head = self.head.load(Ordering::SeqCst);\n        let tail = self.tail.load(Ordering::SeqCst);\n")
for fn, name in (("is_empty", "IsEmpty"), ("is_full", "IsFull")):
    sub(A, name, f"    pub fn {fn}(&self) -> bool {{\n" + TWO,
        f"    pub fn {fn}(&self) -> bool {{\n" + op(f"{name}Start") + "\n" +
        around("let head = self.head.load(Ordering::SeqCst);", f"{name}First", ',"pos":{}', LOW % "head") + "\n" +
        around("let tail = self.tail.load(Ordering::SeqCst);", f"{name}Second", ',"pos":{}', LOW % "tail") + "\n")

# ---------------------------------------------------------------- seg_queue.rs
S = "src/seg_queue.rs"
W = "crate::autospec::Word(%s)"
sub(S, "segment size", "const SEGMENT_SIZE: usize = 32;",
    "const SEGMENT_SIZE: usize = match option_env!(\"AUTOSPEC_SMALL\") {\n    Some(_) => 2,\n    None => 32,\n};\n"
    "/// Harness: the cells of a segment.\npub const AUTOSPEC_CELLS: usize = SEGMENT_SIZE;")
# A segment carries its number in its header, which `dealloc` can reach.
sub(S, "segment number", "    free: unsafe fn(*mut Header),\n}", "    free: unsafe fn(*mut Header),\n    autospec_no: u32,\n}")
sub(S, "segment number", "                free: free_segment::<T>,\n            });",
    "                free: free_segment::<T>,\n                autospec_no: crate::autospec::new_segment(),\n            });")
sub(S, "Free", "        unsafe { ((*node).free)(node) }\n    }\n}\n",
    "        " + op("Free", ',"seg":{}', "unsafe { (*node).autospec_no }") + "\n"
    "        // Harness: the memory stays, so that a pointer names one segment for the whole run.\n"
    "        let _ = unsafe { (*node).free };\n    }\n}\n\n"
    "/// Harness: the number of the segment a pointer names, 0 for null.\n"
    "fn no<T>(p: *const Segment<T>) -> u32 {\n"
    "    if p.is_null() { 0 } else { unsafe { (*p).header.autospec_no } }\n}\n")
sub(S, "autospec_at", "    /// Pushes an element into the queue.\n    pub fn push(",
    "    /// Harness: a queue whose first segment has the id `id`, and whose first `taken` cells\n"
    "    /// were pushed to and popped.\n"
    "    pub fn autospec_at(id: u64, taken: usize) -> SegQueue<T> {\n"
    "        let segment = Segment::alloc(id & ID_MASK);\n"
    "        for cell in unsafe { &(&(*segment).cells)[..taken] } {\n"
    "            cell.state.store(TAKEN, Relaxed);\n        }\n"
    "        let end = || End {\n            word: AtomicU64::new(word(id, taken as u64)),\n            seg: Atomic::new(segment),\n        };\n"
    "        SegQueue { head: CacheAligned::new(end()), tail: CacheAligned::new(end()), _values: PhantomData }\n    }\n\n"
    "    /// Pushes an element into the queue.\n    pub fn push(")
sub(S, "PushStart", "    pub fn push(&self, value: T) {\n        let guard = pin();\n",
    "    pub fn push(&self, value: T) {\n        " + op("PushStart", ',"v":{}', NUM % "&value") + "\n        let guard = pin();\n")
sub(S, "PushLoadTail, PushClaim",
    "            let tail = self.tail.seg.load(SeqCst, &guard);\n            let w = self.tail.word.fetch_add(1, SeqCst);\n",
    around("let tail = self.tail.seg.load(SeqCst, &guard);", "PushLoadTail", ',"seg":{}', "no(tail.as_raw())") + "\n" +
    around("let w = self.tail.word.fetch_add(1, SeqCst);", "PushClaim", ",{}", W % "w") + "\n")
sub(S, "PushWrite, PushLand",
    "                unsafe { cell.value.get().write(MaybeUninit::new(value)) };\n                if cell\n                    .state\n"
    "                    .compare_exchange(EMPTY, FULL, SeqCst, SeqCst)\n                    .is_ok()\n                {\n",
    "let autospec_n = " + NUM % "&value" + ";\n" +
    around("unsafe { cell.value.get().write(MaybeUninit::new(value)) };", "PushWrite", ',"seg":{},"i":{},"v":{}',
           "no(seg), i, autospec_n") + "\nif " +
    value("cell.state.compare_exchange(EMPTY, FULL, SeqCst, SeqCst).is_ok()", "PushLand", ',"ok":{}', "autospec_v") + " {\n")
sub(S, "PushLoadNext (a successor)",
    "            let mut next = seg.next.load(SeqCst, &guard);\n            if next.is_null() {\n",
    f"{t0('PushLoadNext')}\nlet mut next = seg.next.load(SeqCst, &guard);\n{T1}\n"
    "if !next.is_null() {\n" + ev("PushLoadNext", ',"seg":{},"next":{},"spare":0', "no(seg), no(next.as_raw())") + "\n}\n"
    "            if next.is_null() {\n")
sub(S, "PushLoadNext (none), PushLink",
    "                match seg.next.compare_exchange(null, new, SeqCst, SeqCst, &guard) {\n",
    ev("PushLoadNext", ',"seg":{},"next":0,"spare":{},"to":{},"v":{}',
       "no(seg), no(spare), unsafe { (*spare).id } & 0xffff, " + NUM % "(*spare).cells[0].value.get()") + "\n"
    f"{t0('PushLink')}\nlet autospec_r = seg.next.compare_exchange(null, new, SeqCst, SeqCst, &guard);\n{T1}\n" +
    ev("PushLink", ',"ok":{},"found":{}', "autospec_r.is_ok(), autospec_r.as_ref().map_or_else(|f| no(f.as_raw()), |_| 0)") + "\n"
    "                match autospec_r {\n")
sub(S, "AdvancePointer",
    "            let _ = self\n                .tail\n                .seg\n"
    "                .compare_exchange(tail, next, SeqCst, SeqCst, guard);\n        } else {\n",
    "let _ = " + value("self.tail.seg.compare_exchange(tail, next, SeqCst, SeqCst, guard).is_ok()", "AdvancePointer",
                       ',"ok":{}', "autospec_v") + ";\n        } else {\n")
for end, name, index in (("tail", "AdvanceWord", "1"), ("head", "DrainWord", "0")):
    done = {"tail": "return", "head": "break"}[end]
    sub(S, f"{name}Load, {name}Cas",
        f"        let mut w = self.{end}.word.load(SeqCst);\n        while id_of(w) == s {{\n            match self\n                .{end}\n"
        f"                .word\n                .compare_exchange(w, word(next_id(s), {index}), SeqCst, SeqCst)\n            {{\n"
        f"                Ok(_) => {done},\n",
        around(f"let mut w = self.{end}.word.load(SeqCst);", f"{name}Load", ",{}", W % "w") + "\n        while id_of(w) == s {\n"
        f"            let autospec_n = word(next_id(s), {index});\n            match " +
        value(f"self.{end}.word.compare_exchange(w, autospec_n, SeqCst, SeqCst)", f"{name}Cas",
              ',"ok":{},{},"to":{{{}}}', "autospec_v.is_ok(), " + W % "match autospec_v { Ok(x) | Err(x) => x }" + ", " + W % "autospec_n") +
        f" {{\n                Ok(_) => {done},\n")
sub(S, "CatchTailLoad", "            let tail = self.tail.seg.load(SeqCst, guard);\n",
    around("let tail = self.tail.seg.load(SeqCst, guard);", "CatchTailLoad", ',"seg":{}', "no(tail.as_raw())") + "\n")
sub(S, "CatchTailWord", "            if !behind(t.id, id_of(self.tail.word.load(SeqCst))) {\n",
    "            if !behind(t.id, id_of(" + value("self.tail.word.load(SeqCst)", "CatchTailWord", ",{}", W % "autospec_v") + ")) {\n")
sub(S, "CatchTailNext", "            let next = t.next.load(SeqCst, guard);\n",
    around("let next = t.next.load(SeqCst, guard);", "CatchTailNext", ',"next":{}', "no(next.as_raw())") + "\n")
sub(S, "CatchTailCas",
    "            let _ = self\n                .tail\n                .seg\n"
    "                .compare_exchange(tail, next, SeqCst, SeqCst, guard);\n        }\n    }\n",
    "let _ = " + value("self.tail.seg.compare_exchange(tail, next, SeqCst, SeqCst, guard).is_ok()", "CatchTailCas",
                       ',"ok":{}', "autospec_v") + ";\n        }\n    }\n")
sub(S, "LocateNext", "            let next = s.next.load(SeqCst, guard);\n",
    around("let next = s.next.load(SeqCst, guard);", "LocateNext", ',"seg":{},"next":{}', "no(s), no(next.as_raw())") + "\n")
sub(S, "LocateHead",
    "            let head = self.head.seg.load(SeqCst, guard);\n            // SAFETY: loaded from the head end, reachable at the load.\n",
    around("let head = self.head.seg.load(SeqCst, guard);", "LocateHead", ',"seg":{}', "no(head.as_raw())") + "\n")
sub(S, "ViewHead, ViewTail",
    "        let hw = self.head.word.load(SeqCst);\n        let tw = self.tail.word.load(SeqCst);\n",
    around("let hw = self.head.word.load(SeqCst);", "ViewHead", ",{}", W % "hw") + "\n" +
    around("let tw = self.tail.word.load(SeqCst);", "ViewTail", ",{}", W % "tw") + "\n")
sub(S, "DrainLoadNext", "        let next = seg.next.load(SeqCst, guard);\n",
    around("let next = seg.next.load(SeqCst, guard);", "DrainLoadNext", ',"seg":{},"next":{}', "no(seg), no(next.as_raw())") + "\n")
sub(S, "CatchHeadLoad",
    "            let head = self.head.seg.load(SeqCst, guard);\n            // SAFETY: never null, kept allocated by the guard.\n",
    around("let head = self.head.seg.load(SeqCst, guard);", "CatchHeadLoad", ',"seg":{}', "no(head.as_raw())") + "\n")
sub(S, "CatchHeadWord", "            if h.id == id_of(self.head.word.load(SeqCst)) {\n",
    "            if h.id == id_of(" + value("self.head.word.load(SeqCst)", "CatchHeadWord", ",{}", W % "autospec_v") + ") {\n")
sub(S, "CatchHeadNext", "            let next = h.next.load(SeqCst, guard);\n",
    around("let next = h.next.load(SeqCst, guard);", "CatchHeadNext", ',"next":{}', "no(next.as_raw())") + "\n")
sub(S, "CatchHeadTail, CatchHeadTailCas",
    "            if self.tail.seg.load(SeqCst, guard) == head {\n                let _ = self\n                    .tail\n                    .seg\n"
    "                    .compare_exchange(head, next, SeqCst, SeqCst, guard);\n",
    "            if " + value("self.tail.seg.load(SeqCst, guard)", "CatchHeadTail", ',"seg":{}', "no(autospec_v.as_raw())") + " == head {\n"
    "let _ = " + value("self.tail.seg.compare_exchange(head, next, SeqCst, SeqCst, guard).is_ok()", "CatchHeadTailCas",
                       ',"ok":{}', "autospec_v") + ";\n")
sub(S, "CatchHeadCas",
    "            if self\n                .head\n                .seg\n                .compare_exchange(head, next, SeqCst, SeqCst, guard)\n"
    "                .is_ok()\n            {\n",
    "            if " + value("self.head.seg.compare_exchange(head, next, SeqCst, SeqCst, guard).is_ok()", "CatchHeadCas",
                          ',"ok":{}', "autospec_v") + " {\n")
sub(S, "PopStart", "    pub fn pop(&self) -> Option<T> {\n", "    pub fn pop(&self) -> Option<T> {\n" + op("PopStart") + "\n")
sub(S, "TryPopStart", "    pub fn try_pop(&self) -> Result<T, TryPopError> {\n",
    "    pub fn try_pop(&self) -> Result<T, TryPopError> {\n" + op("TryPopStart") + "\n")
sub(S, "PopLoadHead", "            let head = self.head.seg.load(SeqCst, &guard);\n            let (hw, view) = self.view();\n",
    around("let head = self.head.seg.load(SeqCst, &guard);", "PopLoadHead", ',"seg":{}', "no(head.as_raw())") +
    "\n            let (hw, view) = self.view();\n", times=2)
sub(S, "PopClaim (pop)",
    "                    if self\n                        .head\n                        .word\n"
    "                        .compare_exchange(hw, hw + 1, SeqCst, SeqCst)\n                        .is_ok()\n",
    "                    if " + value("self.head.word.compare_exchange(hw, hw + 1, SeqCst, SeqCst).is_ok()", "PopClaim",
                                  ',"ok":{}', "autospec_v") + "\n")
sub(S, "PopClaim (try_pop)",
    "                        FULL if self\n                            .head\n                            .word\n"
    "                            .compare_exchange(hw, hw + 1, SeqCst, SeqCst)\n                            .is_ok() =>\n",
    "                        FULL if " + value("self.head.word.compare_exchange(hw, hw + 1, SeqCst, SeqCst).is_ok()", "PopClaim",
                                           ',"ok":{}', "autospec_v") + " =>\n")
sub(S, "TryPopState", "                    match cell.state.load(SeqCst) {\n",
    "                    match " + value("cell.state.load(SeqCst)", "TryPopState", ',"state":{}', "autospec_v") + " {\n")
sub(S, "PopTake", "    if cell.state.swap(TAKEN, SeqCst) == FULL {\n",
    "    if " + value("cell.state.swap(TAKEN, SeqCst)", "PopTake", ',"state":{},"v":{}',
                  "autospec_v, if autospec_v == FULL { " + NUM % "cell.value.get()" + " } else { 0 }") + " == FULL {\n")
sub(S, "LenStart, LenFront, LenBack",
    "        let front = position(self.head.word.load(SeqCst));\n        let back = position(self.tail.word.load(SeqCst));\n",
    op("LenStart") + "\n        let front = position(" + value("self.head.word.load(SeqCst)", "LenFront", ",{}", W % "autospec_v") + ");\n"
    "        let back = position(" + value("self.tail.word.load(SeqCst)", "LenBack", ",{}", W % "autospec_v") + ");\n")
sub(S, "IsEmptyStart", "    pub fn is_empty(&self) -> bool {\n", "    pub fn is_empty(&self) -> bool {\n" + op("IsEmptyStart") + "\n")
sub(S, "IsEmptyLoadHead", "            let head = self.head.seg.load(SeqCst, &guard);\n            if self.drained(head, hw, &guard) {\n",
    around("let head = self.head.seg.load(SeqCst, &guard);", "IsEmptyLoadHead", ',"seg":{}', "no(head.as_raw())") +
    "\n            if self.drained(head, hw, &guard) {\n")
sub(S, "DropQueue", "        let mut seg = self.head.seg.load(SeqCst, &guard).as_raw();\n        while !seg.is_null() {\n",
    t0("DropQueue") + "\nlet (mut autospec_values, mut autospec_segments) = (0, 0);\n"
    "        let mut seg = self.head.seg.load(SeqCst, &guard).as_raw();\n        while !seg.is_null() {\n            autospec_segments += 1;\n")
sub(S, "DropQueue (values)", "                    unsafe { ptr::drop_in_place((*cell.value.get()).as_mut_ptr()) };\n",
    "                    unsafe { ptr::drop_in_place((*cell.value.get()).as_mut_ptr()) };\n                    autospec_values += 1;\n")
sub(S, "DropQueue (end)", "            seg = next;\n        }\n    }\n}\n",
    "            seg = next;\n        }\n" + T1 + "\n" +
    ev("DropQueue", ',"values":{},"segments":{}', "autospec_values, autospec_segments") + "\n    }\n}\n")

# ---------------------------------------------------------------- disruptor.rs
D = "src/disruptor.rs"
sub(D, "Claim (one producer)", "        let next = self.next_sequence.get() + 1;\n        self.next_sequence.set(next);\n",
    around("let next = self.next_sequence.get() + 1;\nself.next_sequence.set(next);", "Claim", ',"seq":{}', "next") + "\n")
sub(D, "Claim (many)", "        let current = self.claim_sequence.fetch_add(1, Ordering::SeqCst);\n",
    around("let current = self.claim_sequence.fetch_add(1, Ordering::SeqCst);", "Claim", ',"seq":{}', "current + 1") + "\n")
sub(D, "LoadList", "        let gating_guard = self.gating_sequences.load();\n",
    around("let gating_guard = self.gating_sequences.load();", "LoadList", ',"n":{}', "gating_guard.len()") + "\n", times=2)
sub(D, "Gate", "            |seqs: &[Arc<Sequence>]| seqs.iter().map(|s| s.get()).min().unwrap_or(i64::MAX);\n",
    "            |seqs: &[Arc<Sequence>]| seqs.iter().enumerate().map(|(autospec_k, s)| " +
    value("s.get()", "Gate", ',"k":{},"seq":{}', "autospec_k + 1, autospec_v") + ").min().unwrap_or(i64::MAX);\n", times=2)
sub(D, "Publish (one producer)", "        self.cursor.set(sequence);\n",
    around("self.cursor.set(sequence);", "Publish", ',"seq":{}', "sequence") + "\n")
sub(D, "Publish (many)", "        self.available_buffer[index].store(sequence, Ordering::Release);\n",
    around("self.available_buffer[index].store(sequence, Ordering::Release);", "Publish", ',"seq":{}', "sequence") + "\n")
sub(D, "BarrierCheck", "        self.available_buffer[index].load(Ordering::Acquire) == sequence\n",
    "        (" + value("self.available_buffer[index].load(Ordering::Acquire)", "BarrierCheck", ',"seq":{},"found":{}',
                     "sequence, autospec_v") + ") == sequence\n")
sub(D, "AfterAlert", "    let available = dependent.get_cursor();\n",
    around("let available = dependent.get_cursor();", "AfterAlert", ',"seq":{}', "available") + "\n")
SPIN = ("            if barrier.is_alerted() {\n                return after_alert(sequence, dependent);\n            }\n"
        "            available_sequence = dependent.get_cursor();\n            if available_sequence >= sequence {\n")
sub(D, "SpinAlert, SpinCursor", SPIN,
    "            if " + value("barrier.is_alerted()", "SpinAlert", ',"alerted":{}', "autospec_v") + " {\n"
    "                return after_alert(sequence, dependent);\n            }\n" +
    around("available_sequence = dependent.get_cursor();", "SpinCursor", ',"seq":{}', "available_sequence") +
    "\n            if available_sequence >= sequence {\n", times=2)
sub(D, "BlockFirst", "        let mut available_sequence = dependent.get_cursor();\n",
    around("let mut available_sequence = dependent.get_cursor();", "BlockFirst", ',"seq":{}', "available_sequence") + "\n")
sub(D, "BlockLock", "            let mut guard = self.mutex.lock().unwrap();\n",
    around("let mut guard = self.mutex.lock().unwrap();", "BlockLock") + "\n")
sub(D, "BlockCondition, BlockAlert, BlockSleep, BlockRelock",
    "            while dependent.get_cursor() < sequence {\n                if barrier.is_alerted() {\n"
    "                    return after_alert(sequence, dependent);\n                }\n"
    "                guard = self.condvar.wait(guard).unwrap();\n",
    "            while " + value("dependent.get_cursor()", "BlockCondition", ',"seq":{}', "autospec_v") + " < sequence {\n"
    "                if " + value("barrier.is_alerted()", "BlockAlert", ',"alerted":{}', "autospec_v") + " {\n"
    "                    let autospec_r = after_alert(sequence, dependent);\n" + around("drop(guard);", "BlockUnlock") + "\n"
    "                    return autospec_r;\n                }\n"
    f"{t0('BlockSleep')}\nguard = self.condvar.wait(guard).unwrap();\n{T1}\n" + ev("BlockSleep") + "\n" + ev("BlockRelock") + "\n")
sub(D, "BlockLast, BlockUnlock",
    "            available_sequence = dependent.get_cursor();\n        }\n\n        while available_sequence < sequence {\n",
    around("available_sequence = dependent.get_cursor();", "BlockLast", ',"seq":{}', "available_sequence") + "\n" +
    around("drop(guard);", "BlockUnlock") + "\n        }\n\n        while available_sequence < sequence {\n"
    "            crate::autospec::unmodeled(\"the loop after the blocking wait\");\n")
sub(D, "SignalLock, SignalNotify, SignalUnlock",
    "        let _guard = self.mutex.lock().unwrap();\n        self.condvar.notify_all();\n",
    around("let guard = self.mutex.lock().unwrap();", "SignalLock") + "\n" +
    around("self.condvar.notify_all();", "SignalNotify") + "\n" + around("drop(guard);", "SignalUnlock") + "\n")
sub(D, "CloseAlert", "        self.alerted.store(true, Ordering::Release);\n",
    around("self.alerted.store(true, Ordering::Release);", "CloseAlert", ',"k":{}', "crate::autospec::index()") + "\n")
sub(D, "PublishStart", "        let sequence = self.ring_buffer.next();\n",
    "        " + op("PublishStart") + "\n        let sequence = self.ring_buffer.next();\n")
sub(D, "Write", "        update(event);\n",
    around("update(&mut *event);", "Write", ',"seq":{},"v":{}', "sequence, " + NUM % "&*event") + "\n")
sub(D, "CloseStart", "        for barrier in &self.barriers {\n            barrier.alert();\n",
    "        // Harness: the producer's drop is a thread of its own in the model.\n"
    "        crate::autospec::thread(\"m\");\n        " + op("CloseStart") + "\n"
    "        for (autospec_k, barrier) in self.barriers.iter().enumerate() {\n"
    "            crate::autospec::set_index(autospec_k + 1);\n            barrier.alert();\n")
sub(D, "CloseJoin", "        for handle in &mut self.join_handles {\n            if let Some(h) = handle.take() {\n                let _ = h.join();\n",
    "        for (autospec_k, handle) in self.join_handles.iter_mut().enumerate() {\n            if let Some(h) = handle.take() {\n" +
    around("let _ = h.join();", "CloseJoin", ',"k":{}', "autospec_k + 1") + "\n")
sub(D, "Handle",
    "                        self.handler.on_event(\n                            event,\n                            next_sequence as u64,\n"
    "                            next_sequence == available_sequence,\n                        );\n",
    around("let autospec_n = " + NUM % "event" + ";\nself.handler.on_event(event, next_sequence as u64, next_sequence == available_sequence);",
           "Handle", ',"seq":{},"v":{},"last":{}', "next_sequence, autospec_n, next_sequence == available_sequence") + "\n")
sub(D, "StoreSequence", "                    self.sequence.set(available_sequence);\n",
    around("self.sequence.set(available_sequence);", "StoreSequence", ',"seq":{}', "available_sequence") + "\n")
sub(D, "RunAlerted", "                    if self.barrier.is_alerted() {\n",
    "                    if " + value("self.barrier.is_alerted()", "RunAlerted", ',"alerted":{}', "autospec_v") + " {\n")
sub(D, "the consumers' names",
    "            join_handles.push(Some(thread::spawn(move || {\n                p.run();\n",
    "            let autospec_k = join_handles.len() + 1;\n"
    "            join_handles.push(Some(thread::spawn(move || {\n                crate::autospec::thread(&format!(\"c{autospec_k}\"));\n                p.run();\n")

# ---------------------------------------------------------------- seeded defects
# PAUSE: long enough for another thread to come by while the state is wrong.
def defect(name, old, new, times=1):
    pause = "std::thread::sleep(std::time::Duration::from_micros(100))"
    return lambda: sub(name, "seeded defect", old, new.replace("PAUSE", pause), times)

STAMP = "slot.stamp.store(head.wrapping_add(self.one_lap), Ordering::Release);"
DEFECTS = {
    # One lap is the capacity, not twice the capacity: the scheme before the stamps were fixed.
    "array_lap": defect(A, "            one_lap: capacity * 2,\n", "            one_lap: capacity,\n"),
    # The slot's stamp is stored before its value is moved out. The trace still says that it was
    # stored after: only what the other threads see gives it away.
    "array_free_first": lambda: [part() for part in (
        defect(A, STAMP, ""),
        defect(A, "let value: T = unsafe { slot.value.get().read().assume_init() };\n",
            "let value: T = unsafe { " + STAMP + " PAUSE; slot.value.get().read().assume_init() };\n"))],
    # The tail word moves to the first cell of the next segment, which holds a value.
    "seg_word_zero": defect(S, "let autospec_n = word(next_id(s), 1);", "let autospec_n = word(next_id(s), 0);"),
    # A pop passes an empty cell without taking it out of play.
    "seg_no_swap": defect(S, "let autospec_v = cell.state.swap(TAKEN, SeqCst);",
        "let autospec_v = cell.state.load(SeqCst); if autospec_v == FULL { cell.state.store(TAKEN, SeqCst); }"),
    # The head pointer moves off a segment without a look at the tail pointer.
    "seg_no_tail_help": defect(S, " == head {\nlet _ = ", " == head && false {\nlet _ = "),
    # A claim waits for the consumers one sequence too late.
    "disruptor_gate_late": defect(D, "        while wrap_point > min_gating_sequence {\n", "        while wrap_point > min_gating_sequence + 1 {\n", 2),
    # A consumer stores its sequence before it handles the batch.
    "disruptor_seq_first": defect(D, "                    while next_sequence <= available_sequence {\n",
        "                    self.sequence.set(available_sequence); PAUSE;\n                    while next_sequence <= available_sequence {\n"),
    # The barrier takes a claimed slot for a published one.
    "disruptor_unchecked": defect(D, "            if !self.is_published(sequence) {\n", "            if !self.is_published(sequence) && false {\n"),
}
if len(sys.argv) > 3:
    if sys.argv[3] not in DEFECTS:
        sys.exit(f"instrument.py: no such defect: {sys.argv[3]}; one of {', '.join(DEFECTS)}")
    DEFECTS[sys.argv[3]]()

for name, s in files.items():
    (dst / name).write_text(s)
print(f"instrumented {dst}" + (f" with the defect {sys.argv[3]}" if len(sys.argv) > 3 else ""))
