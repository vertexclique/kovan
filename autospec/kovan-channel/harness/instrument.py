#!/usr/bin/env python3
"""instrument.py <kovan-channel crate> <copy> [defect]: a private copy of the kovan-channel
crate (`instrument.py --defects` prints the names of the defects, each with the scenario that
shows it) that records a trace event at each operation the model of
autospec/kovan-channel/spec has an action for. With a defect named (DEFECTS below), the copy
also carries that planted defect: a negative control, whose traces the validation has to
refuse.

The crate in the repository is not changed. Every hook is one text replacement below, named
by the event it records; a replacement whose text is not found as often as expected (once,
if nothing else is said) stops the script, so a change of the code under test cannot go
unnoticed.
"""
import shutil, sys
from pathlib import Path

if sys.argv[1:] == ["--defects"]:
    # The scenario of each defect is read from the text of DEFECTS below.
    import re
    for name, scenario in re.findall(r'^    "(\w+)": \("(\w+)", \[', Path(__file__).read_text(), re.M):
        print(name, scenario)
    sys.exit()

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
if dst.exists():
    shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
here = Path(__file__).resolve().parent
shutil.copy(here / "autospec.rs", dst / "src" / "autospec.rs")

files = {}

def sub(name, event, old, new, times=1):
    if name not in files:
        files[name] = (dst / "src" / name).read_text()
    n = files[name].count(old)
    if n != times:
        sys.exit(f"instrument.py: {name}: {event}: found {n} times, expected {times}:\n{old}")
    files[name] = files[name].replace(old, new)

def step(event, expr, fields="", args="", on="true", r="r"):
    """An expression with the value of `expr` that records `event`. `fields` is a format
    string of `args`, which read the result as `r`."""
    if not fields:
        r, show = "_", "String::new()"
    else:
        show = 'format!("%s"%s)' % (fields.replace('"', '\\"'), ", " + args if args else "")
    return f'crate::autospec::step({on}, "{event}", || {expr}, |{r}| {show})'

# ---------------------------------------------------------------- lib.rs
sub("lib.rs", "module", "mod waitlist;\n", "mod waitlist;\n#[doc(hidden)]\npub mod autospec;\n")

# ---------------------------------------------------------------- signal.rs
S = "signal.rs"
sub(S, "names", "pub trait Notifier: Send + Sync {\n",
    "pub trait Notifier: Send + Sync {\n"
    "    #[doc(hidden)]\n    fn autospec_id(&self) -> crate::autospec::Sig {\n"
    "        crate::autospec::Sig::default()\n    }\n")
for kind in ("Signal", "AsyncSignal"):
    sub(S, "names", f"impl Notifier for {kind} {{\n",
        f"impl Notifier for {kind} {{\n    fn autospec_id(&self) -> crate::autospec::Sig {{\n"
        "        self.autospec\n    }\n")
    sub(S, "names", f"pub struct {kind} {{\n",
        f"pub struct {kind} {{\n    autospec: crate::autospec::Sig,\n")
for field in ("thread: thread::current(),", "waker: AtomicWaker::new(),"):
    sub(S, "names", f"            state: AtomicUsize::new(WAITING),\n            {field}\n",
        f"            autospec: crate::autospec::Sig::fresh(),\n"
        f"            state: AtomicUsize::new(WAITING),\n            {field}\n")

for wake, event in (("self.thread.unpark();", "WakeUnpark"), ("self.waker.wake();", None)):
    woken = step(event, "self.thread.unpark()") + ";" if event else wake
    sub(S, "NaStore", f"        self.state.store(NOTIFIED, Ordering::Release);\n        {wake}\n",
        f"        {step('NaStore', 'self.state.store(NOTIFIED, Ordering::Release)', ',"sg":{}', 'self.autospec', r='_')};\n"
        f"        {woken}\n")
    sub(S, "NoTry",
        "        let won = self\n            .state\n"
        "            .compare_exchange(WAITING, NOTIFIED, Ordering::AcqRel, Ordering::Acquire)\n"
        f"            .is_ok();\n        if won {{\n            {wake}\n        }}\n",
        "        let won = " + step("NoTry",
            "self.state.compare_exchange(WAITING, NOTIFIED, Ordering::AcqRel, Ordering::Acquire).is_ok()",
            ',"sg":{},"ok":{r}', "self.autospec") + ";\n"
        f"        if won {{\n            {woken}\n        }}\n")
sub(S, "Cancel",
    "        self.state\n"
    "            .compare_exchange(WAITING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)\n"
    "            .is_ok()\n",
    "        " + step("Cancel",
        "self.state.compare_exchange(WAITING, CANCELLED, Ordering::AcqRel, Ordering::Acquire).is_ok()",
        ',"sg":{},"ok":{r}', "self.autospec") + "\n", times=2)
sub(S, "WaitState, WaitPark",
    "        while self.state.load(Ordering::Acquire) == WAITING {\n            thread::park();\n        }\n",
    "        while " + step("WaitState", "self.state.load(Ordering::Acquire) == WAITING",
                            ',"sg":{},"waits":{r}', "self.autospec") + " {\n"
    f"            {step('WaitPark', 'thread::park()')};\n        }}\n")
sub(S, "WaitState (deadline)",
    "            if self.state.load(Ordering::Acquire) != WAITING {\n",
    "            if !" + step("WaitState", "self.state.load(Ordering::Acquire) == WAITING",
                              ',"sg":{},"waits":{r}', "self.autospec") + " {\n")
sub(S, "WaitClock, WaitPark (deadline)",
    "            let now = Instant::now();\n            if now >= deadline {\n                return false;\n"
    "            }\n            thread::park_timeout(deadline - now);\n",
    f"            let now = {step('WaitClock', 'Instant::now()', ',"over":{}', '*r >= deadline')};\n"
    "            if now >= deadline {\n                return false;\n            }\n"
    f"            {step('WaitPark', 'thread::park_timeout(deadline - now)')};\n")

# The waker's cell
sub(S, "CellTake",
    "            match self\n                .state\n"
    "                .compare_exchange(WAITING, REGISTERING, Ordering::Acquire, Ordering::Acquire)\n"
    "                .unwrap_or_else(|actual| actual)\n            {\n",
    "            match " + step("CellTake",
        "self.state.compare_exchange(WAITING, REGISTERING, Ordering::Acquire, Ordering::Acquire)"
        ".unwrap_or_else(|actual| actual)", ',"bits":{r}') + " {\n")
sub(S, "CellBack",
    "                    let result = self.state.compare_exchange(\n                        REGISTERING,\n"
    "                        WAITING,\n                        Ordering::AcqRel,\n"
    "                        Ordering::Acquire,\n                    );\n",
    "                    let result = " + step("CellBack",
        "self.state.compare_exchange(REGISTERING, WAITING, Ordering::AcqRel, Ordering::Acquire)",
        ',"ok":{}', "r.is_ok()") + ";\n")
sub(S, "CellDeliver",
    "                            self.state.swap(WAITING, Ordering::AcqRel);\n",
    f"                            {step('CellDeliver', 'self.state.swap(WAITING, Ordering::AcqRel)', ',"bits":{r}')};\n")
sub(S, "WakeOr", "            match self.state.fetch_or(WAKING, Ordering::AcqRel) {\n",
    f"            match {step('WakeOr', 'self.state.fetch_or(WAKING, Ordering::AcqRel)', ',"bits":{r}')} {{\n")
sub(S, "WakeAnd",
    "                    self.state.fetch_and(!WAKING, Ordering::Release);\n                    waker\n",
    "                    " + step("WakeAnd", "self.state.fetch_and(!WAKING, Ordering::Release)",
                                  ',"bits":{r},"had":{}', "waker.is_some()") + ";\n                    waker\n")
sub(S, "WakeWake",
    "            if let Some(waker) = self.take() {\n                waker.wake();\n",
    "            if let Some(waker) = self.take() {\n                "
    + 'crate::autospec::step(true, "WakeWake", || waker.wake(), |_| crate::autospec::woken());\n')
sub(S, "BeginPoll", "        self.state.load(Ordering::Acquire) == NOTIFIED\n",
    "        " + step("BeginPoll", "self.state.load(Ordering::Acquire) == NOTIFIED",
                      ',"sg":{},"woken":{r}', "self.autospec") + "\n")

# ---------------------------------------------------------------- waitlist.rs
W = "waitlist.rs"
ON = "self.autospec.on"
sub(W, "names", "fn null<'g>() -> Shared<'g, Entry> {\n",
    """/// An entry as a trace names it: its signal and its ticket.
fn autospec_entry(entry: Shared<'_, Entry>) -> String {
    if entry.is_null() {
        return "[]".to_owned();
    }
    // SAFETY: loaded under the caller's guard.
    let entry = unsafe { entry.deref() };
    format!("[{},{}]", entry.notifier.autospec_id(), entry.ticket)
}

fn null<'g>() -> Shared<'g, Entry> {
""")
sub(W, "names", "pub(crate) struct WaitList {\n",
    "pub(crate) struct WaitList {\n    autospec: crate::autospec::List,\n")
sub(W, "names", "    pub(crate) fn new() -> Self {\n        Self {\n            count: AtomicUsize::new(0),\n",
    """    /// This list under the name traces give it.
    pub(crate) fn autospec_named(mut self, side: &'static str) -> Self {
        self.autospec = crate::autospec::List::here(side);
        self
    }

    pub(crate) fn new() -> Self {
        Self {
            autospec: crate::autospec::List::NONE,
            count: AtomicUsize::new(0),
""")
sub(W, "RegChunk", "        let mut next = chunk.next.load(Ordering::Acquire);\n        if next.is_null() {\n",
    f"        let mut next = {step('RegChunk', 'chunk.next.load(Ordering::Acquire)', ',"more":{}', '!r.is_null()', on=ON)};\n"
    "        if next.is_null() {\n")
sub(W, "RegLink",
    "            next = match chunk.next.compare_exchange(\n                ptr::null_mut(),\n                fresh,\n"
    "                Ordering::AcqRel,\n                Ordering::Acquire,\n            ) {\n",
    "            next = match " + step("RegLink",
        "chunk.next.compare_exchange(ptr::null_mut(), fresh, Ordering::AcqRel, Ordering::Acquire)",
        ',"ok":{}', "r.is_ok()", on=ON) + " {\n")
sub(W, "NextLoad", "        let mut chunk = Some(&self.first);\n",
    "        let mut chunk = Some(&self.first);\n        let autospec = self.autospec;\n")
sub(W, "NextLoad", "            let next = current.next.load(Ordering::Acquire);\n",
    f"            let next = {step('NextLoad', 'current.next.load(Ordering::Acquire)', ',"more":{}', '!r.is_null()', on='autospec.on')};\n")
sub(W, "EntryTake, Uncount",
    "        let taken = slot\n"
    "            .compare_exchange(entry, null(), Ordering::AcqRel, Ordering::Acquire, guard)\n"
    "            .is_ok();\n        if taken {\n            self.count.fetch_sub(1, Ordering::Relaxed);\n        }\n",
    "        let taken = " + step("EntryTake",
        "slot.compare_exchange(entry, null(), Ordering::AcqRel, Ordering::Acquire, guard).is_ok()",
        ',"ok":{r}', on=ON) + ";\n        if taken {\n            "
    + step("Uncount", "self.count.fetch_sub(1, Ordering::Relaxed)", ',"count":{r}', on=ON) + ";\n        }\n")
sub(W, "RegCount, RegTicket",
    "        self.count.fetch_add(1, Ordering::SeqCst);\n"
    "        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);\n",
    "        " + step("RegCount", "self.count.fetch_add(1, Ordering::SeqCst)", ',"l":{},"count":{r}', "self.autospec", on=ON) + ";\n"
    "        let ticket = " + step("RegTicket", "self.tickets.fetch_add(1, Ordering::Relaxed)",
                                   ',"ticket":{r}', on=ON) + ";\n")
sub(W, "RegSlot", "                let current = slot.load(Ordering::Acquire, &guard);\n",
    "                let current = " + step("RegSlot", "slot.load(Ordering::Acquire, &guard)",
        ',"i":{},"e":{}', "base + i + 1, autospec_entry(*r)", on=ON) + ";\n")
sub(W, "RegState",
    "                if !current.is_null() && !unsafe { current.deref() }.notifier.is_notified() {\n",
    "                if !current.is_null() && " + step("RegState",
        "!unsafe { current.deref() }.notifier.is_notified()", ',"waits":{r}', on=ON) + " {\n")
sub(W, "RegTake",
    "                if slot\n"
    "                    .compare_exchange(current, entry, Ordering::AcqRel, Ordering::Acquire, &guard)\n"
    "                    .is_ok()\n                {\n                    if !current.is_null() {\n"
    "                        self.count.fetch_sub(1, Ordering::Relaxed);\n",
    "                if " + step("RegTake",
        "slot.compare_exchange(current, entry, Ordering::AcqRel, Ordering::Acquire, &guard).is_ok()",
        ',"i":{},"ok":{r}', "base + i + 1", on=ON) + " {\n                    if !current.is_null() {\n"
    "                        " + step("Uncount", "self.count.fetch_sub(1, Ordering::Relaxed)", ',"count":{r}', on=ON) + ";\n")
sub(W, "NoCount", "        let mut present = self.count.load(Ordering::SeqCst);\n",
    "        let mut present = " + step("NoCount", "self.count.load(Ordering::SeqCst)",
                                        ',"l":{},"count":{r}', "self.autospec", on=ON) + ";\n")
sub(W, "NoSlot", "            for slot in self.slots() {\n                if seen == present {\n",
    "            for (autospec_i, slot) in self.slots().enumerate() {\n                if seen == present {\n")
sub(W, "NoSlot", "                let entry = slot.load(Ordering::Acquire, &guard);\n                if entry.is_null() {\n",
    "                let entry = " + step("NoSlot", "slot.load(Ordering::Acquire, &guard)",
        ',"i":{},"e":{}', "autospec_i + 1, autospec_entry(*r)", on=ON) + ";\n                if entry.is_null() {\n")
sub(W, "NoAgain", "            present = self.count.load(Ordering::SeqCst);\n",
    f"            present = {step('NoAgain', 'self.count.load(Ordering::SeqCst)', ',"count":{r}', on=ON)};\n")
sub(W, "AbLoad", "        if let Some(slot) = self.slots().nth(slot) {\n",
    "        let autospec_i = slot;\n"
    "        if let Some(slot) = crate::autospec::quietly(|| self.slots().nth(slot)) {\n")
sub(W, "AbLoad",
    "            let entry = slot.load(Ordering::Acquire, &guard);\n"
    "            if !entry.is_null() && holds(entry, notifier) && self.take(slot, entry, &guard) {\n",
    "            let entry = " + step("AbLoad", "slot.load(Ordering::Acquire, &guard)",
        ',"l":{},"i":{},"e":{}', "self.autospec, autospec_i + 1, autospec_entry(*r)", on=ON) + ";\n"
    "            if !entry.is_null() && holds(entry, notifier) && self.take(slot, entry, &guard) {\n")
BLOCK = ("        if self.count.load(Ordering::SeqCst) == 0 {\n            return;\n        }\n"
         "        let guard = pin();\n        for slot in self.slots() {\n            let entry = slot.%s;\n")
for prefix, access, call in (("Un", "UnSlot", "load(Ordering::Acquire, &guard)"),
                             ("Na", "NaSlot", "swap(null(), Ordering::AcqRel, &guard)")):
    sub(W, f"{prefix}Count, {access}", BLOCK % call,
        "        if " + step(f"{prefix}Count", "self.count.load(Ordering::SeqCst)",
                             ',"l":{},"count":{r}', "self.autospec", on=ON) + " == 0 {\n            return;\n        }\n"
        "        let guard = pin();\n        for (autospec_i, slot) in self.slots().enumerate() {\n"
        "            let entry = " + step(access, f"slot.{call}", ',"i":{},"e":{}',
                                          "autospec_i + 1, autospec_entry(*r)", on=ON) + ";\n")
sub(W, "Uncount (notify_all)",
    "            if !entry.is_null() {\n                self.count.fetch_sub(1, Ordering::Relaxed);\n",
    "            if !entry.is_null() {\n                "
    + step("Uncount", "self.count.fetch_sub(1, Ordering::Relaxed)", ',"count":{r}', on=ON) + ";\n")

# ---------------------------------------------------------------- flavors/unbounded.rs
U = "flavors/unbounded.rs"
C = "self.inner.autospec.c"
OUTER = "!self.inner.autospec.inner"
def node(event, name, expr, field):
    return step(event, expr, ',"c":{},"%s":{}' % field, f"{C}, autospec_node(*r)")
sub(U, "names", "    next: Atomic<Node<T>>,\n}\n",
    """    next: Atomic<Node<T>>,
    autospec: i64,
}

/// A node as a trace names it: the value it carries, 0 for the first sentinel, -1 for none.
fn autospec_node<T>(node: Shared<'_, Node<T>>) -> i64 {
    if node.is_null() {
        return -1;
    }
    // SAFETY: loaded under the caller's guard.
    unsafe { node.deref() }.autospec
}
""")
sub(U, "names", "        alloc_node(Self {\n            retired: RetiredNode::new(),\n            data,\n            next: Atomic::null(),\n",
    "        alloc_node(Self {\n            autospec: crate::autospec::node(data.is_some()),\n"
    "            retired: RetiredNode::new(),\n            data,\n            next: Atomic::null(),\n")
sub(U, "names", "    receivers_gone: AtomicBool,\n}\n",
    "    receivers_gone: AtomicBool,\n    autospec: crate::autospec::Chan,\n}\n")
sub(U, "names", "            receivers: WaitList::new(),\n",
    "            autospec: crate::autospec::Chan::here(),\n            receivers: WaitList::new().autospec_named(\"R\"),\n")
def drops(name):
    sub(name, "TxCount", "        if self.inner.sender_count.fetch_sub(1, Ordering::AcqRel) == 1 {\n",
        "        if " + step("TxCount", "self.inner.sender_count.fetch_sub(1, Ordering::AcqRel)",
                             ',"c":{},"count":{r}', C, on=OUTER) + " == 1 {\n")
    sub(name, "DiscStore", "            self.inner.disconnected.store(true, Ordering::Release);\n",
        f"            {step('DiscStore', 'self.inner.disconnected.store(true, Ordering::Release)', ',"c":{}', C, on=OUTER, r='_')};\n")
    sub(name, "RxCount", "        if self.inner.receiver_count.fetch_sub(1, Ordering::AcqRel) == 1 {\n",
        "        if " + step("RxCount", "self.inner.receiver_count.fetch_sub(1, Ordering::AcqRel)",
                             ',"c":{},"count":{r}', C, on=OUTER) + " == 1 {\n")
    sub(name, "GoneStore", "            self.inner.receivers_gone.store(true, Ordering::Release);\n",
        f"            {step('GoneStore', 'self.inner.receivers_gone.store(true, Ordering::Release)', ',"c":{}', C, on=OUTER, r='_')};\n")
drops(U)
sub(U, "GoneLoad", "        if self.inner.receivers_gone.load(Ordering::Acquire) {\n",
    "        if " + step("GoneLoad", "self.inner.receivers_gone.load(Ordering::Acquire)",
                         ',"c":{},"gone":{r}', C, on=OUTER) + " {\n")
sub(U, "SendTail, SendNext",
    "            let tail = self.inner.tail.load(Ordering::Acquire, &guard);\n"
    "            let next = unsafe { tail.deref().next.load(Ordering::Acquire, &guard) };\n",
    "            let tail = " + node("SendTail", "tail", "self.inner.tail.load(Ordering::Acquire, &guard)", "tail") + ";\n"
    "            let next = " + node("SendNext", "next", "unsafe { tail.deref().next.load(Ordering::Acquire, &guard) }", "next") + ";\n")
sub(U, "SendLink",
    "                match unsafe {\n                    tail.deref().next.compare_exchange(\n                        next,\n"
    "                        node_shared,\n                        Ordering::Release,\n"
    "                        Ordering::Relaxed,\n                        &guard,\n                    )\n                } {\n",
    "                match " + step("SendLink",
        "unsafe { tail.deref().next.compare_exchange(next, node_shared, Ordering::Release, Ordering::Relaxed, &guard) }",
        ',"c":{},"v":{},"ok":{}', f"{C}, autospec_node(node_shared), r.is_ok()") + " {\n")
sub(U, "SendSwing",
    "                        let _ = self.inner.tail.compare_exchange(\n                            tail,\n"
    "                            node_shared,\n                            Ordering::Release,\n"
    "                            Ordering::Relaxed,\n                            &guard,\n                        );\n",
    "                        let _ = " + step("SendSwing",
        "self.inner.tail.compare_exchange(tail, node_shared, Ordering::Release, Ordering::Relaxed, &guard)",
        ',"c":{},"ok":{}', f"{C}, r.is_ok()") + ";\n")
sub(U, "TailHelp",
    "                let _ = self.inner.tail.compare_exchange(\n                    tail,\n                    next,\n"
    "                    Ordering::Release,\n                    Ordering::Relaxed,\n                    &guard,\n                );\n",
    "                let _ = " + step("TailHelp",
        "self.inner.tail.compare_exchange(tail, next, Ordering::Release, Ordering::Relaxed, &guard)",
        ',"c":{},"ok":{}', f"{C}, r.is_ok()") + ";\n", times=2)
sub(U, "DiscLoad", "    pub fn is_disconnected(&self) -> bool {\n        self.inner.disconnected.load(Ordering::Acquire)\n",
    "    pub fn is_disconnected(&self) -> bool {\n        "
    + step("DiscLoad", "self.inner.disconnected.load(Ordering::Acquire)", ',"c":{},"disc":{r}', C) + "\n")
sub(U, "TryHead, TryTail, TryNext",
    "            let head = self.inner.head.load(Ordering::Acquire, &guard);\n"
    "            let tail = self.inner.tail.load(Ordering::Acquire, &guard);\n"
    "            let next = unsafe { head.deref().next.load(Ordering::Acquire, &guard) };\n",
    "            let head = " + node("TryHead", "head", "self.inner.head.load(Ordering::Acquire, &guard)", "head") + ";\n"
    "            let tail = " + node("TryTail", "tail", "self.inner.tail.load(Ordering::Acquire, &guard)", "tail") + ";\n"
    "            let next = " + node("TryNext", "next", "unsafe { head.deref().next.load(Ordering::Acquire, &guard) }", "next") + ";\n")
sub(U, "TryTake",
    "                match self.inner.head.compare_exchange(\n                    head,\n                    next,\n"
    "                    Ordering::Release,\n                    Ordering::Relaxed,\n                    &guard,\n                ) {\n",
    "                match " + step("TryTake",
        "self.inner.head.compare_exchange(head, next, Ordering::Release, Ordering::Relaxed, &guard)",
        ',"c":{},"v":{},"ok":{}', f"{C}, autospec_node(next), r.is_ok()") + " {\n")
sub(U, "EmptyHead, EmptyTail, EmptyNext",
    "        let head = self.inner.head.load(Ordering::Relaxed, &guard);\n"
    "        let tail = self.inner.tail.load(Ordering::Relaxed, &guard);\n"
    "        let next = unsafe { head.deref().next.load(Ordering::Relaxed, &guard) };\n",
    "        let head = " + node("EmptyHead", "head", "self.inner.head.load(Ordering::Relaxed, &guard)", "head") + ";\n"
    "        let tail = " + node("EmptyTail", "tail", "self.inner.tail.load(Ordering::Relaxed, &guard)", "tail") + ";\n"
    "        let next = " + node("EmptyNext", "next", "unsafe { head.deref().next.load(Ordering::Relaxed, &guard) }", "next") + ";\n")

KEEP = """impl<T: 'static> Sender<T> {
    /// Keeps the channel to the end of the process, so that no traced thread drops it.
    #[doc(hidden)]
    pub fn autospec_keep(&self) {
        std::mem::forget(self.inner.clone());
    }
}

"""
SEND_IMPL = "unsafe impl<T: 'static + Send> Send for Sender<T> {}\n"
sub(U, "names", SEND_IMPL, SEND_IMPL.replace("unsafe", KEEP + "unsafe", 1))

# ---------------------------------------------------------------- flavors/bounded.rs
B = "flavors/bounded.rs"
sub(B, "names", SEND_IMPL, SEND_IMPL.replace("unsafe", KEEP + "unsafe", 1))
sub(B, "names", "    rendezvous: Option<Box<Rendezvous>>,\n}\n",
    "    rendezvous: Option<Box<Rendezvous>>,\n    autospec: crate::autospec::Chan,\n}\n")
sub(B, "names", "            rendezvous: None,\n",
    "            rendezvous: None,\n            autospec: crate::autospec::Chan::here(),\n")
sub(B, "names", "        let (sender, receiver) = unbounded::channel();\n",
    "        let (sender, receiver) = crate::autospec::inner(unbounded::channel);\n")
for field, side in (("senders", "S"), ("receivers", "R"), ("acks", "A")):
    sub(B, "names", f"            {field}: WaitList::new(),\n",
        f"            {field}: WaitList::new().autospec_named(\"{side}\"),\n")
drops(B)
sub(B, "TakenLoad", "        self.taken.load(Ordering::Acquire) > ticket\n",
    f"        {step('TakenLoad', 'self.taken.load(Ordering::Acquire)', ',"taken":{r}')} > ticket\n")
sub(B, "LenLoad", "            let len = self.inner.len.load(Ordering::Relaxed);\n",
    f"            let len = {step('LenLoad', 'self.inner.len.load(Ordering::Relaxed)', ',"c":{},"len":{r}', C)};\n")
sub(B, "LenLoad (again)", "                if self.inner.len.load(Ordering::Acquire) < self.inner.capacity\n",
    f"                if {step('LenLoad', 'self.inner.len.load(Ordering::Acquire)', ',"c":{},"len":{r}', C)} < self.inner.capacity\n")
sub(B, "LenTake",
    "            if self\n                .inner\n                .len\n"
    "                .compare_exchange(len, len + 1, Ordering::Acquire, Ordering::Relaxed)\n"
    "                .is_ok()\n            {\n",
    "            if " + step("LenTake",
        "self.inner.len.compare_exchange(len, len + 1, Ordering::Acquire, Ordering::Relaxed).is_ok()",
        ',"c":{},"ok":{r}', C) + " {\n")
sub(B, "Ticket", "            .map(|r| r.sent.fetch_add(1, Ordering::Relaxed))\n",
    f"            .map(|r| {step('Ticket', 'r.sent.fetch_add(1, Ordering::Relaxed)', ',"ticket":{r}')})\n")
sub(B, "GoneLoad", "        self.inner.receivers_gone.load(Ordering::Acquire)\n",
    f"        {step('GoneLoad', 'self.inner.receivers_gone.load(Ordering::Acquire)', ',"c":{},"gone":{r}', C)}\n")
sub(B, "LenLoad (async)", "                let len = inner.len.load(Ordering::Acquire);\n",
    f"                let len = {step('LenLoad', 'inner.len.load(Ordering::Acquire)', ',"c":{},"len":{r}', 'inner.autospec.c')};\n")
sub(B, "LenTake (async)",
    "                if len < inner.capacity\n                    && inner\n                        .len\n"
    "                        .compare_exchange(len, len + 1, Ordering::Acquire, Ordering::Relaxed)\n"
    "                        .is_ok()\n                {\n",
    "                if len < inner.capacity\n                    && " + step("LenTake",
        "inner.len.compare_exchange(len, len + 1, Ordering::Acquire, Ordering::Relaxed).is_ok()",
        ',"c":{},"ok":{r}', "inner.autospec.c") + "\n                {\n")
sub(B, "LenGive", "                self.inner.len.fetch_sub(1, Ordering::Release);\n",
    f"                {step('LenGive', 'self.inner.len.fetch_sub(1, Ordering::Release)', ',"c":{},"len":{r}', C)};\n")
sub(B, "TakenAdd", "                    r.taken.fetch_add(1, Ordering::Release);\n",
    f"                    {step('TakenAdd', 'r.taken.fetch_add(1, Ordering::Release)', ',"taken":{r}')};\n")
sub(B, "DiscLoad", "            None => self.inner.disconnected.load(Ordering::Acquire),\n",
    f"            None => {step('DiscLoad', 'self.inner.disconnected.load(Ordering::Acquire)', ',"c":{},"disc":{r}', C)},\n")

# ---------------------------------------------------------------- flavors/clock.rs
K = "flavors/clock.rs"
for kind, period in (("after", "None"), ("tick", "Some(nanos(duration))")):
    sub(K, "names", "            due: AtomicU64::new(nanos(duration)),\n            period: %s,\n        }\n" % period,
        "            due: AtomicU64::new(nanos(duration)),\n            period: %s,\n        }\n"
        "        .autospec_named()\n" % period)
sub(K, "names", "impl Clock {\n", """impl Clock {
    /// Sets the zero of the times in a trace: this clock's start.
    fn autospec_named(self) -> Self {
        crate::autospec::clock(self.start, self.due.load(Ordering::Relaxed), self.period);
        self
    }

""")
def due(expr):
    return step("DueLoad", expr, ',"due":{}', "crate::autospec::ns(*r)")
READ = step("ClockRead", "Instant::now()", ',"now":{}', "crate::autospec::since(*r)")
sub(K, "DueLoad (take)", "        let mut due = self.due.load(Ordering::Relaxed);\n",
    f"        let mut due = {due('self.due.load(Ordering::Relaxed)')};\n")
sub(K, "ClockRead (take)", "        let now = nanos(Instant::now().saturating_duration_since(self.start));\n",
    f"        let now = nanos({READ}.saturating_duration_since(self.start));\n")
sub(K, "TakeSwap",
    "            match self\n                .due\n"
    "                .compare_exchange_weak(due, next, Ordering::Relaxed, Ordering::Relaxed)\n            {\n",
    "            match " + step("TakeSwap",
        "self.due.compare_exchange_weak(due, next, Ordering::Relaxed, Ordering::Relaxed)",
        ',"ok":{}', "r.is_ok()") + " {\n")
sub(K, "DueLoad (due)", "        match self.due.load(Ordering::Relaxed) {\n",
    f"        match {due('self.due.load(Ordering::Relaxed)')} {{\n")
sub(K, "DueLoad (is_disconnected)",
    "        self.period.is_none() && (self.due.load(Ordering::Relaxed) == DONE || self.is_due())\n",
    f"        self.period.is_none() && ({due('self.due.load(Ordering::Relaxed)')} == DONE || self.is_due())\n")
sub(K, "ClockRead (is_due)", "        self.due().is_some_and(|due| Instant::now() >= due)\n",
    f"        self.due().is_some_and(|due| {READ} >= due)\n")
sub(K, "DueLoad (wait)", "            if self.due.load(Ordering::Relaxed) == DONE {\n",
    f"            if {due('self.due.load(Ordering::Relaxed)')} == DONE {{\n")
sub(K, "ClockRead (wait)", "            let now = Instant::now();\n", f"            let now = {READ};\n")
sub(K, "Sleep",
    "                Some(until) => thread::sleep(until.saturating_duration_since(now)),\n"
    "                None => thread::park(),\n",
    f"                Some(until) => {step('Sleep', 'thread::sleep(until.saturating_duration_since(now))')},\n"
    f"                None => {step('Sleep', 'thread::park()')},\n")

# ---------------------------------------------------------------- planted defects
# Per defect: the scenario of ../harness/scenarios that shows it, and its changes of the
# instrumented text.
B, U = "flavors/bounded.rs", "flavors/unbounded.rs"
DEFECTS = {
    # recv registers and waits, without the second look the register -> fence -> recheck needs.
    "no_recheck": ("takeover", [(U, """            if let Some(msg) = self.try_recv() {
                // We registered but found a message already: not going to
                // wait, so abandon our own entry (see `waitlist` docs).
                self.inner.receivers.abandon(slot, &*signal);
                return Some(msg);
            }

            // Check disconnection after registering signal but before parking
            if self.is_disconnected() {
                self.inner.receivers.abandon(slot, &*signal);
                return self.try_recv(); // Drain remaining
            }

            signal.wait();

            // Woken up""", """            let _ = slot;
            signal.wait();

            // Woken up""")]),
    # A send wakes a receiver before its value is linked: the receiver may look too early.
    "notify_first": ("queue", [
        (U, """                        // Notify one receiver
                        wakeup_fence();
                        self.inner.receivers.notify_one();

                        return;""", "                        return;"),
        (U, """                match crate::autospec::step(true, "SendLink",""",
         """                wakeup_fence();
                self.inner.receivers.notify_one();
                match crate::autospec::step(true, "SendLink","""),
    ]),
    # A wait given up does not pass on a wakeup that its signal took.
    "no_pass_on": ("abandoned", [("waitlist.rs", """        if !notifier.cancel() {
            self.notify_one();
        }""", "        notifier.cancel();")]),
    # The last sender wakes the receivers before it says that it is gone.
    "disc_late": ("late_end", [(U, """            crate::autospec::step(!self.inner.autospec.inner, "DiscStore", || self.inner.disconnected.store(true, Ordering::Release), |_| format!(",\\"c\\":{}", self.inner.autospec.c));
            self.inner.wake_all_receivers();""", """            self.inner.wake_all_receivers();
            crate::autospec::step(!self.inner.autospec.inner, "DiscStore", || self.inner.disconnected.store(true, Ordering::Release), |_| format!(",\\"c\\":{}", self.inner.autospec.c));""")]),
    # A full bounded channel takes one value more.
    "one_more": ("full", [(B, "            if len >= self.inner.capacity {\n", "            if len > self.inner.capacity {\n")]),
    # A send of a rendezvous does not wait for its value to be taken.
    "ack_early": ("rendezvous", [(B, "                    self.wait_taken(r, ticket);\n", "")]),
    # A select! that one channel woke leaves its signal registered on the others.
    "select_keeps": ("takeover", [("select.rs", """                $(
                    $rx.unregister_signal(&*signal);
                )*
                woken = !signal.cancel();""", "                woken = !signal.cancel();")]),
    # A clock's message is taken up to five milliseconds before it is due.
    "early": ("after", [("flavors/clock.rs", "            if due >= DONE || now < due {\n",
        "            if due >= DONE || now.saturating_add(5_000_000) < due {\n")]),
    # A recv_async that finds an `after` ended answers so without a last take of its message.
    "no_last_take": ("due_late_task", [(B, "                        None if clock.is_disconnected() => Poll::Ready(clock.take().map(make)),\n",
        "                        None if clock.is_disconnected() => Poll::Ready(None),\n")]),
}
defect = sys.argv[3] if len(sys.argv) > 3 else None
if defect:
    if defect not in DEFECTS:
        sys.exit(f"instrument.py: unknown defect {defect}: {', '.join(DEFECTS)}")
    for name, old, new in DEFECTS[defect][1]:
        sub(name, f"defect {defect}", old, new)

for name, text in files.items():
    (dst / "src" / name).write_text(text)
print(f"instrumented copy at {dst}" + (f", with the planted defect {defect}" if defect else ""))
