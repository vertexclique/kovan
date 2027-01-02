#!/usr/bin/env python3
"""patch.py <kovan-channel copy> <change>: puts one candidate fix of CH-2 (entry 2 of
../../confirmed-bugs.md) into a private copy of the crate. The changes:

  none    the code as it is
  all     a receive wakes every send that waits for its value (notify_all on `acks`)
  look    as `all`, and notify_all looks at a slot before it takes what is in it
  ticket  a receive wakes the sends whose values were taken, and no other
  swap    a value is counted before its slot is given back: not a fix

Each edit has to match once."""
import sys

crate, change = sys.argv[1], sys.argv[2]
BOUNDED, WAITLIST = "flavors/bounded.rs", "waitlist.rs"

def edit(name, old, new, after=""):
    path = f"{crate}/src/{name}"
    text = open(path).read()
    start = text.index(after)
    if text.count(old, start) != 1:
        sys.exit(f"patch.py: {name}: expected one match, found {text.count(old, start)}: {old!r}")
    open(path, "w").write(text[:start] + text[start:].replace(old, new))

COUNT = """                if let Some(r) = &self.inner.rendezvous {
                    r.taken.fetch_add(1, Ordering::Release);
                }
"""
GIVE_BACK = """                // Decrement length
                self.inner.len.fetch_sub(1, Ordering::Release);
"""
DONE = "                // A rendezvous: the send of this value is done.\n"
WAKE = "                    r.acks.notify_one();\n"

if change in ("all", "look"):
    edit(BOUNDED, WAKE, WAKE.replace("one", "all"))
if change == "look":
    edit(WAITLIST, """            let entry = slot.swap(null(), Ordering::AcqRel, &guard);
            if !entry.is_null() {
                self.count.fetch_sub(1, Ordering::Relaxed);
                // SAFETY: loaded under the guard, and taken out by this swap.
""", """            let entry = slot.load(Ordering::Acquire, &guard);
            if !entry.is_null() && self.take(slot, entry, &guard) {
                // SAFETY: loaded under the guard, and taken out by this call.
""")
if change == "swap":
    edit(BOUNDED, GIVE_BACK + DONE + COUNT, DONE + COUNT + GIVE_BACK)
if change == "ticket":
    edit(BOUNDED, COUNT, """                let taken = self
                    .inner
                    .rendezvous
                    .as_ref()
                    .map(|r| r.taken.fetch_add(1, Ordering::Release) + 1);
""")
    edit(BOUNDED, "                if let Some(r) = &self.inner.rendezvous {\n" + WAKE,
         "                if let (Some(r), Some(taken)) = (&self.inner.rendezvous, taken) {\n"
         "                    r.acks.notify_below(taken);\n")
    edit(BOUNDED, "r.acks.register(signal.clone())", "r.acks.register_for(signal.clone(), Some(ticket))")
    edit(BOUNDED, "self.wait.register(&r.acks, cx.waker());",
         "self.wait.register_for(&r.acks, cx.waker(), Some(ticket));")
    edit(WAITLIST, """    pub(crate) fn register(&self, notifier: Arc<dyn Notifier>) -> usize {
        self.count.fetch_add(1, Ordering::SeqCst);
        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);
""", """    pub(crate) fn register(&self, notifier: Arc<dyn Notifier>) -> usize {
        self.register_for(notifier, None)
    }

    pub(crate) fn register_for(&self, notifier: Arc<dyn Notifier>, ticket: Option<u64>) -> usize {
        self.count.fetch_add(1, Ordering::SeqCst);
        let ticket = ticket.unwrap_or_else(|| self.tickets.fetch_add(1, Ordering::Relaxed));
""")
    WITHDRAW = "    /// Withdraws the entry its owner registered at `slot` and no longer\n"
    edit(WAITLIST, WITHDRAW, """    /// Wakes every waiter whose ticket is below `taken`.
    pub(crate) fn notify_below(&self, taken: u64) {
        if self.count.load(Ordering::SeqCst) == 0 {
            return;
        }
        let guard = pin();
        for slot in self.slots() {
            let entry = slot.load(Ordering::Acquire, &guard);
            // SAFETY: loaded under the guard.
            if entry.is_null() || unsafe { entry.deref() }.ticket >= taken {
                continue;
            }
            if self.take(slot, entry, &guard) {
                // SAFETY: loaded under the guard, and taken out by this call.
                unsafe { entry.deref() }.notifier.notify();
                // SAFETY: taken out of its slot by this call, retired once.
                unsafe { retire_node(entry.as_raw()) };
            }
        }
    }

""" + WITHDRAW)
    ASYNC = "    pub(crate) fn register(&mut self, list: &WaitList, waker: &Waker) {\n"
    edit(WAITLIST, ASYNC, ASYNC + """        self.register_for(list, waker, None)
    }

    pub(crate) fn register_for(&mut self, list: &WaitList, waker: &Waker, ticket: Option<u64>) {
""")
    edit(WAITLIST, "list.register(self.signal.clone())", "list.register_for(self.signal.clone(), ticket)",
         after="impl AsyncWait")
elif change not in ("none", "all", "look", "swap"):
    sys.exit(f"patch.py: no change is called {change}")
