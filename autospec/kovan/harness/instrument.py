#!/usr/bin/env python3
"""instrument.py <kovan crate> <copy> [defect]: a private copy of the kovan crate that
records a trace event at each operation the model of autospec/kovan/spec/base.tla has an action
for. With a defect named (DEFECTS below), the copy also carries that seeded defect: a
negative control, whose traces the validation has to refuse. With PAGES=1 in the environment
the copy's table has one page, so 128 thread IDs and not 65,536: for the scenarios of a
thread that finds no ID left, whose traces would otherwise hold every one of them.

The crate in the repository is not changed. Every hook is one text replacement below,
named by the event it records; a replacement whose text is not found exactly once stops
the script, so a change of the code under test cannot go unnoticed.
"""
import os, re, shutil, sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
if dst.exists():
    shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
here = Path(__file__).resolve().parent
shutil.copy(here / "autospec.rs", dst / "src" / "autospec.rs")

T0 = "let autospec_t0 = crate::autospec::now();"
T1 = "let autospec_t1 = crate::autospec::now();"
files = {}

def text(name):
    if name not in files:
        files[name] = (dst / "src" / name).read_text()
    return files[name]

def sub(name, event, old, new):
    s = text(name)
    n = s.count(old)
    if n != 1:
        sys.exit(f"instrument.py: {name}: {event}: found {n} times, expected once:\n{old}")
    files[name] = s.replace(old, new)

def resub(name, event, pattern, new):
    s, n = re.subn(pattern, new, text(name))
    if n != 1:
        sys.exit(f"instrument.py: {name}: {event}: matched {n} times, expected once: {pattern}")
    files[name] = s

def emit(event, fields="", args=""):
    fmt = 'format_args!("%s"%s)' % (fields.replace('"', '\\"'), (", " + args) if args else "")
    return f'crate::autospec::emit("{event}", autospec_t0, autospec_t1, {fmt});'

def slot(cond, event, fields="", args=""):
    fmt = 'format_args!("%s"%s)' % (fields.replace('"', '\\"'), (", " + args) if args else "")
    return f'crate::autospec::slot({cond}, "{event}", autospec_t0, autospec_t1, {fmt});'

def group(event, fields, args):
    fmt = 'format_args!("%s", %s)' % (fields.replace('"', '\\"'), args)
    return f'crate::autospec::group("{event}", autospec_t0, autospec_t1, {fmt});'

# ---------------------------------------------------------------- lib.rs
sub("lib.rs", "module", "mod atom;\n", "pub mod autospec;\nmod atom;\n")

# ---------------------------------------------------------------- slot.rs: the page
sub("slot.rs", "group index",
    "            unsafe { ThreadSlots::write_inactive(groups.add(i)) };",
    "            crate::autospec::set_group(i);\n"
    "            unsafe { ThreadSlots::write_inactive(groups.add(i)) };")
sub("slot.rs", "PageAlloc",
    "        let mut page = Box::<Self>::new_uninit();",
    f"        {T0}\n        let mut page = Box::<Self>::new_uninit();\n        {T1}\n"
    f"        {emit('PageAlloc')}")
sub("slot.rs", "GroupZero, GroupPairs, GroupHelp",
    "            at.write_bytes(0, 1);\n"
    "            first.put(&raw mut (*at).first);\n"
    "            epoch.put(&raw mut (*at).epoch);\n"
    "            for (i, help) in state.into_iter().enumerate() {\n"
    "                help.write_words(&raw mut (*at).state[i]);\n"
    "            }\n",
    f"            {T0}\n            at.write_bytes(0, 1);\n            {T1}\n"
    f"            {group('GroupZero', ',\"nonzero\":{}', 'crate::autospec::nonzero(at.cast_const())')}\n"
    f"            {T0}\n"
    "            first.put(&raw mut (*at).first);\n"
    "            epoch.put(&raw mut (*at).epoch);\n"
    f"            {T1}\n"
    f"            {group('GroupPairs', ',\"pairs\":{}', 'Self::autospec_pairs(at)')}\n"
    f"            {T0}\n"
    "            for (i, help) in state.into_iter().enumerate() {\n"
    "                help.write_words(&raw mut (*at).state[i]);\n"
    "            }\n"
    f"            {T1}\n"
    f"            {group('GroupHelp', ',\"whole\":{}', 'Self::autospec_whole(at)')}\n")
sub("slot.rs", "PageLoad, PagePublish",
    """        if self.pages[page_idx].load(Ordering::Acquire).is_null() {
            let page = Box::into_raw(SlotPage::boxed());
            if self.pages[page_idx]
                .compare_exchange(
                    core::ptr::null_mut(),
                    page,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
""",
    f"""        {T0}
        let autospec_null = self.pages[page_idx].load(Ordering::Acquire).is_null();
        {T1}
        {emit('PageLoad', ',"page":{page_idx},"null":{autospec_null}')}
        if autospec_null {{
            let page = Box::into_raw(SlotPage::boxed());
            // SAFETY: the page is this thread's alone until the exchange below.
            let autospec_whole = unsafe {{ SlotPage::autospec_whole_groups(page) }};
            {T0}
            let autospec_lost = self.pages[page_idx]
                .compare_exchange(
                    core::ptr::null_mut(),
                    page,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err();
            {T1}
            {emit('PagePublish', ',"page":{page_idx},"won":{},"whole":{autospec_whole}', '!autospec_lost')}
            if autospec_lost {{
""")

# ---------------------------------------------------------------- slot.rs: thread IDs
sub("slot.rs", "TidLoadHandedOut",
    "        let handed_out = self.next_tid.load(Ordering::Acquire);",
    f"        {T0}\n        let handed_out = self.next_tid.load(Ordering::Acquire);\n        {T1}\n"
    f"        {emit('TidLoadHandedOut', ',\"handed\":{handed_out}')}")
sub("slot.rs", "TidLoadWord",
    "            let mut seen = word.load(Ordering::Relaxed);",
    f"            {T0}\n            let mut seen = word.load(Ordering::Relaxed);\n            {T1}\n"
    f"            {emit('TidLoadWord', ',\"w\":{w},\"seen\":{}', 'crate::autospec::Bits(seen)')}")
sub("slot.rs", "TidClaim",
    "                if word.fetch_and(!bit, Ordering::Acquire) & bit != 0 {\n"
    "                    return Some(w * 64 + n as usize);\n"
    "                }",
    f"                {T0}\n"
    "                let autospec_got = word.fetch_and(!bit, Ordering::Acquire) & bit != 0;\n"
    f"                {T1}\n"
    "                let autospec_id = w * 64 + n as usize;\n"
    f"                {emit('TidClaim', ',\"id\":{autospec_id},\"got\":{autospec_got}')}\n"
    "                if autospec_got {\n"
    "                    return Some(autospec_id);\n"
    "                }")
sub("slot.rs", "TidFreshLoad",
    "            let current = self.next_tid.load(Ordering::Relaxed);",
    f"            {T0}\n            let current = self.next_tid.load(Ordering::Relaxed);\n            {T1}\n"
    f"            {emit('TidFreshLoad', ',\"cur\":{current}')}")
sub("slot.rs", "TidFreshCas",
    "            if self\n"
    "                .next_tid\n"
    "                .compare_exchange(current, current + 1, Ordering::SeqCst, Ordering::Relaxed)\n"
    "                .is_ok()\n"
    "            {\n"
    "                return Some(current);\n"
    "            }",
    f"            {T0}\n"
    "            let autospec_ok = self\n"
    "                .next_tid\n"
    "                .compare_exchange(current, current + 1, Ordering::SeqCst, Ordering::Relaxed)\n"
    "                .is_ok();\n"
    f"            {T1}\n"
    f"            {emit('TidFreshCas', ',\"cur\":{current},\"ok\":{autospec_ok}')}\n"
    "            if autospec_ok {\n"
    "                return Some(current);\n"
    "            }")
sub("slot.rs", "CleanupSettle",
    "        self.released[tid / 64].fetch_or(1 << (tid % 64), Ordering::Release);",
    f"        {T0}\n        self.released[tid / 64].fetch_or(1 << (tid % 64), Ordering::Release);\n        {T1}\n"
    f"        {emit('CleanupSettle', ',\"tid\":{tid}')}")

# ---------------------------------------------------------------- slot.rs: the table
sub("slot.rs", "GlobalLoad, TableBuild, TablePublish",
    "    GLOBAL.get_or_init(ASMRState::boxed)\n",
    f"""    // (start, end, bytes that are not zero, address) of a table this call built.
    let autospec_built = core::cell::Cell::new(None);
    {T0}
    let global = GLOBAL.get_or_init(|| {{
        let start = crate::autospec::now();
        let state = ASMRState::boxed();
        let end = crate::autospec::now();
        // SAFETY: the table is this thread's alone until `get_or_init` publishes it, and
        // every byte of it is written (it is made of zero bytes).
        let nonzero = unsafe {{ crate::autospec::nonzero(&raw const *state) }};
        autospec_built.set(Some((start, end, nonzero, &raw const *state as usize)));
        state
    }});
    {T1}
    match autospec_built.get() {{
        None => {emit('GlobalLoad', ',"published":true').rstrip(';')},
        Some((start, end, nonzero, at)) => {{
            crate::autospec::emit("GlobalLoad", autospec_t0, start, format_args!(",\\"published\\":false"));
            crate::autospec::emit("TableBuild", start, end, format_args!(",\\"nonzero\\":{{nonzero}}"));
            let won = core::ptr::from_ref(global) as usize == at;
            crate::autospec::emit("TablePublish", end, autospec_t1, format_args!(",\\"won\\":{{won}}"));
        }}
    }}
    global
""")

# ---------------------------------------------------------------- slot.rs: the reservation
sub("slot.rs", "ActClearTag (start)",
    "        let era = self.epoch[index].load_lo();\n        if era_left(era) {",
    f"        {T0}\n        let era = self.epoch[index].load_lo();\n        if era_left(era) {{")
sub("slot.rs", "ActClearTag, ActExchange",
    "        self.first[index].exchange_lo(0, Ordering::SeqCst)\n    }",
    f"        {T1}\n"
    f"        {slot('index == 0', 'ActClearTag', ',\"tagged\":{},\"era\":{}', 'era_left(era), era & !ERA_INACTIVE')}\n"
    f"        {T0}\n"
    "        let autospec_prev = self.first[index].exchange_lo(0, Ordering::SeqCst);\n"
    f"        {T1}\n"
    f"        {slot('index == 0', 'ActExchange', ',\"prev\":\"{}\"', 'crate::autospec::class(autospec_prev)')}\n"
    "        autospec_prev\n    }")
sub("slot.rs", "LeaveMark, LeaveExchange",
    "        self.epoch[index].store_lo(kept | ERA_INACTIVE, Ordering::Release);\n"
    "        self.first[index].exchange_lo(INVPTR as u64, Ordering::AcqRel)\n    }",
    f"        {T0}\n"
    "        self.epoch[index].store_lo(kept | ERA_INACTIVE, Ordering::Release);\n"
    f"        {T1}\n"
    f"        {slot('index == 0', 'LeaveMark', ',\"era\":{kept}')}\n"
    f"        {T0}\n"
    "        let autospec_prev = self.first[index].exchange_lo(INVPTR as u64, Ordering::AcqRel);\n"
    f"        {T1}\n"
    f"        {slot('index == 0', 'LeaveExchange', ',\"prev\":\"{}\"', 'crate::autospec::class(autospec_prev)')}\n"
    "        autospec_prev\n    }")

# ---------------------------------------------------------------- slot.rs: what the trace reads
sub("slot.rs", "memory checks",
    "#[cfg(test)]\nmod tests;\n",
    '''// autospec: what a trace records about the memory this file builds.
impl ThreadSlots {
    /// Whether the word pairs of the group at `at` are an inactive group's.
    ///
    /// # Safety
    ///
    /// `at` is valid for the read of a group whose pairs have been written.
    pub(crate) unsafe fn autospec_pairs(at: *const Self) -> bool {
        let image = Self::new();
        // SAFETY: the caller's contract; an array of pairs has no byte outside its words.
        unsafe {
            crate::autospec::bytes_eq(&raw const (*at).first, &raw const image.first)
                && crate::autospec::bytes_eq(&raw const (*at).epoch, &raw const image.epoch)
        }
    }

    /// Whether the group at `at` is an inactive group, every byte of it: each word what
    /// `new` makes it, and every byte outside the words zero.
    ///
    /// # Safety
    ///
    /// `at` is valid for the read of a group, every byte of which has been written.
    pub(crate) unsafe fn autospec_whole(at: *const Self) -> bool {
        use crate::autospec::{bytes_eq, nonzero};
        let image = Self::new();
        // SAFETY: the caller's contract; each place compared has no byte outside its words.
        unsafe {
            let mut words = Self::autospec_pairs(at);
            let mut in_words = nonzero(&raw const image.first) + nonzero(&raw const image.epoch);
            for (i, help) in image.state.iter().enumerate() {
                let (a, b) = (&raw const (*at).state[i], core::ptr::from_ref(help));
                words &= bytes_eq(&raw const (*a).result, &raw const (*b).result)
                    && bytes_eq(&raw const (*a).epoch, &raw const (*b).epoch)
                    && bytes_eq(&raw const (*a).pointer, &raw const (*b).pointer)
                    && bytes_eq(&raw const (*a).parent, &raw const (*b).parent);
                in_words += nonzero(&raw const (*b).result)
                    + nonzero(&raw const (*b).epoch)
                    + nonzero(&raw const (*b).pointer)
                    + nonzero(&raw const (*b).parent);
            }
            words && nonzero(at) == in_words
        }
    }
}

/// Fills the memory of two pages and of a table with a pattern and frees it, so that the
/// allocator hands memory that is not zero to the allocations that follow.
pub(crate) fn autospec_dirty() {
    let mut pages = [Box::<SlotPage>::new_uninit(), Box::<SlotPage>::new_uninit()];
    let mut table = Box::<ASMRState>::new_uninit();
    // SAFETY: each box's memory is valid for the write of its bytes.
    unsafe {
        for page in &mut pages {
            page.as_mut_ptr().cast::<u8>().write_bytes(0xA5, core::mem::size_of::<SlotPage>());
        }
        table.as_mut_ptr().cast::<u8>().write_bytes(0xA5, core::mem::size_of::<ASMRState>());
    }
    core::hint::black_box((&mut pages, &mut table));
}

impl SlotPage {
    /// The number of groups of the page at `at` that are whole (`ThreadSlots::autospec_whole`).
    ///
    /// # Safety
    ///
    /// `at` is valid for the read of a page, every byte of which has been written.
    pub(crate) unsafe fn autospec_whole_groups(at: *const Self) -> usize {
        (0..SLOTS_PER_PAGE)
            // SAFETY: the caller's contract; `i` is inside the page.
            .filter(|&i| unsafe { ThreadSlots::autospec_whole(&raw const (*at).0[i]) })
            .count()
    }
}

#[cfg(test)]
mod tests;
''')

# ---------------------------------------------------------------- guard.rs
OWN = "index == 0 && self.tid.get() == Some(tid)"
sub("guard.rs", "ClaimDone",
    "        self.slots.set(global.thread_slots(tid));",
    f"        {T0}\n        self.slots.set(global.thread_slots(tid));\n        {T1}\n"
    f"        {emit('ClaimDone', ',\"tid\":{tid}')}")
sub("guard.rs", "EnterReadEpoch",
    "        publish_fence();\n        let curr_epoch = slot::epoch();\n",
    f"        publish_fence();\n        {T0}\n        let curr_epoch = slot::epoch();\n        {T1}\n"
    f"        {emit('EnterReadEpoch', ',\"epoch\":{curr_epoch}')}\n")
sub("guard.rs", "UpdLoadFirst",
    "        let list_lo = slots.first[index].load_lo();\n        if list_lo != 0 {\n            let first = slots.activate(index);",
    f"        {T0}\n        let list_lo = slots.first[index].load_lo();\n        {T1}\n"
    f"        {slot(OWN, 'UpdLoadFirst', ',\"first\":\"{}\"', 'crate::autospec::class(list_lo)')}\n"
    "        if list_lo != 0 {\n            let first = slots.activate(index);")
sub("guard.rs", "UpdReadEpoch, UpdStoreEra (after an activation)",
    "            curr_epoch = slot::epoch();\n"
    "            slots.epoch[index].store_lo(curr_epoch, Ordering::SeqCst);\n",
    f"            {T0}\n            curr_epoch = slot::epoch();\n            {T1}\n"
    f"            {slot(OWN, 'UpdReadEpoch', ',\"epoch\":{curr_epoch}')}\n"
    f"            {T0}\n            slots.epoch[index].store_lo(curr_epoch, Ordering::SeqCst); // activated\n            {T1}\n"
    f"            {slot(OWN, 'UpdStoreEra', ',\"era\":{curr_epoch}')}\n")
sub("guard.rs", "UpdStoreEra",
    "            slots.epoch[index].store_lo(curr_epoch, Ordering::SeqCst);\n",
    f"            {T0}\n            slots.epoch[index].store_lo(curr_epoch, Ordering::SeqCst); // empty\n            {T1}\n"
    f"            {slot(OWN, 'UpdStoreEra', ',\"era\":{curr_epoch}')}\n")
sub("guard.rs", "TransReadEpoch",
    "            curr_epoch = slot::epoch();\n            if curr_epoch == prev_epoch {",
    f"            {T0}\n            curr_epoch = slot::epoch();\n            {T1}\n"
    f"            {emit('TransReadEpoch', ',\"epoch\":{curr_epoch}')}\n"
    "            if curr_epoch == prev_epoch {")
sub("guard.rs", "LoadPtr",
    "\n        let ptr = data.load(Ordering::SeqCst);\n",
    f"\n        {T0}\n        let ptr = data.load(Ordering::SeqCst);\n        {T1}\n"
    f"        {emit('LoadPtr')}\n")
resub("guard.rs", "LoadEpoch",
      r"\n        let curr_epoch = slot::epoch\(\);\n(?=(?:\n|[ ]*//[^\n]*\n)*[ ]*if curr_epoch <= self\.cached_epoch\.get\(\))",
      f"\n        {T0}\n        let curr_epoch = slot::epoch();\n        {T1}\n"
      f"        {emit('LoadEpoch', ',\"epoch\":{curr_epoch}')}\n")
sub("guard.rs", "ColdStoreEra",
    "            slots.epoch[0].store_lo(curr_epoch, Ordering::SeqCst);",
    f"            {T0}\n            slots.epoch[0].store_lo(curr_epoch, Ordering::SeqCst);\n            {T1}\n"
    f"            {emit('ColdStoreEra', ',\"era\":{curr_epoch}')}")
sub("guard.rs", "ColdLoadPtr",
    "\n            let ptr = data.load(Ordering::SeqCst);\n",
    f"\n            {T0}\n            let ptr = data.load(Ordering::SeqCst);\n            {T1}\n"
    f"            {emit('ColdLoadPtr')}\n")
sub("guard.rs", "ColdReadEpoch",
    "\n            let e = slot::epoch();\n",
    f"\n            {T0}\n            let e = slot::epoch();\n            {T1}\n"
    f"            {emit('ColdReadEpoch', ',\"epoch\":{e}')}\n")
sub("guard.rs", "Unmodeled: escalation",
    "    fn escalate(&self) {\n",
    "    fn escalate(&self) {\n        crate::autospec::unmodeled(\"escalation\");\n")
sub("guard.rs", "Unmodeled: slow path",
    "    fn slow_path(&self, index: usize, tid: usize) {\n",
    "    fn slow_path(&self, index: usize, tid: usize) {\n        crate::autospec::unmodeled(\"helping slow path\");\n")

sub("guard.rs", "Unmodeled: help",
    "    fn help_thread(&self, helpee_tid: usize, index: usize, mytid: usize) {\n",
    "    fn help_thread(&self, helpee_tid: usize, index: usize, mytid: usize) {\n        crate::autospec::unmodeled(\"help\");\n")

# ---------------------------------------------------------------- guard.rs: births and the epoch
sub("guard.rs", "NodeNew",
    "        let cached = self.cached_birth_epoch.get();\n"
    "        if cached != 0 {\n"
    "            return cached;\n"
    "        }\n",
    f"        {T0}\n"
    "        let cached = self.cached_birth_epoch.get();\n"
    "        if cached != 0 {\n"
    f"            {T1}\n"
    f"            {emit('NodeNew', ',\"birth\":{cached}')}\n"
    "            return cached;\n"
    "        }\n")
sub("guard.rs", "NodeNew (the first birth)",
    "        let e = slot::epoch();\n        self.cached_birth_epoch.set(e);\n        e\n",
    f"        let e = slot::epoch();\n        {T1}\n        {emit('NodeNew', ',\"birth\":{e}')}\n"
    "        self.cached_birth_epoch.set(e);\n        e\n")
sub("guard.rs", "EpochAdvance",
    "        self.cached_birth_epoch.set(slot::advance_epoch());\n",
    f"        {T0}\n        let autospec_epoch = slot::advance_epoch();\n        {T1}\n"
    f"        {emit('EpochAdvance', ',\"epoch\":{autospec_epoch}')}\n"
    "        self.cached_birth_epoch.set(autospec_epoch);\n")
sub("guard.rs", "BirthRefresh",
    "        self.cached_birth_epoch.set(slot::epoch());\n",
    f"        {T0}\n        let autospec_epoch = slot::epoch();\n        {T1}\n"
    f"        {emit('BirthRefresh', ',\"epoch\":{autospec_epoch}')}\n"
    "        self.cached_birth_epoch.set(autospec_epoch);\n")

# ---------------------------------------------------------------- guard.rs: try_retire
sub("guard.rs", "ScanReadMax",
    "        let max_threads = global.max_threads();\n        let mut last = curr;\n",
    f"        {T0}\n        let max_threads = global.max_threads();\n        {T1}\n"
    f"        {emit('ScanReadMax', ',\"max\":{max_threads}')}\n        let mut last = curr;\n")
sub("guard.rs", "ScanFirst",
    "                let first_lo = slots.first[j].load_lo();\n"
    "                if first_lo == INVPTR as u64 {\n"
    "                    continue;\n"
    "                }\n"
    "                // Check seqno odd (in slow-path transition)\n",
    f"                {T0}\n                let first_lo = slots.first[j].load_lo();\n                {T1}\n"
    f"                {emit('ScanFirst', ',\"i\":{i},\"first\":\"{}\"', 'crate::autospec::class(first_lo)')}\n"
    "                if first_lo == INVPTR as u64 {\n"
    "                    continue;\n"
    "                }\n"
    "                // Check seqno odd (in slow-path transition)\n")
sub("guard.rs", "Unmodeled: a list word in a hand-over",
    "                if slots.first[j].load_hi() & 1 != 0 {\n                    continue;\n",
    "                if slots.first[j].load_hi() & 1 != 0 {\n"
    "                    crate::autospec::unmodeled(\"a slot in a hand-over\");\n                    continue;\n")
sub("guard.rs", "ScanEra",
    "                let epoch = slots.epoch[j].load_lo();\n"
    "                if !slot::era_covers(epoch, min_epoch) {\n"
    "                    continue;\n"
    "                }\n"
    "                // Check epoch seqno odd\n",
    f"                {T0}\n                let epoch = slots.epoch[j].load_lo();\n                {T1}\n"
    f"                {emit('ScanEra', ',\"i\":{i},\"covers\":{},\"min\":{min_epoch}', 'slot::era_covers(epoch, min_epoch)')}\n"
    "                if !slot::era_covers(epoch, min_epoch) {\n"
    "                    continue;\n"
    "                }\n"
    "                // Check epoch seqno odd\n")
sub("guard.rs", "Unmodeled: an era word in a hand-over",
    "                if slots.epoch[j].load_hi() & 1 != 0 {\n                    continue;\n",
    "                if slots.epoch[j].load_hi() & 1 != 0 {\n"
    "                    crate::autospec::unmodeled(\"a slot in a hand-over\");\n                    continue;\n")
sub("guard.rs", "Unmodeled: a helper slot in a scan",
    "            for j in hr_num..hr_num + 2 {\n"
    "                let first_lo = slots.first[j].load_lo();\n"
    "                if first_lo == INVPTR as u64 {\n"
    "                    continue;\n"
    "                }\n",
    "            for j in hr_num..hr_num + 2 {\n"
    "                let first_lo = slots.first[j].load_lo();\n"
    "                if first_lo == INVPTR as u64 {\n"
    "                    continue;\n"
    "                }\n"
    "                crate::autospec::unmodeled(\"a helper slot in a scan\");\n")
sub("guard.rs", "InsertCheckFirst",
    "            if slot_first_ref.load_lo() == INVPTR as u64 {\n",
    f"            {T0}\n            let autospec_left = slot_first_ref.load_lo() == INVPTR as u64;\n            {T1}\n"
    f"            {emit('InsertCheckFirst', ',\"i\":{slot_tid},\"left\":{autospec_left}')}\n"
    "            if autospec_left {\n")
sub("guard.rs", "InsertCheckEra",
    "            if !slot::era_covers(slot_epoch.load_lo(), min_epoch) {\n",
    f"            {T0}\n            let autospec_covers = slot::era_covers(slot_epoch.load_lo(), min_epoch);\n            {T1}\n"
    f"            {emit('InsertCheckEra', ',\"covers\":{autospec_covers}')}\n"
    "            if !autospec_covers {\n")
sub("guard.rs", "InsertExchange",
    "            let prev = slot_first_ref.exchange_lo(curr as u64, Ordering::AcqRel);\n",
    f"            {T0}\n            let prev = slot_first_ref.exchange_lo(curr as u64, Ordering::AcqRel);\n            {T1}\n"
    f"            {emit('InsertExchange', ',\"prev\":\"{}\"', 'crate::autospec::class(prev)')}\n")
sub("guard.rs", "InsertRollback",
    "                if slot_first_ref.compare_exchange_lo(curr as u64, INVPTR as u64) {\n"
    "                    // Undo succeeded - node removed from slot.\n",
    f"                {T0}\n                let autospec_ok = slot_first_ref.compare_exchange_lo(curr as u64, INVPTR as u64);\n                {T1}\n"
    f"                {emit('InsertRollback', ',\"ok\":{autospec_ok}')}\n"
    "                if autospec_ok {\n"
    "                    // Undo succeeded - node removed from slot.\n")
sub("guard.rs", "InsertLink",
    "                if unsafe {\n"
    "                    (*curr).next.compare_exchange(\n"
    "                        core::ptr::null_mut(),\n"
    "                        behind,\n"
    "                        Ordering::AcqRel,\n"
    "                        Ordering::Relaxed,\n"
    "                    )\n"
    "                }\n"
    "                .is_err()\n"
    "                {\n",
    f"                {T0}\n"
    "                let autospec_ok = unsafe {\n"
    "                    (*curr).next.compare_exchange(\n"
    "                        core::ptr::null_mut(),\n"
    "                        behind,\n"
    "                        Ordering::AcqRel,\n"
    "                        Ordering::Relaxed,\n"
    "                    )\n"
    "                }\n"
    "                .is_ok();\n"
    f"                {T1}\n"
    f"                {emit('InsertLink', ',\"ok\":{autospec_ok}')}\n"
    "                if !autospec_ok {\n")
sub("guard.rs", "InsertCheckTag, InsertUndo",
    "            if slot::era_left(slot_epoch.load_lo())\n"
    "                && slot_first_ref.compare_exchange_lo(curr as u64, INVPTR as u64)\n"
    "            {\n",
    f"            {T0}\n            let autospec_left = slot::era_left(slot_epoch.load_lo());\n            {T1}\n"
    f"            {emit('InsertCheckTag', ',\"left\":{autospec_left}')}\n"
    "            if autospec_left && {\n"
    f"                {T0}\n                let autospec_ok = slot_first_ref.compare_exchange_lo(curr as u64, INVPTR as u64);\n                {T1}\n"
    f"                {emit('InsertUndo', ',\"ok\":{autospec_ok}')}\n"
    "                autospec_ok\n"
    "            } {\n")
sub("guard.rs", "InsertAdjust",
    "        let old = unsafe { (*refs).refs_or_next.fetch_add(adjs, Ordering::AcqRel) };\n",
    f"        {T0}\n        let old = unsafe {{ (*refs).refs_or_next.fetch_add(adjs, Ordering::AcqRel) }};\n        {T1}\n"
    f"        {emit('InsertAdjust', ',\"refs\":{}', 'old.wrapping_add(adjs)')}\n")

# ---------------------------------------------------------------- reclaim.rs: traverse
sub("reclaim.rs", "Unmodeled: a refs-node in a list",
    "            // Terminal refs-node case\n",
    "            // Terminal refs-node case\n            crate::autospec::unmodeled(\"a refs-node in a slot list\");\n")
sub("reclaim.rs", "TravSwap",
    "        next = unsafe {\n"
    "            (*curr)\n"
    "                .next\n"
    "                .swap(INVPTR as *mut RetiredNode, Ordering::AcqRel)\n"
    "        };\n",
    f"        {T0}\n"
    "        next = unsafe {\n"
    "            (*curr)\n"
    "                .next\n"
    "                .swap(INVPTR as *mut RetiredNode, Ordering::AcqRel)\n"
    "        };\n"
    f"        {T1}\n"
    f"        {emit('TravSwap', ',\"last\":{}', 'next.is_null()')}\n")
sub("reclaim.rs", "TravDec",
    "        let refs = unsafe { (*curr).batch_link.load(Ordering::Relaxed) };\n"
    "        let old = unsafe { (*refs).refs_or_next.fetch_sub(1, Ordering::AcqRel) };\n",
    "        let refs = unsafe { (*curr).batch_link.load(Ordering::Relaxed) };\n"
    f"        {T0}\n        let old = unsafe {{ (*refs).refs_or_next.fetch_sub(1, Ordering::AcqRel) }};\n        {T1}\n"
    f"        {emit('TravDec', ',\"free\":{}', 'old == 1')}\n")

# ---------------------------------------------------------------- the number of thread IDs
pages = os.environ.get("PAGES")  # unset or empty: as many as the code has
if pages:
    sub("slot.rs", "PAGES", "const MAX_PAGES: usize = 512;", f"const MAX_PAGES: usize = {int(pages)};")
sub("slot.rs", "MAX_THREADS",
    "const MAX_THREADS: usize = MAX_PAGES * SLOTS_PER_PAGE;",
    "pub(crate) const MAX_THREADS: usize = MAX_PAGES * SLOTS_PER_PAGE;")

# ---------------------------------------------------------------- seeded defects
DEFECTS = {
    # A group's bytes are not zeroed before its words are written: the bytes between the
    # words keep what the allocator left.
    "no_zero": [("slot.rs", "            at.write_bytes(0, 1);\n", "")],
    # The last group of a page is never written.
    "short_page": [("slot.rs", "        for i in 0..SLOTS_PER_PAGE {\n", "        for i in 0..SLOTS_PER_PAGE - 1 {\n")],
    # An ID is handed out before its page is published.
    "id_before_page": [
        ("slot.rs", "            self.ensure_page(page_idx);\n", ""),
        ("slot.rs", "            if autospec_ok {\n                return Some(current);\n",
         "            if autospec_ok {\n                self.ensure_page(page_idx);\n                return Some(current);\n"),
    ],
    # What the code did before (../confirmed-bugs.md). D-1: a pin that found no ID left keeps
    # the pin count it raised.
    "pin_count_kept": [("guard.rs", "        self.pin_count.set(0);\n        slot::exhausted()\n", "        slot::exhausted()\n")],
    # D-2: the exit ends the section of a guard that is live.
    "exit_ends_section": [
        ("guard.rs", "        if self.pin_count.get() > 0 {\n            return self.exit_held();\n        }\n",
         "        self.pin_count.set(0);\n"),
    ],
    # D-7: an exit leaves the handle marked as owing one, and nothing runs an owed exit but the
    # drop of a guard.
    "exit_stays_owed": [
        ("guard.rs", "        // marked meanwhile (`try_claim`).\n        self.late.set(false);\n",
         "        // marked meanwhile (`try_claim`).\n"),
        ("guard.rs", "        if self.late.get() {\n            self.exit_owed();\n        }\n",
         "        if false {\n            self.exit_owed();\n        }\n"),
    ],
    # D-8: the exit gives the ID back under a guard that a destructor it ran keeps.
    "exit_drops_kept": [
        ("guard.rs", "        if self.pin_count.get() > 0 {\n            self.late.set(true);\n            return;\n        }\n", ""),
    ],
    # D-9: the drop of the last guard inside a reclamation runs the exit it owes there.
    "exit_inside": [
        ("guard.rs", "        if self.in_reclaim.get() {\n            let first = self.leave_slot();\n"
                     "            self.leave_cold(first);\n            return;\n        }\n", ""),
    ],
    # The exit of a thread with no ID does not place what the thread retired.
    "noid_exit_skips": [("guard.rs", "                self.place_all(None);\n", "")],
}
defect = sys.argv[3] if len(sys.argv) > 3 else None
if defect:
    if defect not in DEFECTS:
        sys.exit(f"instrument.py: unknown defect {defect}: {', '.join(DEFECTS)}")
    for name, old, new in DEFECTS[defect]:
        sub(name, f"defect {defect}", old, new)

for name, s in files.items():
    (dst / "src" / name).write_text(s)
print(f"instrumented copy at {dst}" + (f", with the seeded defect {defect}" if defect else ""))
