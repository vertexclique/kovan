#!/usr/bin/env python3
"""instrument.py <kovan-stm crate> <copy> [defect]: a private copy of the kovan-stm crate
that records a trace event at each operation the model of autospec/kovan-stm/spec/base.tla
has an action for. With a defect named (DEFECTS below), the copy also carries that seeded
defect: a negative control, whose traces the validation has to refuse.

The crate in the repository is not changed. Every hook is one text replacement below,
named by the event it records; a replacement whose text is not found exactly once stops
the script, so a change of the code under test cannot go unnoticed.
"""
import shutil, sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
if dst.exists():
    shutil.rmtree(dst)
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
here = Path(__file__).resolve().parent
shutil.copy(here / "autospec.rs", dst / "src" / "autospec.rs")

T0 = "crate::autospec::pause(); let autospec_t0 = crate::autospec::now();"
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

def fields(fmt, args):
    return 'format_args!("%s"%s)' % (fmt.replace('"', '\\"'), (", " + args) if args else "")

def emit(event, fmt="", args=""):
    return f'crate::autospec::emit("{event}", autospec_t0, autospec_t1, {fields(fmt, args)});'

def op(event, fmt="", args=""):
    return f'crate::autospec::op("{event}", {fields(fmt, args)});'

def addr(atomic):
    return f"core::ptr::from_ref({atomic}) as usize"

# ---------------------------------------------------------------- seeded defects
# Applied to the code as it is in the repository, before the hooks.
T = "transaction.rs"
DEFECTS = {
    # a commit that meets a held lock keeps the locks it has (what 0f88841 repaired)
    "keep_locks": [(T, "                    unlock(write_set.range(..*id).map(|(_, e)| e));\n", "")],
    # a commit does not look at what it read and does not store
    "skip_validation": [(T, "            if locked || ver > entry.version {\n",
                            "            if false && (locked || ver > entry.version) {\n")],
    # a commit does not compare the version it locked with the one it read
    "no_lock_check": [(T, "                if current > read_entry.version {\n",
                          "                if false && current > read_entry.version {\n")],
    # a load does not compare the version with the transaction's read version
    "no_read_check": [(T, "        if locked || version > self.read_version {\n", "        if locked {\n")],
    # a load does not look at the word again
    "no_post_check": [(T, "        if locked_after || version_after != version {\n",
                          "        if false && (locked_after || version_after != version) {\n")],
    # a commit unlocks a variable before it swaps the node
    "publish_first": [(T, "        // Release: a reader that sees the new version sees the new node.\n"
                          "        var.version_lock.store(version, Ordering::Release);\n", ""),
                      (T, "        // SAFETY: a fresh node, published here once.\n",
                          "        var.version_lock.store(version, Ordering::Release);\n"
                          "        // SAFETY: a fresh node, published here once.\n")],
    # a commit does not mark the transaction committed, so its drop runs the rollback hooks
    "rollback_too": [(T, "        self.committed = true; // Disable rollback hooks in Drop\n", "")],
}
if len(sys.argv) > 3:
    if sys.argv[3] not in DEFECTS:
        sys.exit(f"instrument.py: no defect {sys.argv[3]}; there are {', '.join(DEFECTS)}")
    for name, old, new in DEFECTS[sys.argv[3]]:
        sub(name, "defect", old, new)

# ---------------------------------------------------------------- lib.rs, node.rs
sub("lib.rs", "module", "mod errors;\n", "pub mod autospec;\nmod errors;\n")
sub("node.rs", "node number", "    pub(crate) data: T,\n}\n",
    "    pub(crate) data: T,\n    pub(crate) autospec_node: u64,\n}\n")
sub("node.rs", "node number", "            data,\n        }\n", "            data,\n            autospec_node: 0,\n        }\n")

# ---------------------------------------------------------------- the begin and the loads
sub(T, "Begin", "            read_version: stm.global_clock.load(Ordering::Acquire),\n",
    f"""            read_version: {{
                {T0}
                let autospec_rv = stm.global_clock.load(Ordering::Acquire);
                {T1}
                {emit('Begin', ',"engine":{},"rv":{autospec_rv}', "core::ptr::from_ref(stm) as usize")}
                autospec_rv
            }},
""")
for event, old in [("LoadWord", "let (locked, version) = tvar.0.load_version_lock();"),
                   ("LoadAgain", "let (locked_after, version_after) = tvar.0.load_version_lock();")]:
    names = "locked", "version"
    if event == "LoadAgain":
        names = "locked_after", "version_after"
    sub(T, event, f"        {old}\n",
        f"""        {T0}
        {old}
        {T1}
        {emit(event, ',"x":{},{}', f"{addr('&tvar.0.version_lock')}, crate::autospec::Word({names[1]} | u64::from({names[0]}))")}
""")
sub(T, "LoadPtr", "        let shared = tvar.0.data.load(Ordering::Acquire, self.guard);\n",
    f"""        {T0}
        let shared = tvar.0.data.load(Ordering::Acquire, self.guard);
        {T1}
        // SAFETY: the transaction's guard protects what it loads.
        let autospec_node = unsafe {{ shared.as_ref() }}.map_or(0, |n| n.autospec_node);
        {emit('LoadPtr', ',"x":{},"node":{autospec_node}', addr('&tvar.0.version_lock'))}
""")

# ---------------------------------------------------------------- the commit
sub(T, "Commit (read-only)", "                hook();\n            }\n            return true;\n",
    f"""                hook();
            }}
            {op('Commit', ',"ws":[]')}
            return true;
""")
sub(T, "Commit", "        // 1. Acquire Locks\n",
    f"""        {op('Commit', ',"ws":{}', "crate::autospec::list(write_set.values().map(|e| core::ptr::from_ref(e.lock()) as usize))")}
        // 1. Acquire Locks
""")
sub(T, "LockLoad", "            let mut current = lock_atomic.load(Ordering::Acquire);\n",
    f"""            {T0}
            let mut current = lock_atomic.load(Ordering::Acquire);
            {T1}
            {emit('LockLoad', ',"x":{},{}', f"{addr('lock_atomic')}, crate::autospec::Word(current)")}
""")
sub(T, "LockCas", """                match lock_atomic.compare_exchange_weak(
                    current,
                    current | 1,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
""", f"""                {T0}
                let autospec_cas = lock_atomic.compare_exchange_weak(
                    current,
                    current | 1,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                );
                {T1}
                let (Ok(autospec_word) | Err(autospec_word)) = autospec_cas;
                {emit('LockCas', ',"x":{},"want":{current},"won":{},{}',
                      f"{addr('lock_atomic')}, autospec_cas.is_ok(), crate::autospec::Word(autospec_word)")}
                match autospec_cas {{
""")
sub(T, "AbortUnlock", "        entry.lock().fetch_and(!1, Ordering::Release);\n",
    f"""        {T0}
        let autospec_word = entry.lock().fetch_and(!1, Ordering::Release);
        {T1}
        {emit('AbortUnlock', ',"x":{},{}', f"{addr('entry.lock()')}, crate::autospec::Word(autospec_word)")}
""")
sub(T, "ClockBump", "        let global_ver = self.stm.global_clock.fetch_add(2, Ordering::AcqRel);\n",
    f"""        {T0}
        let global_ver = self.stm.global_clock.fetch_add(2, Ordering::AcqRel);
        {T1}
        {emit('ClockBump', ',"old":{global_ver}')}
""")
sub(T, "Validate", "                let val = lock.load(std::sync::atomic::Ordering::Acquire);\n",
    f"""                {T0}
                let val = lock.load(std::sync::atomic::Ordering::Acquire);
                {T1}
                {emit('Validate', ',"x":{},{}', f"{addr('lock')}, crate::autospec::Word(val)")}
""")
sub(T, "node number", "        let node = alloc_node(StmNode::new(value));\n",
    """        let autospec_new = crate::autospec::node();
        let mut autospec_value = StmNode::new(value);
        autospec_value.autospec_node = autospec_new;
        let node = alloc_node(autospec_value);
""")
sub(T, "Swap", """        let old = var
            .data
            .swap(unsafe { Shared::from_raw(node) }, Ordering::AcqRel, &guard);
""", f"""        {T0}
        let old = var
            .data
            .swap(unsafe {{ Shared::from_raw(node) }}, Ordering::AcqRel, &guard);
        {T1}
        // SAFETY: this commit unlinked the node and has not retired it yet.
        let autospec_old = unsafe {{ old.as_ref() }}.map_or(0, |n| n.autospec_node);
        {emit('Swap', ',"x":{},"old":{autospec_old},"new":{autospec_new}', addr('&var.version_lock'))}
""")
sub(T, "Retire", "            unsafe { retire_node(old.as_raw()) };\n",
    f"""            {op('Retire', ',"x":{},"node":{autospec_old}', addr('&var.version_lock'))}
            unsafe {{ retire_node(old.as_raw()) }};
""")
sub(T, "Unlock", "        var.version_lock.store(version, Ordering::Release);\n",
    f"""        {T0}
        var.version_lock.store(version, Ordering::Release);
        {T1}
        {emit('Unlock', ',"x":{},"ver":{version}', addr('&var.version_lock'))}
""")

# ---------------------------------------------------------------- the ends
sub(T, "CommitEnd", "        for hook in post_commit_hooks {\n            hook();\n        }\n\n        true\n",
    f"""        for hook in post_commit_hooks {{
            hook();
        }}
        {op('CommitEnd')}

        true
""")
sub(T, "AbortEnd", "            for hook in hooks {\n                hook();\n            }\n",
    f"""            for hook in hooks {{
                hook();
            }}
            {op('AbortEnd')}
""")

for name, s in files.items():
    (dst / "src" / name).write_text(s)
print(f"instrumented copy of {src.name} in {dst.name}" + (f", with the defect {sys.argv[3]}" if len(sys.argv) > 3 else ""))
