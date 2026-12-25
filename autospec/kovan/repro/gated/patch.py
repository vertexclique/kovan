#!/usr/bin/env python3
"""patch.py <kovan crate> <copy>: a private copy of the kovan crate with one stop added to
the claim of a thread ID, between its load of a word of released IDs and its claim of a bit
of that word.
A test arms the stop to hold one claim there while other threads release and claim IDs:
the interleaving of entry 6 of ../../confirmed-bugs.md, which is a few instructions wide
in an unmodified build. Nothing else of the crate changes. Each edit has to match once."""
import shutil, sys

src, dst = sys.argv[1], sys.argv[2]
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))

def edit(name, old, new):
    path = f"{dst}/src/{name}"
    text = open(path).read()
    if text.count(old) != 1:
        sys.exit(f"patch.py: {name}: expected one match, found {text.count(old)}: {old!r}")
    open(path, "w").write(text.replace(old, new))

LOAD = "            let mut seen = word.load(Ordering::Relaxed);\n"
edit("slot.rs", LOAD, LOAD + "            crate::autospec_gate::after_load(seen);\n")

lib = open(f"{dst}/src/lib.rs").read()
open(f"{dst}/src/lib.rs", "w").write(lib + '''
/// A stop in the claim of a thread ID, between its load of a word of released IDs and its
/// claim of a bit of that word, for one reproduction of the Specular run
/// (`autospec/kovan/repro/gated`).
/// Not part of kovan.
#[doc(hidden)]
pub mod autospec_gate {
    use core::sync::atomic::{AtomicUsize, Ordering};

    /// 0: off. 1: armed. 2: a claim that saw a released ID is stopped. 3: it goes on.
    pub static STATE: AtomicUsize = AtomicUsize::new(0);

    pub(crate) fn after_load(seen: u64) {
        if seen != 0
            && STATE
                .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            while STATE.load(Ordering::SeqCst) != 3 {
                core::hint::spin_loop();
            }
        }
    }
}
''')
