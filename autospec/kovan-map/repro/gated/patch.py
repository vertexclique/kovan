#!/usr/bin/env python3
"""patch.py <kovan-map crate> <copy> [release]: a private copy of kovan-map with one stop added to
the hopscotch map's `place`, between its finding a slot free and its claim of that slot: the
interleaving of D-11 (../../confirmed-bugs.md) is a few instructions wide in an unmodified build.
The stop is a function of the thread that runs it, so it orders no two threads. The claim's
compare-exchange acquires as well as releases since the fix; with `release` it only releases,
as at the revision checked. Each edit has to match once."""
import shutil, sys

src, dst = sys.argv[1], sys.argv[2]
shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))


def edit(name, old, new):
    path = f"{dst}/src/{name}"
    text = open(path).read()
    if text.count(old) != 1:
        sys.exit(f"patch.py: {name}: expected one match, found {text.count(old)}: {old!r}")
    open(path, "w").write(text.replace(old, new))


FREE = "            if table.looks_free(home.idx + offset, guard)\n"
edit("hopscotch/displace.rs", FREE, FREE + "                && crate::autospec_gate::between()\n")
if sys.argv[3:] == ["release"]:
    CLAIM = """        let linked = table.get_bucket(home.idx + offset).replace(
            Word::free(),
            word,
            Ordering::AcqRel,
"""
    edit("hopscotch/displace.rs", CLAIM, CLAIM.replace("Ordering::AcqRel", "Ordering::Release"))
elif sys.argv[3:]:
    sys.exit(__doc__)

with open(f"{dst}/src/lib.rs", "a") as lib:
    lib.write('''
/// A stop in the hopscotch map's `place` for one reproduction of the Specular run
/// (`autospec/kovan-map/repro/gated`). Not part of kovan-map.
#[doc(hidden)]
pub mod autospec_gate {
    extern crate std;
    use core::cell::Cell;

    std::thread_local! {
        /// What the thread does the next time it has found a slot free and not yet claimed it.
        pub static BETWEEN: Cell<Option<fn()>> = const { Cell::new(None) };
    }

    pub(crate) fn between() -> bool {
        if let Some(stop) = BETWEEN.take() {
            stop();
        }
        true
    }
}
''')
