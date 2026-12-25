#!/usr/bin/env python3
"""instrument.py <kovan-map crate> <copy> [defect]: a private copy of the kovan-map crate that
records a trace event at each operation the models under autospec/kovan-map/spec have an action
for. With a defect named (DEFECTS of hooks_chained.py and hooks_hopscotch.py), the copy also
carries that seeded defect: a negative control, whose traces the validation has to refuse.

The crate in the repository is not changed. Every hook is one text replacement, named by the
event it records; a replacement whose text is not found exactly once stops the script, so a
change of the code under test cannot go unnoticed.
"""
import shutil, sys
from pathlib import Path

T0 = "let autospec_t0 = crate::autospec::now();"
T1 = "let autospec_t1 = crate::autospec::now();"
PLANTED = "crate::autospec::planted();"             # where a seeded defect acts


def emit(event, fields="", args=""):
    """The statement that records `event` with the interval T0 and T1 opened and closed."""
    fmt = 'format_args!("%s"%s)' % (fields.replace('"', '\\"'), (", " + args) if args else "")
    return f'crate::autospec::emit("{event}", autospec_t0, autospec_t1, {fmt});'


class Copy:
    """The files of the copy, changed by exact replacements."""

    def __init__(self, root):
        self.root, self.files = root, {}

    def text(self, name):
        if name not in self.files:
            self.files[name] = (self.root / "src" / name).read_text()
        return self.files[name]

    def sub(self, name, event, old, new, times=1):
        n = self.text(name).count(old)
        if n != times:
            sys.exit(f"instrument.py: {name}: {event}: found {n} times, expected {times}:\n{old}")
        self.files[name] = self.files[name].replace(old, new)

    def write(self):
        for name, text in self.files.items():
            (self.root / "src" / name).write_text(text)


if __name__ == "__main__":
    import hooks_chained, hooks_hopscotch

    src, dst = Path(sys.argv[1]), Path(sys.argv[2])
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("target"))
    shutil.copy(Path(__file__).resolve().parent / "autospec.rs", dst / "src" / "autospec.rs")
    copy = Copy(dst)
    copy.sub("lib.rs", "module", "mod hashmap;\n", "#[allow(missing_docs)]\npub mod autospec;\nmod hashmap;\n")
    hooks_chained.apply(copy)
    hooks_hopscotch.apply(copy)
    defect = sys.argv[3] if len(sys.argv) > 3 else None
    defects = {**hooks_chained.DEFECTS, **hooks_hopscotch.DEFECTS}
    if defect:
        if defect not in defects:
            sys.exit(f"instrument.py: unknown defect {defect}: {', '.join(defects)}")
        for name, old, new in defects[defect]:
            copy.sub(name, f"defect {defect}", old, new)
    copy.write()
    print(f"instrumented copy at {dst}" + (f", with the seeded defect {defect}" if defect else ""))
