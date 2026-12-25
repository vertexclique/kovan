"""The hooks of the chained HashMap: hashmap.rs and hashmap/*.rs. Each event is a step of
spec/chained (its name is the action's, or says which actions it stands for); what each one
carries is in spec/instrumentation-spec.md."""
from instrument import PLANTED, T0, T1, emit

TOP, WALK, COND = "hashmap.rs", "hashmap/walk.rs", "hashmap/conditional.rs"
RESIZE, ITER, NODE = "hashmap/resize.rs", "hashmap/iter.rs", "hashmap/node.rs"

HERE = "crate::hashmap::node::"
WORD = ",{}"                           # a link word: `to`, the node it names, and `fl`, its flags


def word(w):
    return f"{HERE}AutospecWord({w})"


def cas(event, fields="", args=""):
    """The event of a compare-exchange whose result is in `autospec_got`: whether it took the
    word, and the word it found."""
    return emit(event, fields + ',"ok":{},{}',
                f"{args}autospec_got.is_ok(), " + word(f"{HERE}autospec_seen(&autospec_got)"))


def apply(c):
    # ------------------------------------------------------------ node.rs
    c.sub(NODE, "a link word",
          """/// `word` with `flags` set.
""",
          """/// autospec: a link word as fields.
pub(super) struct AutospecWord<K, V>(pub(super) *mut Node<K, V>);

impl<K, V> core::fmt::Display for AutospecWord<K, V> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "\\"to\\":{},\\"fl\\":{}", ptr(self.0).addr(), self.0.addr() & FLAGS)
    }
}

/// autospec: the word a compare-exchange found, whether it took it or not.
pub(super) fn autospec_seen<K, V>(
    of: &Result<Shared<'_, Node<K, V>>, Shared<'_, Node<K, V>>>,
) -> *mut Node<K, V> {
    match of {
        Ok(word) | Err(word) => word.as_raw(),
    }
}

/// `word` with `flags` set.
""")

    # ------------------------------------------------------------ hashmap.rs
    # insert and claim link a new key's node with the same text.
    c.sub(TOP, "Link",
          """                    match tail.compare_exchange(
                        word(core::ptr::null_mut()),
                        word(node),
                        Ordering::Release,
                        Ordering::Relaxed,
                        &guard,
                    ) {
""",
          f"""                    {T0}
                    let autospec_got = tail.compare_exchange(
                        word(core::ptr::null_mut()),
                        word(node),
                        Ordering::Release,
                        Ordering::Relaxed,
                        &guard,
                    );
                    {T1}
                    {cas("Link", ',"node":{}', "node.addr(), ")}
                    match autospec_got {{
""", times=2)
    c.sub(TOP, "MarkReplace",
          """                    match old.next.compare_exchange(
                        word(next),
                        word(with(node, MARK)),
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                        &guard,
                    ) {
""",
          f"""                    {T0}
                    let autospec_got = old.next.compare_exchange(
                        word(next),
                        word(with(node, MARK)),
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                        &guard,
                    );
                    {T1}
                    {cas("MarkReplace", ',"node":{}', "node.addr(), ")}
                    match autospec_got {{
""")
    c.sub(TOP, "ReadOwn",
          "        match self.claim(key, value, V::clone) {\n",
          f"""        match self.claim(key, value, |linked: &V| {{
            {T0}
            let own = linked.clone();
            {T1}
            {emit("ReadOwn", ',"val":{}', "crate::autospec::num(&own)")}
            own
        }}) {{
""")
    c.sub(TOP, "CountIn",
          "        let count = table.count().fetch_add(1, Ordering::Relaxed) + 1;\n",
          f"""        {T0}
        let count = table.count().fetch_add(1, Ordering::Relaxed) + 1;
        {T1}
        {emit("CountIn", ',"count":{count}')}
""")
    c.sub(TOP, "Unlink, UnlinkRetire",
          """        if prev
            .compare_exchange(
                word(raw),
                word(succ),
                Ordering::AcqRel,
                Ordering::Relaxed,
                guard,
            )
            .is_ok()
        {
            // SAFETY: this CAS unlinked it, so no other thread retires it and no link names it
            // again; a walker that loaded it holds a guard that keeps it. Node is #[repr(C)]
            // with its RetiredNode at offset 0.
            unsafe { retire_node(raw) };
""",
          f"""        {T0}
        let autospec_got = prev.compare_exchange(
            word(raw),
            word(succ),
            Ordering::AcqRel,
            Ordering::Relaxed,
            guard,
        );
        {T1}
        {cas("Unlink")}
        if autospec_got.is_ok() {{
            // SAFETY: this CAS unlinked it, so no other thread retires it and no link names it
            // again; a walker that loaded it holds a guard that keeps it. Node is #[repr(C)]
            // with its RetiredNode at offset 0.
            {T0}
            unsafe {{ retire_node(raw) }};
            {T1}
            {emit("UnlinkRetire", ',"node":{}', "raw.addr()")}
""")

    # ------------------------------------------------------------ walk.rs
    c.sub(WALK, "FindTable, FindHead",
          """            let table = self.table_ref(guard);
            let mut prev: &'g Atomic<Node<K, V>> = table.bucket(table.bucket_index(hash));
            // Acquire: pairs with the release that linked the node, so its fields are visible.
            let head = prev.load(Ordering::Acquire, guard).as_raw();
""",
          f"""            {T0}
            let table = self.table_ref(guard);
            {T1}
            {emit("FindTable", ',"tab":{}', "table.as_raw().addr()")}
            let mut prev: &'g Atomic<Node<K, V>> = table.bucket(table.bucket_index(hash));
            // Acquire: pairs with the release that linked the node, so its fields are visible.
            {T0}
            let head = prev.load(Ordering::Acquire, guard).as_raw();
            {T1}
            {emit("FindHead", WORD, word("head"))}
""")
    c.sub(WALK, "FindNext",
          """                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                if is_frozen(next) {
""",
          f"""                {T0}
                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                {T1}
                {emit("FindNext", ',"node":{}' + WORD, "cur.addr(), " + word("next"))}
                if is_frozen(next) {{
""")
    c.sub(WALK, "FindSnip",
          """                    if prev
                        .compare_exchange(
                            word(cur),
                            word(succ),
                            Ordering::AcqRel,
                            Ordering::Relaxed,
                            guard,
                        )
                        .is_err()
                    {
""",
          f"""                    {T0}
                    let autospec_got = prev.compare_exchange(
                        word(cur),
                        word(succ),
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                        guard,
                    );
                    {T1}
                    {cas("FindSnip")}
                    if autospec_got.is_err() {{
""")
    c.sub(WALK, "FindRetire",
          "                    unsafe { retire_node(cur) };\n",
          f"""                    {T0}
                    unsafe {{ retire_node(cur) }};
                    {T1}
                    {emit("FindRetire", ',"node":{}', "cur.addr()")}
""")
    c.sub(WALK, "LookTable, LookHead",
          """            let table = self.table_ref(guard);
            let mut prev: &'g Atomic<Node<K, V>> = table.bucket(table.bucket_index(hash));
            let mut cur = ptr(prev.load(Ordering::Acquire, guard).as_raw());
""",
          f"""            {T0}
            let table = self.table_ref(guard);
            {T1}
            {emit("LookTable", ',"tab":{}', "table.as_raw().addr()")}
            let mut prev: &'g Atomic<Node<K, V>> = table.bucket(table.bucket_index(hash));
            {T0}
            let autospec_head = prev.load(Ordering::Acquire, guard).as_raw();
            {T1}
            {emit("LookHead", WORD, word("autospec_head"))}
            let mut cur = ptr(autospec_head);
""")
    c.sub(WALK, "LookNext",
          """                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                if !is_marked(next) {
""",
          f"""                {T0}
                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                {T1}
                {emit("LookNext", ',"node":{}' + WORD, "cur.addr(), " + word("next"))}
                if !is_marked(next) {{
""")
    c.sub(WALK, "Check (LookCheck, IterCheck)",
          "    let w = prev.load(Ordering::Acquire, guard).as_raw();\n",
          f"""    {T0}
    let w = prev.load(Ordering::Acquire, guard).as_raw();
    {T1}
    {emit("Check", WORD, word("w"))}
""")

    # ------------------------------------------------------------ iter.rs
    c.sub(ITER, "IterTable",
          """        let guard = pin();
        let table = self.table_ref(&guard);
        Iter {
""",
          f"""        let guard = pin();
        {T0}
        let table = self.table_ref(&guard);
        {T1}
        {emit("IterTable", ',"tab":{}', "table.as_raw().addr()")}
        Iter {{
""")
    c.sub(ITER, "IterHead",
          "            let mut cur = ptr(prev.load(Ordering::Acquire, guard).as_raw());\n",
          f"""            {T0}
            let autospec_head = prev.load(Ordering::Acquire, guard).as_raw();
            {T1}
            {emit("IterHead", WORD, word("autospec_head"))}
            let mut cur = ptr(autospec_head);
""")
    c.sub(ITER, "IterNext",
          """                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                if !is_marked(next) {
""",
          f"""                {T0}
                let next = node.next.load(Ordering::Acquire, guard).as_raw();
                {T1}
                {emit("IterNext", ',"node":{}' + WORD, "cur.addr(), " + word("next"))}
                if !is_marked(next) {{
""")
    c.sub(ITER, "Yield",
          "                return Some((node.key.clone(), node.value.clone()));\n",
          """                let entry = (node.key.clone(), node.value.clone());
                crate::autospec::op(
                    "Yield",
                    format_args!(
                        ",\\"k\\":{},\\"val\\":{}",
                        crate::autospec::num(&entry.0),
                        crate::autospec::num(&entry.1)
                    ),
                );
                return Some(entry);
""")

    # ------------------------------------------------------------ conditional.rs
    c.sub(COND, "MarkRemove",
          """                if node
                    .next
                    .compare_exchange(
                        word(next),
                        word(with(next, MARK)),
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                        &guard,
                    )
                    .is_err()
                {
""",
          f"""                {T0}
                let autospec_got = node.next.compare_exchange(
                    word(next),
                    word(with(next, MARK)),
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                    &guard,
                );
                {T1}
                {cas("MarkRemove")}
                if autospec_got.is_err() {{
""")
    c.sub(COND, "CountOut",
          "        let remaining = table.count().fetch_sub(1, Ordering::Relaxed) - 1;\n",
          f"""        {T0}
        let remaining = table.count().fetch_sub(1, Ordering::Relaxed) - 1;
        {T1}
        {emit("CountOut", ',"count":{remaining}')}
""")
    c.sub(COND, "HoldTake",
          """        link.compare_exchange(
            word(word_now),
            word(with(word_now, HELD)),
            Ordering::Acquire,
            Ordering::Relaxed,
            guard,
        )
        .ok()
""",
          f"""        {T0}
        let autospec_got = link.compare_exchange(
            word(word_now),
            word(with(word_now, HELD)),
            Ordering::Acquire,
            Ordering::Relaxed,
            guard,
        );
        {T1}
        {cas("HoldTake")}
        autospec_got.ok()
""")
    c.sub(COND, "HeldWrite (HeldRemove, HeldReplace, HeldLink)",
          "        self.link.store(word(decided), Ordering::Release);\n",
          f"""        {T0}
        self.link.store(word(decided), Ordering::Release);
        {T1}
        {emit("HeldWrite", WORD, word("decided"))}
""")
    c.sub(COND, "HeldRefuse",
          "        self.link.store(word(self.word), Ordering::Release);\n",
          f"""        {T0}
        self.link.store(word(self.word), Ordering::Release);
        {T1}
        {emit("HeldRefuse", WORD, word("self.word"))}
""")

    # ------------------------------------------------------------ resize.rs
    c.sub(RESIZE, "WaitForResize",
          """        while self.resizing.load(Ordering::Acquire) {
            spin_hint();
        }
""",
          f"""        loop {{
            {T0}
            let autospec_busy = self.resizing.load(Ordering::Acquire);
            {T1}
            if !autospec_busy {{
                {emit("WaitForResize")}
                break;
            }}
            spin_hint();
        }}
""")
    c.sub(RESIZE, "ResizeLatch",
          """        if self
            .resizing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
""",
          f"""        {T0}
        let autospec_ok = self
            .resizing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok();
        {T1}
        {emit("ResizeLatch", ',"ok":{autospec_ok}')}
        if !autospec_ok {{
""")
    c.sub(RESIZE, "ResizeTable",
          """        let old = self.table_ref(&guard);
        if old.capacity() != new_capacity {
""",
          f"""        {T0}
        let old = self.table_ref(&guard);
        {T1}
        {emit("ResizeTable", ',"tab":{}', "old.as_raw().addr()")}
        if old.capacity() != new_capacity {{
""")
    c.sub(RESIZE, "ClearLatch, ResizeTable (a clear)",
          """        while self
            .resizing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            spin_hint();
        }
        let guard = pin();
        let old = self.table_ref(&guard);
""",
          f"""        loop {{
            {T0}
            let autospec_ok = self
                .resizing
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok();
            {T1}
            if autospec_ok {{
                {emit("ClearLatch")}
                break;
            }}
            spin_hint();
        }}
        let guard = pin();
        {T0}
        let old = self.table_ref(&guard);
        {T1}
        {emit("ResizeTable", ',"tab":{}', "old.as_raw().addr()")}
""")
    c.sub(RESIZE, "Unlatch",
          """        drop(guard);
        self.resizing.store(false, Ordering::Release);
""",
          f"""        drop(guard);
        {T0}
        self.resizing.store(false, Ordering::Release);
        {T1}
        {emit("Unlatch")}
""", times=2)
    c.sub(RESIZE, "FreezeLoad",
          """            let w = link.load(Ordering::Acquire, guard).as_raw();
            if is_frozen(w) {
                return w;
            }
            if is_held(w) {
                spin_hint();
                continue;
            }
""",
          f"""            {T0}
            let w = link.load(Ordering::Acquire, guard).as_raw();
            {T1}
            // A load that finds the link held is a wait: no event.
            if !is_held(w) || is_frozen(w) {{
                {emit("FreezeLoad", WORD, word("w"))}
            }}
            if is_frozen(w) {{
                return w;
            }}
            if is_held(w) {{
                spin_hint();
                continue;
            }}
""")
    c.sub(RESIZE, "FreezeCas",
          """            if link
                .compare_exchange(
                    word(w),
                    word(frozen),
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                    guard,
                )
                .is_ok()
            {
""",
          f"""            {T0}
            let autospec_got = link.compare_exchange(
                word(w),
                word(frozen),
                Ordering::AcqRel,
                Ordering::Relaxed,
                guard,
            );
            {T1}
            {cas("FreezeCas")}
            if autospec_got.is_ok() {{
""")
    c.sub(RESIZE, "Copy",
          "                    dst.store(word(alloc_node(copy)), Ordering::Relaxed);\n",
          """                    let (key, val) =
                        (crate::autospec::num(&copy.key), crate::autospec::num(&copy.value));
                    let copy = alloc_node(copy);
                    dst.store(word(copy), Ordering::Relaxed);
                    crate::autospec::op(
                        "Copy",
                        format_args!(",\\"node\\":{},\\"k\\":{key},\\"val\\":{val}", copy.addr()),
                    );
""")
    c.sub(RESIZE, "Publish, TableRetire",
          """        self.table
            .store(unsafe { Shared::from_raw(new.as_raw()) }, Ordering::Release);
""",
          f"""        let autospec_count = new.count().load(Ordering::Relaxed);
        {T0}
        self.table
            .store(unsafe {{ Shared::from_raw(new.as_raw()) }}, Ordering::Release);
        {T1}
        {emit("Publish", ',"tab":{},"count":{autospec_count}', "new.as_raw().addr()")}
""")
    c.sub(RESIZE, "TableRetire",
          "        unsafe { retire_node(old.take_proxy()) };\n",
          f"""        {T0}
        unsafe {{ retire_node(old.take_proxy()) }};
        {T1}
        {emit("TableRetire", ',"tab":{}', "old.as_raw().addr()")}
""")
    c.sub(RESIZE, "Unlatch (Undo::drop)",
          "        self.latch.store(false, Ordering::Release);\n",
          f"""        {T0}
        self.latch.store(false, Ordering::Release);
        {T1}
        {emit("Unlatch")}
""")
    c.sub(RESIZE, "Thaw (UndoStep)",
          """            let w = link.load(Ordering::Acquire, guard).as_raw();
            if !is_frozen(w) {
                break;
            }
            let thawed = w.map_addr(|a| a & !FROZEN);
            // AcqRel: a writer that loads the thawed word sees the chain as it was.
            let _ = link.compare_exchange(
                word(w),
                word(thawed),
                Ordering::AcqRel,
                Ordering::Relaxed,
                guard,
            );
""",
          f"""            {T0}
            let w = link.load(Ordering::Acquire, guard).as_raw();
            if !is_frozen(w) {{
                {T1}
                {emit("Thaw", WORD, word("w"))}
                break;
            }}
            let thawed = w.map_addr(|a| a & !FROZEN);
            // AcqRel: a writer that loads the thawed word sees the chain as it was.
            let _ = link.compare_exchange(
                word(w),
                word(thawed),
                Ordering::AcqRel,
                Ordering::Relaxed,
                guard,
            );
            {T1}
            {emit("Thaw", WORD, word("w"))}
""")


# Seeded defects: a wrong variant of the code each, whose traces the validation has to refuse. The
# scenario named shows the defect on every run.
DEFECTS = {
    # clone_panic: a resize reads a link and copies its node without freezing the link.
    "chained_copy_unfrozen": [(RESIZE, "            let frozen = with(w, FROZEN);\n",
                               f"            {PLANTED}\n            let frozen = w;\n")],
    # grow: a resize freezes the bucket heads only (a link appended to a copied tail is lost).
    "chained_freeze_heads": [(RESIZE, "                w = Self::freeze(&node.next, guard);\n",
                              f"                {PLANTED}\n                w = node.next.load(Ordering::Acquire, guard).as_raw();\n")],
    # grow: the new table is published without the count of what it holds.
    "chained_no_count": [(RESIZE, "            new.count().store(copied as isize, Ordering::Relaxed);\n",
                          f"            {PLANTED}\n            let _ = copied;\n")],
    # held: a lookup steps past a deleted node without the check of the link before it.
    "chained_no_check": [(WALK, "                if !still_links(prev, run, guard) {\n",
                          f"                {PLANTED}\n                if false && !still_links(prev, run, guard) {{\n")],
    # held: a remove whose own unlink failed returns without the cleanup walk.
    "chained_no_cleanup": [(TOP, "            self.cleanup(hash, key, guard);\n", f"            {PLANTED}\n")],
    # conditional: a conditional remove releases its hold with the node unmarked.
    "chained_mark_lost": [(COND, "                held.write(with(next, MARK));\n                value\n",
                           f"                {PLANTED}\n                held.write(next);\n                value\n")],
}
