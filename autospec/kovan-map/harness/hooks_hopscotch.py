"""The hooks of HopscotchMap: hopscotch.rs and hopscotch/*.rs. Each event is a step of
spec/hopscotch (its name is the action's, or says which actions it stands for); what each one
carries is in spec/instrumentation-spec.md."""
from instrument import PLANTED, T0, T1, emit

TOP, TABLE = "hopscotch.rs", "hopscotch/table.rs"
MOVE, COND = "hopscotch/displace.rs", "hopscotch/conditional.rs"
RESIZE, ITER = "hopscotch/resize.rs", "hopscotch/iter.rs"

CTL = ',"h":{},{}'                     # a home and its control word
AT = ',"slot":{},"node":{}'            # a slot and the entry its word names
# The slots of a copy that fits: each with its entry's address, key and value.
NEW_TABLE = ("if autospec_fits { new_table_ref.autospec_layout(&guard) } "
             'else { alloc::string::String::from("[]") }')


def apply(c):
    # ------------------------------------------------------------ hopscotch.rs
    c.sub(TOP, "WriteWait",
          "        while self.resizing.load(Ordering::Acquire) {\n            spin_hint();\n        }\n",
          f"""        loop {{
            {T0}
            let autospec_busy = self.resizing.load(Ordering::Acquire);
            {T1}
            if !autospec_busy {{
                {emit("WriteWait")}
                break;
            }}
            spin_hint();
        }}
""")
    c.sub(TOP, "LookTable, LookHit",
          """        let guard = pin();
        let table_ptr = self.table.load(Ordering::Acquire, &guard);
        let table = unsafe { &*table_ptr.as_raw() };

        table
            .lookup(hash, key, &guard)
            .map(|entry| entry.value.clone())
""",
          f"""        let guard = pin();
        {T0}
        let table_ptr = self.table.load(Ordering::Acquire, &guard);
        {T1}
        {emit("LookTable", ',"tab":{}', "table_ptr.as_raw().addr()")}
        let table = unsafe {{ &*table_ptr.as_raw() }};

        table.lookup(hash, key, &guard).map(|entry| {{
            {T0}
            let value = entry.value.clone();
            {T1}
            {emit("LookHit", ',"val":{}', "crate::autospec::num(&value)")}
            value
        }})
""")
    c.sub(TOP, "HomeTable, HomeLatch",
          """        let table_ptr = self.table.load(Ordering::Acquire, guard);
        // SAFETY: loaded under `guard`, which keeps the table from being freed.
        let table = unsafe { &*table_ptr.as_raw() };
        if self.resizing.load(Ordering::Acquire) {
""",
          f"""        {T0}
        let table_ptr = self.table.load(Ordering::Acquire, guard);
        {T1}
        {emit("HomeTable", ',"tab":{}', "table_ptr.as_raw().addr()")}
        // SAFETY: loaded under `guard`, which keeps the table from being freed.
        let table = unsafe {{ &*table_ptr.as_raw() }};
        {T0}
        let autospec_latched = self.resizing.load(Ordering::Acquire);
        {T1}
        {emit("HomeLatch", ',"latched":{autospec_latched}')}
        if autospec_latched {{
""")
    c.sub(TOP, "CountIn",
          "        let count = self.count.fetch_add(1, Ordering::Relaxed) + 1;\n",
          f"""        {T0}
        let count = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        {T1}
        {emit("CountIn", ',"count":{count}')}
""")
    c.sub(TOP, "HeldUnlink",
          """        table
            .get_bucket(home.idx + offset)
            .store(Word::free(), Ordering::Release);
        home.stage_unlinked(offset);
""",
          f"""        {T0}
        table
            .get_bucket(home.idx + offset)
            .store(Word::free(), Ordering::Release);
        {T1}
        {emit("HeldUnlink", ',"slot":{}', "home.idx + offset")}
        home.stage_unlinked(offset);
""")
    c.sub(TOP, "CountOut",
          "        let prev = self.count.fetch_sub(1, Ordering::Relaxed);\n",
          f"""        {T0}
        let prev = self.count.fetch_sub(1, Ordering::Relaxed);
        {T1}
        {emit("CountOut", ',"prev":{prev},"shk":{}', "table.shrink_at.load(Ordering::Relaxed)")}
""")
    c.sub(TOP, "LookHit (beside a held guard)",
          "                        return Outcome::Present(entry.value.clone());\n",
          f"""                        {T0}
                        let value = entry.value.clone();
                        {T1}
                        {emit("LookHit", ',"val":{}', "crate::autospec::num(&value)")}
                        return Outcome::Present(value);
""")
    c.sub(TOP, "ReadOwn",
          "self.insert_impl(hash, key, value, true, V::clone)",
          f"""self.insert_impl(hash, key, value, true, |linked: &V| {{
            {T0}
            let own = linked.clone();
            {T1}
            {emit("ReadOwn", ',"val":{}', "crate::autospec::num(&own)")}
            own
        }})""")
    c.sub(TOP, "ClearLatch, ResizeTable (a clear)",
          """        while self
            .resizing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            spin_hint();
        }

        let guard = pin();
        let table_ptr = self.table.load(Ordering::Acquire, &guard);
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
        let table_ptr = self.table.load(Ordering::Acquire, &guard);
        {T1}
        {emit("ResizeTable", ',"tab":{}', "table_ptr.as_raw().addr()")}
""")
    c.sub(TOP, "ClearSlot, ClearRetire",
          """            let bucket = table.get_bucket(i);
            let word = bucket.load(Ordering::Acquire, &guard);

            if !word.is_free()
                && bucket.replace(
                    word,
                    Word::free(),
                    Ordering::Release,
                    Ordering::Relaxed,
                    &guard,
                )
            {
                unsafe { retire_node(word.ptr()) };
            }
""",
          f"""            let bucket = table.get_bucket(i);
            {T0}
            let word = bucket.load(Ordering::Acquire, &guard);
            let autospec_taken = !word.is_free()
                && bucket.replace(
                    word,
                    Word::free(),
                    Ordering::Release,
                    Ordering::Relaxed,
                    &guard,
                );
            {T1}
            {emit("ClearSlot", ',"slot":{i},"node":{}', "word.autospec()")}
            if !word.is_free() && !autospec_taken {{
                crate::autospec::unmodeled("a clear's exchange failed");
            }}
            if autospec_taken {{
                {T0}
                unsafe {{ retire_node(word.ptr()) }};
                {T1}
                {emit("Retire", ',"node":{}', "word.autospec()")}
            }}
""")
    c.sub(TOP, "ClearBits",
          "                b.control.fetch_and(!HOP_MASK, Ordering::Release);\n",
          f"""                {T0}
                let autospec_was = b.control.fetch_and(!HOP_MASK, Ordering::Release);
                {T1}
                {emit("ClearBits", CTL, "i, crate::autospec::Ctl(autospec_was)")}
""")
    c.sub(TOP, "ClearCount",
          "        self.count.store(0, Ordering::Release);\n",
          f"        {T0}\n        self.count.store(0, Ordering::Release);\n")
    c.sub(TOP, "ClearCount, Unlatch (a clear)",
          """            .store(shrink_at(table.capacity), Ordering::Relaxed);
        Self::release_writers(table);
        self.resizing.store(false, Ordering::Release);
""",
          f"""            .store(shrink_at(table.capacity), Ordering::Relaxed);
        {T1}
        {emit("ClearCount", ',"shk":{}', "shrink_at(table.capacity)")}
        Self::release_writers(table);
        {T0}
        self.resizing.store(false, Ordering::Release);
        {T1}
        {emit("Unlatch")}
""")

    # ------------------------------------------------------------ table.rs
    c.sub(TABLE, "a slot's word",
          """    /// The entry of a word [`Word::of`] made that no slot took, back to its owner.
""",
          """    /// autospec: what a trace says of the word: 0 for a free slot, -1 for a reserved one, else
    /// the entry's address.
    pub(super) fn autospec(self) -> isize {
        if self.is_free() {
            0
        } else if self.ptr().is_null() {
            -1
        } else {
            self.ptr().addr() as isize
        }
    }

    /// The entry of a word [`Word::of`] made that no slot took, back to its owner.
""")
    c.sub(TABLE, "Release (HomeGuard::drop)",
          "        self.control.store(self.word & !GUARD, Ordering::Release);\n",
          f"""        {T0}
        self.control.store(self.word & !GUARD, Ordering::Release);
        {T1}
        {emit("Release", CTL, "self.idx, crate::autospec::Ctl(self.word & !GUARD)")}
""")
    c.sub(TABLE, "Look (looks_free)",
          """        self.get_bucket(idx)
            .load(Ordering::Relaxed, guard)
            .is_free()
""",
          f"""        {T0}
        let autospec_free = self.get_bucket(idx).load(Ordering::Relaxed, guard).is_free();
        {T1}
        {emit("Look", ',"slot":{idx},"free":{autospec_free}')}
        autospec_free
""")
    c.sub(TABLE, "GuardLoad",
          "        let mut word = control.load(Ordering::Relaxed);\n",
          f"""        {T0}
        let mut word = control.load(Ordering::Relaxed);
        {T1}
        {emit("GuardLoad", CTL, "idx, crate::autospec::Ctl(word)")}
""")
    c.sub(TABLE, "GuardCas",
          """            match control.compare_exchange_weak(
                word,
                word | GUARD,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
""",
          f"""            {T0}
            let autospec_got = control.compare_exchange_weak(
                word,
                word | GUARD,
                Ordering::Acquire,
                Ordering::Relaxed,
            );
            {T1}
            // A weak exchange that failed on the word it expected changed nothing: no event.
            if autospec_got != Err(word) {{
                let (Ok(seen) | Err(seen)) = autospec_got;
                {emit("GuardCas", ',"h":{},"ok":{},{}', "idx, autospec_got.is_ok(), crate::autospec::Ctl(seen)")}
            }}
            match autospec_got {{
""")
    c.sub(TABLE, "LookCtl",
          "        let mut word = control.load(Ordering::Acquire);\n",
          f"""        {T0}
        let mut word = control.load(Ordering::Acquire);
        {T1}
        {emit("LookCtl", CTL, "home, crate::autospec::Ctl(word)")}
""")
    c.sub(TABLE, "LookAgain",
          "            let again = control.load(Ordering::Acquire);\n",
          f"""            {T0}
            let again = control.load(Ordering::Acquire);
            {T1}
            {emit("LookAgain", CTL, "home, crate::autospec::Ctl(again)")}
""")
    c.sub(TABLE, "LookSlot",
          """        self.scan(home, hops, hash, key, |bucket| {
            bucket.load(Ordering::Acquire, guard)
        })
""",
          f"""        self.scan(home, hops, hash, key, |bucket| {{
            {T0}
            let word = bucket.load(Ordering::Acquire, guard);
            {T1}
            {emit("LookSlot", AT, "self.autospec_index(bucket), word.autospec()")}
            word
        }})
""")
    c.sub(TABLE, "HomeScan (find_held)",
          """        self.scan(held.idx, held.hops(), hash, key, |bucket| {
            // Acquire: pairs with the release that linked the entry, so its fields are visible.
            // SAFETY: `held` is the guard of the home whose bits name every slot read, of this
            // table, which is live while its guard is held (a resize takes every guard first).
            let word = unsafe { bucket.load_held(Ordering::Acquire, guard) };
            #[cfg(test)]
            pause::at(pause::Point::HeldScanLoaded);
            word
        })
    }
""",
          f"""        {T0}
        let found = self.scan(held.idx, held.hops(), hash, key, |bucket| {{
            // Acquire: pairs with the release that linked the entry, so its fields are visible.
            // SAFETY: `held` is the guard of the home whose bits name every slot read, of this
            // table, which is live while its guard is held (a resize takes every guard first).
            let word = unsafe {{ bucket.load_held(Ordering::Acquire, guard) }};
            #[cfg(test)]
            pause::at(pause::Point::HeldScanLoaded);
            word
        }});
        {T1}
        let (slot, node) = found.map_or((0, 0), |(o, w)| (held.idx + o, w.autospec()));
        {emit("HomeScan", ',"slot":{slot},"node":{node}')}
        found
    }}

    /// autospec: the slot `bucket` is.
    fn autospec_index(&self, bucket: &Bucket<K, V>) -> usize {{
        let base = self.buckets.as_ptr().addr();
        (core::ptr::from_ref(bucket).addr() - base) / core::mem::size_of::<Bucket<K, V>>()
    }}

    /// autospec: the slots of a table no other thread reaches that hold an entry, each with the
    /// entry's address and key.
    pub(super) fn autospec_layout(&self, guard: &kovan::Guard) -> alloc::string::String {{
        use core::fmt::Write as _;
        let mut out = alloc::string::String::from("[");
        for idx in 0..self.buckets.len() {{
            let word = self.get_bucket(idx).load(Ordering::Relaxed, guard);
            if let Some(entry) = word.entry() {{
                let comma = if out.len() > 1 {{ "," }} else {{ "" }};
                let _ = write!(
                    out,
                    "{{comma}}[{{idx}},{{}},{{}},{{}}]",
                    word.autospec(),
                    crate::autospec::num(&entry.key),
                    crate::autospec::num(&entry.value)
                );
            }}
        }}
        out.push(']');
        out
    }}
""")
    c.sub(TABLE, "HeldReplace, ReplaceRetire",
          """        self.get_bucket(held.idx + offset)
            .store(Word::of(entry), Ordering::Release);
        // SAFETY: unlinked above under its home guard, so no other thread unlinks or retires
        // it; a reader that loaded it holds a guard that keeps it alive.
        unsafe { retire_node(old) };
""",
          f"""        let autospec_word = Word::of(entry);
        {T0}
        self.get_bucket(held.idx + offset)
            .store(autospec_word, Ordering::Release);
        {T1}
        {emit("HeldReplace", AT, "held.idx + offset, autospec_word.autospec()")}
        // SAFETY: unlinked above under its home guard, so no other thread unlinks or retires
        // it; a reader that loaded it holds a guard that keeps it alive.
        {T0}
        unsafe {{ retire_node(old) }};
        {T1}
        {emit("Retire", ',"node":{}', "old.addr()")}
""")

    # ------------------------------------------------------------ displace.rs
    c.sub(MOVE, "PlaceBit, PlaceCas, PlaceBack",
          """        home.publish_linked(offset);
        // Release: a reader that acquires the slot sees the entry's fields. Relaxed on failure:
        // the value read is not used.
        let linked = table.get_bucket(home.idx + offset).replace(
            Word::free(),
            word,
            Ordering::Release,
            Ordering::Relaxed,
            guard,
        );
        if !linked {
            home.retract_linked(offset);
        }
""",
          f"""        {T0}
        home.publish_linked(offset);
        {T1}
        {emit("PlaceBit", CTL, "home.idx, home.autospec()")}
        // Release: a reader that acquires the slot sees the entry's fields. Relaxed on failure:
        // the value read is not used.
        {T0}
        let linked = table.get_bucket(home.idx + offset).replace(
            Word::free(),
            word,
            Ordering::Release,
            Ordering::Relaxed,
            guard,
        );
        {T1}
        {emit("PlaceCas", ',"slot":{},"node":{},"ok":{linked}', "home.idx + offset, word.autospec()")}
        if !linked {{
            {T0}
            home.retract_linked(offset);
            {T1}
            {emit("PlaceBack", CTL, "home.idx, home.autospec()")}
        }}
""")
    c.sub(TABLE, "a guard's word",
          """impl HomeGuard<'_> {
""",
          """impl HomeGuard<'_> {
    /// autospec: the word as this holder last wrote it.
    pub(super) fn autospec(&self) -> crate::autospec::Ctl {
        crate::autospec::Ctl(self.word)
    }

""")
    c.sub(MOVE, "MoveLoad",
          "            let word = table.get_bucket(from).load(Ordering::Acquire, guard);\n",
          f"""            {T0}
            let word = table.get_bucket(from).load(Ordering::Acquire, guard);
            {T1}
            {emit("MoveLoad", AT, "from, word.autospec()")}
""")
    c.sub(MOVE, "MoveSame",
          "        if from_bucket.load(Ordering::Relaxed, guard) != word {\n",
          f"""        {T0}
        let autospec_same = from_bucket.load(Ordering::Relaxed, guard) == word;
        {T1}
        {emit("MoveSame", ',"same":{autospec_same}')}
        if !autospec_same {{
""")
    c.sub(MOVE, "MoveLink, MoveStamp",
          """        let linked = table.get_bucket(to).replace(
            Word::free(),
            word,
            Ordering::Release,
            Ordering::Relaxed,
            guard,
        );
        if !linked {
            return Err(Freed::Contended);
        }
        // 2. Name `to` in the hop bits and advance the stamp, published before `from` empties.
        owner.publish_moved_in(to - owner.idx);
""",
          f"""        {T0}
        let linked = table.get_bucket(to).replace(
            Word::free(),
            word,
            Ordering::Release,
            Ordering::Relaxed,
            guard,
        );
        {T1}
        {emit("MoveLink", ',"slot":{to},"ok":{linked}')}
        if !linked {{
            return Err(Freed::Contended);
        }}
        // 2. Name `to` in the hop bits and advance the stamp, published before `from` empties.
        {T0}
        owner.publish_moved_in(to - owner.idx);
        {T1}
        {emit("MoveStamp", CTL, "owner.idx, owner.autospec()")}
""")
    c.sub(MOVE, "MoveFree",
          "        from_bucket.store(Word::free(), Ordering::Release);\n",
          f"""        {T0}
        from_bucket.store(Word::free(), Ordering::Release);
        {T1}
        {emit("MoveFree", ',"slot":{from}')}
""")

    # ------------------------------------------------------------ conditional.rs
    c.sub(COND, "UnlinkRetire (compute)",
          "                        unsafe { retire_node(found_ptr) };\n",
          f"""                        {T0}
                        unsafe {{ retire_node(found_ptr) }};
                        {T1}
                        {emit("Retire", ',"node":{}', "found_ptr.addr()")}
""")
    c.sub(COND, "UnlinkRetire (remove)",
          "            unsafe { retire_node(entry_ptr) };\n",
          f"""            {T0}
            unsafe {{ retire_node(entry_ptr) }};
            {T1}
            {emit("Retire", ',"node":{}', "entry_ptr.addr()")}
""")
    c.sub(COND, "ReservedFill",
          """        self.table
            .get_bucket(self.home.idx + self.offset)
            .store(Word::of(entry), Ordering::Release);
""",
          f"""        let autospec_word = Word::of(entry);
        {T0}
        self.table
            .get_bucket(self.home.idx + self.offset)
            .store(autospec_word, Ordering::Release);
        {T1}
        {emit("ReservedFill", AT, "self.home.idx + self.offset, autospec_word.autospec()")}
""")
    c.sub(COND, "ReservedDrop",
          """        self.table
            .get_bucket(self.home.idx + self.offset)
            .store(Word::free(), Ordering::Release);
""",
          f"""        {T0}
        self.table
            .get_bucket(self.home.idx + self.offset)
            .store(Word::free(), Ordering::Release);
        {T1}
        {emit("ReservedDrop", ',"slot":{}', "self.home.idx + self.offset")}
""")

    # ------------------------------------------------------------ resize.rs
    c.sub(RESIZE, "HoldHome",
          """            while control.fetch_or(GUARD, Ordering::Acquire) & GUARD != 0 {
                #[cfg(test)]
                pause::at(pause::Point::ResizerMetHeldGuard);
                spin_hint();
            }
""",
          f"""            loop {{
                {T0}
                let autospec_was = control.fetch_or(GUARD, Ordering::Acquire);
                {T1}
                if autospec_was & GUARD == 0 {{
                    {emit("HoldHome", CTL, "idx, crate::autospec::Ctl(autospec_was)")}
                    break;
                }}
                #[cfg(test)]
                pause::at(pause::Point::ResizerMetHeldGuard);
                spin_hint();
            }}
""")
    c.sub(RESIZE, "GiveHome",
          """            table
                .get_bucket(idx)
                .control
                .fetch_and(!GUARD, Ordering::Release);
""",
          f"""            {T0}
            let autospec_was = table
                .get_bucket(idx)
                .control
                .fetch_and(!GUARD, Ordering::Release);
            {T1}
            {emit("GiveHome", CTL, "idx, crate::autospec::Ctl(autospec_was)")}
""")
    c.sub(RESIZE, "GiveHome (undo)",
          """            self.old
                .get_bucket(idx)
                .control
                .fetch_and(!GUARD, Ordering::Release);
        }
        self.latch.store(false, Ordering::Release);
""",
          f"""            {T0}
            let autospec_was = self
                .old
                .get_bucket(idx)
                .control
                .fetch_and(!GUARD, Ordering::Release);
            {T1}
            {emit("GiveHome", CTL, "idx, crate::autospec::Ctl(autospec_was)")}
        }}
        {T0}
        self.latch.store(false, Ordering::Release);
        {T1}
        {emit("Unlatch")}
""")
    c.sub(RESIZE, "CopyPanic (undo)",
          "        if !self.new.is_null() {\n            // SAFETY: never published",
          """        crate::autospec::op("CopyPanic", format_args!(""));
        if !self.new.is_null() {
            // SAFETY: never published""")
    c.sub(RESIZE, "ResizeLatch",
          """        if self
            .resizing
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
""",
          f"""        {T0}
        let autospec_ok = self
            .resizing
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok();
        {T1}
        {emit("ResizeLatch", ',"ok":{autospec_ok}')}
        if !autospec_ok {{
            return;
        }}
""")
    c.sub(RESIZE, "ResizeTable",
          "        let old_table_ptr = self.table.load(Ordering::Acquire, &guard);\n",
          f"""        {T0}
        let old_table_ptr = self.table.load(Ordering::Acquire, &guard);
        {T1}
        {emit("ResizeTable", ',"tab":{}', "old_table_ptr.as_raw().addr()")}
""")
    c.sub(RESIZE, "Unlatch (nothing to do)",
          """        if old_table.capacity == new_capacity {
            self.resizing.store(false, Ordering::Release);
            return;
""",
          f"""        if old_table.capacity == new_capacity {{
            {T0}
            self.resizing.store(false, Ordering::Release);
            {T1}
            {emit("Unlatch")}
            return;
""")
    c.sub(RESIZE, "Copy",
          """            let new_table = alloc_node(Table::new(new_capacity));
            undo.new = new_table;
            let new_table_ref = unsafe { &*new_table };
            if self.copy_into(old_table, new_table_ref, &guard) {
""",
          f"""            {T0}
            let new_table = alloc_node(Table::new(new_capacity));
            undo.new = new_table;
            let new_table_ref = unsafe {{ &*new_table }};
            let autospec_fits = self.copy_into(old_table, new_table_ref, &guard);
            {T1}
            {emit("Copy", ',"cap":{new_capacity},"ok":{autospec_fits},"nodes":{}', NEW_TABLE)}
            if autospec_fits {{
""")
    c.sub(RESIZE, "Publish",
          """                self.table
                    .store(unsafe { Shared::from_raw(new_table) }, Ordering::Release);
""",
          f"""                {T0}
                self.table
                    .store(unsafe {{ Shared::from_raw(new_table) }}, Ordering::Release);
                {T1}
                {emit("Publish", ',"tab":{}', "new_table.addr()")}
""")
    c.sub(RESIZE, "TableRetire",
          "                unsafe { retire_node(old_table_ptr.as_raw()) };\n",
          f"""                {T0}
                unsafe {{ retire_node(old_table_ptr.as_raw()) }};
                {T1}
                {emit("TableRetire", ',"tab":{}', "old_table_ptr.as_raw().addr()")}
""")
    c.sub(RESIZE, "FailedShrink",
          """                old_table.shrink_at.store(
                    super::shrink_at(old_table.capacity).min(failed_at),
                    Ordering::Relaxed,
                );
""",
          f"""                {T0}
                old_table.shrink_at.store(
                    super::shrink_at(old_table.capacity).min(failed_at),
                    Ordering::Relaxed,
                );
                {T1}
                {emit("FailedShrink", ',"shk":{}', "old_table.shrink_at.load(Ordering::Relaxed)")}
""")
    c.sub(RESIZE, "Unlatch",
          """            }
        }

        self.resizing.store(false, Ordering::Release);
    }
""",
          f"""            }}
        }}

        {T0}
        self.resizing.store(false, Ordering::Release);
        {T1}
        {emit("Unlatch")}
    }}
""")

    # ------------------------------------------------------------ iter.rs
    c.sub(ITER, "IterTable",
          "        let table = self.table.load(Ordering::Acquire, &guard).as_raw();\n",
          f"""        {T0}
        let table = self.table.load(Ordering::Acquire, &guard).as_raw();
        {T1}
        {emit("IterTable", ',"tab":{}', "table.addr()")}
""")
    c.sub(ITER, "IterSlot (next)",
          """            let entry = table
                .get_bucket(idx)
                .load(Ordering::Acquire, &self.guard)
                .entry();
            if let Some(entry) = entry
                && self.seen.first_meeting(entry, idx, self.mask)
            {
                return Some(entry);
            }
""",
          f"""            {T0}
            let entry = table
                .get_bucket(idx)
                .load(Ordering::Acquire, &self.guard)
                .entry();
            {T1}
            let autospec_first =
                entry.is_some_and(|entry| self.seen.first_meeting(entry, idx, self.mask));
            {emit("IterSlot", ',"slot":{idx},{}', "autospec_yield(entry, autospec_first)")}
            if let Some(entry) = entry
                && autospec_first
            {{
                return Some(entry);
            }}
""")
    c.sub(ITER, "IterSlot (fold: the loads)",
          """            let mut occupied = 0u64;
            for (offset, (bucket, cell)) in buckets.iter().zip(&mut group).enumerate() {
                let entry: *const Entry<K, V> = bucket.load(Ordering::Acquire, &guard).ptr();
""",
          f"""            let mut occupied = 0u64;
            let mut autospec_at = [(0, 0); GROUP];
            let mut autospec_met = 0u64;
            for (offset, (bucket, cell)) in buckets.iter().zip(&mut group).enumerate() {{
                {T0}
                let entry: *const Entry<K, V> = bucket.load(Ordering::Acquire, &guard).ptr();
                {T1}
                autospec_at[offset] = (autospec_t0, autospec_t1);
""")
    c.sub(ITER, "IterSlot (fold: what it yields)",
          """                if seen.first_meeting(entry, first + offset, mask) {
                    acc = f(acc, entry);
                }
            }
            first += buckets.len();
""",
          f"""                if seen.first_meeting(entry, first + offset, mask) {{
                    autospec_met |= 1 << offset;
                    acc = f(acc, entry);
                }}
            }}
            for offset in 0..buckets.len() {{
                let (autospec_t0, autospec_t1) = autospec_at[offset];
                // SAFETY: as above.
                let entry = unsafe {{ group[offset].as_ref() }};
                {emit("IterSlot", ',"slot":{},{}', "first + offset, autospec_yield(entry, autospec_met & (1 << offset) != 0)")}
            }}
            first += buckets.len();
""")
    c.sub(ITER, "what a walk yields",
          "impl<K, V, S> HopscotchIter<'_, K, V, S> {\n",
          """/// autospec: the entry a walk read in a slot, and whether the walk yields it.
fn autospec_yield<K, V>(entry: Option<&Entry<K, V>>, first: bool) -> alloc::string::String {
    entry.map_or_else(
        || alloc::string::String::from("\\"node\\":0,\\"got\\":false,\\"k\\":0,\\"val\\":0"),
        |entry| {
            alloc::format!(
                "\\"node\\":{},\\"got\\":{first},\\"k\\":{},\\"val\\":{}",
                core::ptr::from_ref(entry).addr(),
                crate::autospec::num(&entry.key),
                crate::autospec::num(&entry.value)
            )
        },
    )
}

impl<K, V, S> HopscotchIter<'_, K, V, S> {
""")


# Seeded defects: a wrong variant of the code each (of its instrumented text), whose traces the
# validation has to refuse. The scenario named shows the defect on every run.
DEFECTS = {
    # displace: a move does not advance its home's stamp: a lookup can miss the entry it moves.
    "hop_no_stamp": [(TABLE, "(self.word | hop_bit(offset)).wrapping_add(STAMP_UNIT)",
                      f"{{ {PLANTED} self.word | hop_bit(offset) }}")],
    # churn: a lookup that missed does not look at the stamp again.
    "hop_no_second_look": [(TABLE, f"            {T0}\n            let again = control.load(Ordering::Acquire);\n",
                            f"            if true {{\n                {PLANTED}\n                return None;\n            }}\n            {T0}\n            let again = control.load(Ordering::Acquire);\n")],
    # grow: a resize gives the replaced table's homes back.
    "hop_give_old_back": [(RESIZE, f"                {T0}\n                unsafe {{ retire_node(old_table_ptr.as_raw()) }};\n",
                           f"                {PLANTED}\n                Self::release_writers(old_table);\n                {T0}\n                unsafe {{ retire_node(old_table_ptr.as_raw()) }};\n")],
    # grow: a resize copies the slots without holding the writers of the last home.
    "hop_copy_unheld": [(RESIZE, "        for idx in 0..table.capacity {\n            let control",
                         f"        {PLANTED}\n        for idx in 0..table.capacity - 1 {{\n            let control")],
    # shrink: a remove leaves the hop bit of the slot it freed.
    "hop_bit_left": [(TOP, "        home.stage_unlinked(offset);\n", f"        {PLANTED}\n")],
    # iterate_moved: the walk does not remember the keys it met.
    "hop_no_met": [(ITER, "        filter & bit == 0 || !self.met_before(home, idx, entry)\n",
                    f"        if filter & bit != 0 && self.met_before(home, idx, entry) {{\n            {PLANTED}\n        }}\n        true\n")],
}
