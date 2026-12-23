//! The memory a first use makes: the global table and a page of slot groups, each built in
//! its own allocation (`ASMRState::boxed`, `SlotPage::boxed`), the publish of a page that
//! threads race (`ensure_page`) and the IDs handed out over it (`alloc_tid`).
//!
//! Every test works on a table and pages of its own, never the process's: the IDs and pages
//! of the process stay what the other tests' threads made them. A table has no drop (the
//! process's lives for good), so a test frees its pages itself (`free_pages`): under
//! AddressSanitizer a page a test lost track of is reported.

use super::{
    ASMRState, ERA_INACTIVE, MAX_PAGES, PAGE_SHIFT, SLOTS_PER_PAGE, SLOTS_PER_THREAD, SlotPage,
    ThreadSlots,
};
use crate::retired::INVPTR;
use core::mem::size_of;
use core::sync::atomic::{AtomicBool, Ordering};
use std::boxed::Box;
use std::sync::Barrier;
use std::thread;
use std::vec::Vec;

/// Every byte of the value at `at`, the ones between its fields too. Under Miri a byte that
/// was never written fails the read.
fn bytes_at<T>(at: *const T) -> Vec<u8> {
    (0..size_of::<T>())
        // SAFETY: `at` is a live value of the caller's, read inside its size while nothing
        // writes it.
        .map(|i| unsafe { at.cast::<u8>().add(i).read() })
        .collect()
}

/// The bytes of an inactive group that are not zero: those of its list words (INVPTR) and of
/// its era words (the tag of a left slot).
fn nonzero_bytes_of_a_group() -> usize {
    let nonzero = |word: u64| word.to_ne_bytes().iter().filter(|&&b| b != 0).count();
    SLOTS_PER_THREAD * (nonzero(INVPTR as u64) + nonzero(ERA_INACTIVE))
}

/// Fails unless `group` is one no thread has used: every list word INVPTR, every era word
/// tagged left at era 0, both at sequence number 0, and nothing in a help state.
fn assert_inactive(group: &ThreadSlots) {
    for i in 0..SLOTS_PER_THREAD {
        assert_eq!(group.first[i].load(), (INVPTR as u64, 0), "list word {i}");
        assert_eq!(group.epoch[i].load(), (ERA_INACTIVE, 0), "era word {i}");
        let help = &group.state[i];
        assert_eq!(help.result.load(), (0, 0), "help result {i}");
        assert_eq!(help.epoch.load(Ordering::Relaxed), 0, "help epoch {i}");
        assert_eq!(help.pointer.load(Ordering::Relaxed), 0, "help pointer {i}");
        assert_eq!(help.parent.load(Ordering::Relaxed), 0, "help parent {i}");
    }
}

/// Fails unless the page at `page` is inactive groups and nothing else, in every byte.
fn assert_inactive_page(page: *const SlotPage) {
    // SAFETY: the caller's page is live and whole.
    for group in unsafe { &(*page).0 } {
        assert_inactive(group);
    }
    let nonzero = bytes_at(page).iter().filter(|&&b| b != 0).count();
    assert_eq!(
        nonzero,
        SLOTS_PER_PAGE * nonzero_bytes_of_a_group(),
        "a byte of the page outside its list and era words is not zero"
    );
}

/// The page of `table` at `index`, null when there is none.
fn page_of(table: &ASMRState, index: usize) -> *mut SlotPage {
    table.pages[index].load(Ordering::Acquire)
}

/// Fails unless `table` holds exactly its first `pages` pages.
fn assert_pages(table: &ASMRState, pages: usize) {
    for index in 0..MAX_PAGES {
        assert_eq!(
            page_of(table, index).is_null(),
            index >= pages,
            "page {index} of a table that needs {pages}"
        );
    }
}

/// Frees the pages of a table a test made.
fn free_pages(table: &ASMRState) {
    for word in &table.pages {
        let page = word.swap(core::ptr::null_mut(), Ordering::AcqRel);
        if !page.is_null() {
            // SAFETY: a page in a table came from `SlotPage::boxed`, and the swap took it out
            // of the table, so this is its one free.
            unsafe { drop(Box::from_raw(page)) };
        }
    }
}

/// Runs `work` on a thread whose whole stack is `stack` bytes (rounded up to what the
/// platform gives a thread at least), and joins it.
fn on_a_stack_of(stack: usize, work: impl FnOnce() + Send + 'static) {
    thread::Builder::new()
        .stack_size(stack)
        .spawn(work)
        .expect("the thread started")
        .join()
        .expect("the thread ran to its end");
}

/// A page written in place is the same page whatever its memory held before: written over
/// two fills that differ in every byte, the two pages are equal in every byte, so the write
/// passed over none, the bytes between the words included.
#[test]
fn a_page_written_in_place_keeps_no_byte_of_what_was_there() {
    let pages: Vec<_> = [0xA5_u8, 0x5A]
        .into_iter()
        .map(|fill| {
            let mut page = Box::<SlotPage>::new_uninit();
            // SAFETY: the box's memory is a page's, filled whole and then written as a page.
            unsafe {
                page.as_mut_ptr().write_bytes(fill, 1);
                SlotPage::write_inactive(page.as_mut_ptr());
            }
            page
        })
        .collect();
    assert!(
        bytes_at(pages[0].as_ptr()) == bytes_at(pages[1].as_ptr()),
        "a byte of a page written in place kept what its memory held before"
    );
    for page in &pages {
        assert_inactive_page(page.as_ptr());
    }
}

/// A page from `SlotPage::boxed` is inactive groups in every byte. Under Miri the read of
/// every byte also proves none was left unwritten.
#[test]
fn a_new_page_is_inactive_groups_in_every_byte() {
    let page = SlotPage::boxed();
    assert_inactive_page(&raw const *page);
}

/// A table from `ASMRState::boxed` is zero in every byte: no page, no thread in the slow
/// path, no ID handed out, none released.
#[test]
fn a_new_table_is_zero_in_every_byte() {
    let table = ASMRState::boxed();
    assert_pages(&table, 0);
    assert_eq!(table.slow_counter(), 0);
    assert_eq!(table.max_threads(), 0);
    assert!(
        table
            .released
            .iter()
            .all(|word| word.load(Ordering::Relaxed) == 0)
    );
    assert!(bytes_at(&raw const *table).iter().all(|&b| b == 0));
}

/// A page is built in its allocation: a thread whose whole stack is the size of a page
/// builds one. Built as a value first, the page does not fit that stack. (Where the platform
/// gives a thread more than it asks for, as Windows does below 64 KB and Linux on aarch64
/// below 128 KB, the stack holds a page in a release build and this test cannot fail there.)
#[test]
fn a_page_is_built_on_a_stack_no_larger_than_a_page() {
    on_a_stack_of(size_of::<SlotPage>(), || {
        let page = SlotPage::boxed();
        assert_inactive(&page.0[SLOTS_PER_PAGE - 1]);
    });
}

/// The table is built in its allocation: a thread that asks for a stack the size of the
/// table builds one. The platform gives a thread its smallest stack at least (16 KB on
/// Linux), which a table built as a value passes over more than once in a debug build, and
/// does not fit; in a release build the optimizer builds the table in place either way, so
/// there this test holds for any constructor.
#[test]
fn a_table_is_built_on_a_stack_no_larger_than_a_table() {
    on_a_stack_of(size_of::<ASMRState>(), || {
        let table = ASMRState::boxed();
        assert_eq!(table.max_threads(), 0);
    });
}

/// Threads that race `ensure_page` for the same pages publish one page each: every racer
/// finds the page whole right after its call, and the page it found is the one the table
/// keeps (a page published over another would be a second one, and the first racer's lost);
/// the table holds those pages and no other, and a slot group is where its ID says. Raced
/// on several tables, one after the other: two racers have to build a page at once for a
/// second page to show.
#[test]
fn racing_threads_publish_one_whole_page_each() {
    const ROUNDS: usize = if cfg!(miri) { 1 } else { 8 };
    const RACERS: usize = if cfg!(miri) { 4 } else { 16 };
    const PAGES: usize = 3;
    for _ in 0..ROUNDS {
        let table = ASMRState::boxed();
        let start = Barrier::new(RACERS);
        // The address of each page as each racer found it right after its `ensure_page`.
        let found: Vec<[usize; PAGES]> = thread::scope(|scope| {
            let racers: Vec<_> = (0..RACERS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        core::array::from_fn(|index| {
                            table.ensure_page(index);
                            let page = page_of(&table, index);
                            for tid in [index << PAGE_SHIFT, ((index + 1) << PAGE_SHIFT) - 1] {
                                assert_inactive(table.thread_slots(tid));
                            }
                            page as usize
                        })
                    })
                })
                .collect();
            racers
                .into_iter()
                .map(|racer| racer.join().expect("a racer ran to its end"))
                .collect()
        });
        assert_pages(&table, PAGES);
        for index in 0..PAGES {
            let page = page_of(&table, index);
            for (racer, pages) in found.iter().enumerate() {
                assert_eq!(
                    pages[index], page as usize,
                    "racer {racer} found a page {index} the table did not keep"
                );
            }
            assert_inactive_page(page);
            for slot in 0..SLOTS_PER_PAGE {
                let tid = (index << PAGE_SHIFT) + slot;
                // SAFETY: the page is live: the table holds it until `free_pages`.
                let group = unsafe { &(*page).0[slot] };
                assert!(core::ptr::eq(table.thread_slots(tid), group), "ID {tid}");
            }
        }
        free_pages(&table);
    }
}

/// IDs are handed out in order with their page there before the count covers them: at every
/// claim the table holds exactly the pages of the IDs handed out, across a page boundary,
/// and the new ID's group is inactive. A released ID comes back with the page it had.
#[test]
fn an_id_is_handed_out_with_its_page() {
    let table = ASMRState::boxed();
    for expected in 0..SLOTS_PER_PAGE + 2 {
        let tid = table.alloc_tid();
        assert_eq!(tid, expected);
        assert_eq!(table.max_threads(), expected + 1);
        assert_pages(&table, (tid >> PAGE_SHIFT) + 1);
        assert_inactive(table.thread_slots(tid));
    }
    let boundary = SLOTS_PER_PAGE;
    table.release_tid(boundary);
    assert!(table.tid_is_released(boundary));
    assert_eq!(table.alloc_tid(), boundary);
    assert_eq!(table.max_threads(), SLOTS_PER_PAGE + 2);
    assert_pages(&table, 2);
    free_pages(&table);
}

/// Threads that race for fresh IDs across page boundaries get distinct IDs, every ID up to
/// the count, each with its page there when it is handed out, and the table ends with
/// exactly the pages those IDs need. A scan beside them, which reads the count and then the
/// group of the last ID it covers as a retire's scan does, finds that group's page there at
/// every read.
#[test]
fn racing_threads_get_distinct_ids_with_their_pages() {
    const RACERS: usize = if cfg!(miri) { 4 } else { 12 };
    const EACH: usize = if cfg!(miri) { 40 } else { 96 };
    let table = ASMRState::boxed();
    let start = Barrier::new(RACERS + 1);
    let racing = AtomicBool::new(true);
    let mut ids: Vec<usize> = thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            while racing.load(Ordering::Acquire) {
                let covered = table.max_threads();
                if let Some(last) = covered.checked_sub(1) {
                    assert!(
                        !page_of(&table, last >> PAGE_SHIFT).is_null(),
                        "the count covers ID {last}, whose page is not there"
                    );
                    assert_inactive(table.thread_slots(last));
                }
                core::hint::spin_loop();
            }
        });
        let racers: Vec<_> = (0..RACERS)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    (0..EACH)
                        .map(|_| {
                            let tid = table.alloc_tid();
                            assert!(!page_of(&table, tid >> PAGE_SHIFT).is_null(), "ID {tid}");
                            assert_inactive(table.thread_slots(tid));
                            tid
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        // Every racer joined before the scan is told to end, whatever a racer's end was: a
        // racer that failed must not leave the scan running.
        let ended: Vec<_> = racers.into_iter().map(|racer| racer.join()).collect();
        racing.store(false, Ordering::Release);
        ended
            .into_iter()
            .flat_map(|racer| racer.expect("the racer ran to its end"))
            .collect()
    });
    ids.sort_unstable();
    assert!(ids.iter().copied().eq(0..RACERS * EACH));
    assert_eq!(table.max_threads(), RACERS * EACH);
    assert_pages(&table, (RACERS * EACH).div_ceil(SLOTS_PER_PAGE));
    free_pages(&table);
}

pub(super) mod claim;
