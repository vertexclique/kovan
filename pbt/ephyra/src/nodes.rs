//! kovan's raw interface, as the properties use it: boxed nodes in [`Atomic`] cells, retired
//! when an exchange unlinks them, and read back under a guard.
//!
//! A cell of these functions holds null or a node made by [`node`] that was not retired. Every
//! function that reads or retires what a cell names is `unsafe` for that reason.

use crate::{Ledger, Tracked, heap};
use ephyra::prelude::*;
use kovan::{Atomic, Guard, RetiredNode, Shared, pin, retire};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

/// A node as `retire` wants it: boxed, its `RetiredNode` first.
#[repr(C)]
pub struct Node<T = Tracked> {
    _retired: RetiredNode,
    /// What the node carries.
    pub value: T,
}

/// A new boxed node holding `value`, which nothing names yet. Its header is made by
/// `RetiredNode::new` and by `RetiredNode::default` in turn.
pub fn node<T: Send + 'static>(value: T) -> *mut Node<T> {
    static BY_DEFAULT: AtomicBool = AtomicBool::new(false);
    let header = if BY_DEFAULT.fetch_xor(true, Ordering::Relaxed) {
        RetiredNode::default()
    } else {
        RetiredNode::new()
    };
    Box::into_raw(Box::new(Node {
        _retired: header,
        value,
    }))
}

/// `node` as the `Shared` kovan's operations take.
///
/// # Safety
///
/// `node` is null or a node made by [`node`] that nothing has retired yet, and the answer is
/// not used past a retire of it.
pub unsafe fn shared<'g, T>(node: *mut Node<T>) -> Shared<'g, Node<T>> {
    // SAFETY: the caller's contract.
    unsafe { Shared::from_raw(node) }
}

/// Retires `node`. Nothing for null.
///
/// # Safety
///
/// `node` is null or a node made by [`node`], unlinked from every cell, which no one else
/// retires.
pub unsafe fn retire_node<T: Send + 'static>(node: *mut Node<T>) {
    if !node.is_null() {
        // SAFETY: a boxed `Node`, whose first field is its `RetiredNode`, retired here and,
        // by the caller's contract, nowhere else.
        unsafe { retire(node) };
    }
}

/// Where the node an exchange replaced is retired.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum Retire {
    /// Once the guard of the exchange has dropped.
    AfterTheGuard,
    /// While the guard of the exchange is held.
    UnderTheGuard,
}

/// Puts `new` in `cell` and retires the node it replaced.
///
/// # Safety
///
/// `cell` holds null or a node made by [`node`] that nothing has retired, and no other cell
/// names that node. `new` is null or such a node, which no cell names yet.
pub unsafe fn exchange<T: Send + 'static>(
    cell: &Atomic<Node<T>>,
    new: *mut Node<T>,
    place: Retire,
) {
    let guard = pin();
    // SAFETY: the caller's contract on `new`.
    let old = cell
        .swap(unsafe { shared(new) }, Ordering::AcqRel, &guard)
        .as_raw();
    // SAFETY (both arms): the swap unlinked `old` from the one cell that named it.
    match place {
        Retire::AfterTheGuard => {
            drop(guard);
            unsafe { retire_node(old) };
        }
        Retire::UnderTheGuard => {
            unsafe { retire_node(old) };
            drop(guard);
        }
    }
}

/// A value read under a guard: what it was then, and where.
pub struct Seen {
    /// The value's id.
    pub id: u64,
    /// The value's tag.
    pub tag: u64,
    node: *const Node,
}

/// Loads `cell` under `guard` and reads the value it names, if any.
///
/// # Safety
///
/// `cell` holds null or a node made by [`node`], retired only after it was unlinked.
pub unsafe fn look(cell: &Atomic<Node>, guard: &Guard) -> Option<Seen> {
    let loaded = cell.load(Ordering::Acquire, guard);
    // SAFETY: loaded under `guard`, which outlives the reference.
    let node = unsafe { loaded.as_ref() }?;
    Some(Seen {
        id: node.value.id(),
        tag: node.value.tag(),
        node,
    })
}

/// [`look`], failing when the value it found was freed already.
///
/// # Safety
///
/// As [`look`].
pub unsafe fn read(cell: &Atomic<Node>, guard: &Guard, ledger: &Ledger) -> Option<Seen> {
    // SAFETY: the caller's contract.
    let seen = unsafe { look(cell, guard) }?;
    assert!(
        ledger.is_alive(seen.id),
        "a cell named a value already freed"
    );
    Some(seen)
}

/// Whether the value `seen` was read from is still the one it was.
///
/// # Safety
///
/// The guard `seen` was read under is alive.
pub unsafe fn kept(seen: &Seen, ledger: &Ledger) -> bool {
    // SAFETY: the caller's contract: the node is protected by a live guard.
    ledger.is_alive(seen.id) && unsafe { (*seen.node).value.tag() } == seen.tag
}

/// On a fresh thread: exchanges `new` into `cell`, retires what it replaced, flushes, and ends.
/// The thread is joined, its exit over, before this returns.
///
/// # Safety
///
/// As [`exchange`].
pub unsafe fn replaced_elsewhere<T: Send + Sync + 'static>(
    cell: &Atomic<Node<T>>,
    new: *mut Node<T>,
) {
    let new = new as usize;
    let counted = heap::counting();
    thread::scope(|scope| {
        let replacing = scope.spawn(move || {
            heap::count(counted);
            // SAFETY: the caller's contract.
            unsafe { exchange(cell, new as *mut Node<T>, Retire::AfterTheGuard) };
            kovan::flush();
        });
        if let Err(panic) = replacing.join() {
            std::panic::resume_unwind(panic);
        }
    });
}
