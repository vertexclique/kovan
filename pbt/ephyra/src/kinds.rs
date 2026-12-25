//! Values of every shape: two words, zero-sized, large and over-aligned.

use crate::{Ledger, Tracked};
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicIsize, Ordering};

/// A shape of value a property can be run with.
pub trait Kind: Clone + Eq + Hash + Debug + Send + Sync + 'static {
    /// The shape's name, for messages.
    const NAME: &'static str;
    /// A new value carrying `tag`, counted by `ledger`.
    fn make(ledger: &Ledger, tag: u64) -> Self;
    /// The tag, checked against what the value holds. `None` for a value that holds nothing.
    fn tag(&self) -> Option<u64>;
}

impl Kind for Tracked {
    const NAME: &'static str = "Tracked";
    fn make(ledger: &Ledger, tag: u64) -> Self {
        ledger.make(tag)
    }
    fn tag(&self) -> Option<u64> {
        Some(Tracked::tag(self))
    }
}

/// How many [`Nothing`]s are alive in the process. A ledger counts from what it was when the
/// ledger was made: they carry no id to tell an earlier case's apart.
static NOTHINGS: AtomicIsize = AtomicIsize::new(0);

pub(crate) fn nothings() -> isize {
    NOTHINGS.load(Ordering::SeqCst)
}

/// A zero-sized value. [`Ledger::live`] and [`Ledger::settle`] count its lives.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Nothing(());

impl Nothing {
    fn counted() -> Self {
        NOTHINGS.fetch_add(1, Ordering::SeqCst);
        Nothing(())
    }
}

impl Clone for Nothing {
    fn clone(&self) -> Self {
        Self::counted()
    }
}

impl Drop for Nothing {
    fn drop(&mut self) {
        NOTHINGS.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Kind for Nothing {
    const NAME: &'static str = "Nothing";
    fn make(_ledger: &Ledger, _tag: u64) -> Self {
        Self::counted()
    }
    fn tag(&self) -> Option<u64> {
        None
    }
}

/// The words of a [`Large`] value.
const WORDS: usize = 512;

/// The `at`-th word of the large value of `tag`.
fn word(tag: u64, at: usize) -> u64 {
    tag.rotate_left(17) ^ at as u64
}

/// A [`Tracked`] and 512 words filled from its tag, all compared on every [`Kind::tag`].
#[derive(Clone)]
pub struct Large {
    /// The counted value.
    pub value: Tracked,
    /// The words that follow from its tag.
    pub words: [u64; WORDS],
}

impl Kind for Large {
    const NAME: &'static str = "Large";
    fn make(ledger: &Ledger, tag: u64) -> Self {
        Large {
            value: ledger.make(tag),
            words: std::array::from_fn(|at| word(tag, at)),
        }
    }
    #[track_caller]
    fn tag(&self) -> Option<u64> {
        let tag = self.value.tag();
        let torn = (0..WORDS).find(|&at| self.words[at] != word(tag, at));
        assert_eq!(torn, None, "a large value of tag {tag} holds another word");
        Some(tag)
    }
}

impl PartialEq for Large {
    fn eq(&self, other: &Self) -> bool {
        Kind::tag(self) == Kind::tag(other)
    }
}

impl Eq for Large {}

impl Hash for Large {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
    }
}

impl Debug for Large {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Large({:?})", self.value)
    }
}

/// A [`Tracked`] at an address that is a multiple of 128.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[repr(align(128))]
pub struct Aligned(pub Tracked);

impl Kind for Aligned {
    const NAME: &'static str = "Aligned";
    fn make(ledger: &Ledger, tag: u64) -> Self {
        Aligned(ledger.make(tag))
    }
    #[track_caller]
    fn tag(&self) -> Option<u64> {
        let address = std::ptr::from_ref(self).addr();
        assert_eq!(address % 128, 0, "an aligned value lies at {address:#x}");
        Some(self.0.tag())
    }
}
