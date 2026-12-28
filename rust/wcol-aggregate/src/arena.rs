//! The arena a holder keeps its held states in: a table's, a combiner's, a spill group's or a
//! ranked group's. A held state is an aggregate's bytes that vary in length, which its row's
//! words point at with a [`Slot`]: a sketch (`sketch.rs`) or a text MIN or MAX's value
//! (`text.rs`), the two [`Kind`]s. A state's first byte says which it is, and its first
//! [`HEAD`] bytes how long it is ([`len`]), wherever it lies: in an arena, a frame's payload or
//! a spill block.
//!
//! An [`Arena`] allocates by bumping. A state that outgrows its slot moves to a new one, and
//! the old slot is abandoned until [`Arena::clear`]. Nothing allocates after [`Arena::new`].

use crate::{filled, ConfigError};
use crate::{sketch, text};

/// A state's head: its kind's tag, then a `u32` its length follows from.
pub const HEAD: usize = 5;
const _: () = assert!(HEAD == sketch::HEAD);

/// What a held state is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// An `approx_count_distinct`'s HyperLogLog sketch, sparse or dense.
    Sketch,
    /// A text MIN or MAX's value.
    Text,
}

impl Kind {
    /// The state of an aggregate that has seen no values, as frames and spill runs carry an
    /// empty one.
    pub fn empty(self) -> &'static [u8] {
        match self {
            Kind::Sketch => &sketch::EMPTY,
            Kind::Text => &text::EMPTY,
        }
    }

    /// The longest state of this kind.
    pub const fn max_bytes(self) -> usize {
        match self {
            Kind::Sketch => sketch::MAX_SKETCH,
            Kind::Text => text::MAX_STATE,
        }
    }

    /// The length of the state of this kind whose first [`HEAD`] bytes are `head`, or `None`
    /// when no valid one starts so: for framing bytes not yet checked, as a spill run's.
    pub fn framed_len(self, head: &[u8]) -> Option<usize> {
        match self {
            Kind::Sketch => sketch::framed_len(head),
            Kind::Text if head[0] == text::TEXT => text::framed_len(head),
            Kind::Text => None,
        }
    }

    /// Whether `state` is exactly one valid state of this kind.
    pub fn is_valid(self, state: &[u8]) -> bool {
        match self {
            Kind::Sketch => sketch::is_valid(state),
            Kind::Text => text::is_valid(state),
        }
    }
}

/// The length of the state `state` starts with.
pub fn len(state: &[u8]) -> usize {
    match state[0] {
        text::TEXT => text::len(state),
        _ => sketch::len(state),
    }
}

/// Where a state lies in its holder's bytes, and the bytes it may grow into there. A row holds
/// it as one word ([`Slot::word`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot {
    at: u32,
    capacity: u32,
}

impl Slot {
    /// The state in `range` of its holder's bytes, which a `u32` reaches (a frame's payload, a
    /// run group's states): nothing to grow into.
    pub fn of(range: core::ops::Range<usize>) -> Self {
        Self {
            at: range.start as u32,
            capacity: range.len() as u32,
        }
    }

    pub fn word(self) -> u64 {
        u64::from(self.at) | u64::from(self.capacity) << 32
    }

    pub fn from_word(word: u64) -> Self {
        Self {
            at: word as u32,
            capacity: (word >> 32) as u32,
        }
    }

    /// The bytes of its holder the slot spans, for a slot known to lie in them: the end of one
    /// read from a frame not yet checked may be past a 32-bit `usize`.
    pub fn range(self) -> core::ops::Range<usize> {
        self.at as usize..self.at as usize + self.capacity as usize
    }

    /// Where the slot starts in its holder's bytes.
    pub(crate) fn start(self) -> usize {
        self.at as usize
    }

    /// The bytes the slot spans.
    pub(crate) fn capacity(self) -> usize {
        self.capacity as usize
    }
}

/// The state at `slot` in its holder's `bytes`.
pub fn get(bytes: &[u8], slot: Slot) -> &[u8] {
    let bytes = &bytes[slot.range()];
    &bytes[..len(bytes)]
}

/// The arena has no room for a merge's new slot. Nothing was changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Full;

/// A holder's states: bytes and how many are used, allocated by bumping.
pub struct Arena {
    pub(crate) bytes: Box<[u8]>,
    pub(crate) used: usize,
}

impl Arena {
    /// `len` bytes, every slot's offset and capacity fitting a `u32`.
    pub fn new(len: usize) -> Result<Self, ConfigError> {
        u32::try_from(len).map_err(|_| ConfigError::TooLarge)?;
        Ok(Self {
            bytes: filled(len, 0)?,
            used: 0,
        })
    }

    /// Lengthen to `len` bytes, every slot where it was. `len` must fit a `u32`, as in
    /// [`Arena::new`].
    pub(crate) fn grow(&mut self, len: usize) -> Result<(), ConfigError> {
        u32::try_from(len).map_err(|_| ConfigError::TooLarge)?;
        crate::lengthen(&mut self.bytes, len, 0)
    }

    /// Abandon every slot.
    pub fn clear(&mut self) {
        self.used = 0;
    }

    pub fn used(&self) -> usize {
        self.used
    }

    /// The bytes its slots are in.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes[..self.used]
    }

    /// Bytes [`Arena::new`] allocates.
    pub fn capacity(&self) -> usize {
        self.bytes.len()
    }
}

/// Bytes left in `arena`.
pub fn room(arena: &Arena) -> usize {
    arena.bytes.len() - arena.used
}

/// Copy `src` into a new slot of exactly its length, for a holder that only collects states or
/// starts a group afresh. Fails, changing nothing, when the arena has no room.
pub fn copy(arena: &mut Arena, src: &[u8]) -> Result<Slot, Full> {
    if src.len() > room(arena) {
        return Err(Full);
    }
    arena.bytes[arena.used..][..src.len()].copy_from_slice(src);
    Ok(bump(arena, src.len()))
}

/// Take the next `len` bytes of `arena` as a slot.
pub(crate) fn bump(arena: &mut Arena, len: usize) -> Slot {
    // The arena's length fits a `u32` (`Arena::new`), so its offsets and slots do.
    let slot = Slot::of(arena.used..arena.used + len);
    arena.used += len;
    slot
}

// Only a 64-bit target can ask for more than a `u32` reaches.
#[cfg(all(test, target_pointer_width = "64"))]
mod tests {
    use super::*;

    #[test]
    fn an_arena_past_u32_is_too_large() {
        assert_eq!(
            Arena::new(u32::MAX as usize + 1).map(drop),
            Err(ConfigError::TooLarge)
        );
    }
}
