//! A text MIN or MAX's value, held in its holder's [`Arena`] as tag [`TEXT`], the value's
//! length as a `u32`, then its bytes. Values compare as bytes, as DuckDB's default collation
//! compares them. A value longer than its schema holds (`Schema::max_text`, at most
//! [`MAX_TEXT`]) is an error, never cut: a MIN or MAX of a cut value could be wrong.
//!
//! A value is copied only when it replaces the held one: into the held one's slot when it fits
//! there, else into a new slot, the old one abandoned until [`Arena::clear`]. The arena bounds
//! what a holder takes; abandoned slots only fill it sooner, and the holder then spills or
//! flushes, as it does when sketches fill it.

use crate::arena::{bump, get, room, Arena, Full, Slot, HEAD};
use crate::bytes::le_u32;

pub const TEXT: u8 = 2;
/// The longest value any state holds: a row with two of them, a sketch and a long key still
/// fits a frame. A schema of more of them holds shorter ones ([`Schema::max_text`]).
///
/// [`Schema::max_text`]: crate::schema::Schema::max_text
pub const MAX_TEXT: usize = 16 * 1024;

/// The state of no value, as frames and spill runs carry an empty state.
pub const EMPTY: [u8; HEAD] = [TEXT, 0, 0, 0, 0];

/// Which value a state keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Min,
    Max,
}

impl Side {
    /// Whether `value` replaces `held`.
    fn replaces(self, value: &[u8], held: &[u8]) -> bool {
        match self {
            Side::Min => value < held,
            Side::Max => value > held,
        }
    }
}

/// The length of the text state `state` starts with.
pub fn len(state: &[u8]) -> usize {
    HEAD + le_u32(state, 1) as usize
}

/// The length of the text state whose first [`HEAD`] bytes are `head`, or `None` past
/// [`MAX_TEXT`].
pub fn framed_len(head: &[u8]) -> Option<usize> {
    let value = le_u32(head, 1) as usize;
    (value <= MAX_TEXT).then_some(HEAD + value)
}

/// Whether `state` is exactly one text state.
pub fn is_valid(state: &[u8]) -> bool {
    state.len() >= HEAD && state[0] == TEXT && framed_len(state) == Some(state.len())
}

/// The value of the text state `state` starts with.
pub fn value(state: &[u8]) -> &[u8] {
    &state[HEAD..len(state)]
}

/// Bytes keeping `value` in the state at `dst` (`None`: none yet) allocates in `arena`: none
/// when `value` does not replace the held one, or fits its slot. A caller keeping several
/// values checks their sum against the arena's room first, so that either all are kept or
/// none.
pub fn growth(arena: &Arena, dst: Option<Slot>, value: &[u8], side: Side) -> usize {
    match dst {
        Some(slot) if !side.replaces(value, self::value(get(arena.bytes(), slot))) => 0,
        Some(slot) if HEAD + value.len() <= slot.capacity() => 0,
        _ => HEAD + value.len(),
    }
}

/// Keep `value`, at most [`MAX_TEXT`] bytes, in the state at `dst` (`None`: none yet) when it
/// replaces the held one, returning where the state lies: in `dst`'s slot, or in a new one.
/// Fails, changing nothing, when the arena has no room for a new slot ([`growth`]).
pub fn merge(arena: &mut Arena, dst: Option<Slot>, value: &[u8], side: Side) -> Result<Slot, Full> {
    debug_assert!(value.len() <= MAX_TEXT);
    let slot = match dst {
        Some(slot) if !side.replaces(value, self::value(get(arena.bytes(), slot))) => {
            return Ok(slot)
        }
        Some(slot) if HEAD + value.len() <= slot.capacity() => slot,
        _ if HEAD + value.len() > room(arena) => return Err(Full),
        _ => bump(arena, HEAD + value.len()),
    };
    let out = &mut arena.bytes[slot.range()];
    out[0] = TEXT;
    // At most `MAX_TEXT`.
    out[1..HEAD].copy_from_slice(&(value.len() as u32).to_le_bytes());
    out[HEAD..][..value.len()].copy_from_slice(value);
    Ok(slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(value: &[u8]) -> Vec<u8> {
        let mut out = EMPTY.to_vec();
        out[1..HEAD].copy_from_slice(&(value.len() as u32).to_le_bytes());
        out.extend_from_slice(value);
        out
    }

    /// The value `values` leave, kept one at a time, and the arena's bytes used.
    fn keep(side: Side, values: &[&[u8]]) -> (Vec<u8>, usize) {
        let (mut arena, mut slot) = (Arena::new(1 << 10).unwrap(), None);
        for value in values {
            assert!(growth(&arena, slot, value, side) <= room(&arena));
            slot = Some(merge(&mut arena, slot, value, side).unwrap());
        }
        let state = get(arena.bytes(), slot.unwrap());
        assert!(is_valid(state));
        (value(state).to_vec(), arena.used())
    }

    #[test]
    fn values_compare_as_bytes() {
        let values: [&[u8]; 5] = [b"b", b"", b"ab", "é".as_bytes(), b"Z"];
        assert_eq!(keep(Side::Min, &values).0, b"");
        assert_eq!(keep(Side::Max, &values).0, "é".as_bytes());
        // Ties keep the held value: equal bytes either way.
        assert_eq!(keep(Side::Min, &[b"a", b"a"]).0, b"a");
    }

    /// A value is copied only when it replaces the held one: into its slot when it fits.
    #[test]
    fn a_value_replaces_in_place_when_it_fits() {
        let (_, used) = keep(Side::Min, &[b"dddd", b"zzzzzzzz", b"cc", b"a"]);
        assert_eq!(used, HEAD + 4);
        let (value, used) = keep(Side::Min, &[b"d", b"cccc", b"b"]);
        assert_eq!((value.as_slice(), used), (&b"b"[..], 2 * HEAD + 1 + 4));
        let mut arena = Arena::new(HEAD + 2).unwrap();
        let slot = merge(&mut arena, None, b"bb", Side::Max).unwrap();
        assert_eq!(growth(&arena, Some(slot), b"a", Side::Max), 0);
        assert_eq!(growth(&arena, Some(slot), b"ccc", Side::Max), HEAD + 3);
        assert_eq!(merge(&mut arena, Some(slot), b"ccc", Side::Max), Err(Full));
        assert_eq!(get(arena.bytes(), slot), state(b"bb"));
        assert_eq!(merge(&mut arena, Some(slot), b"cc", Side::Max), Ok(slot));
        assert_eq!(get(arena.bytes(), slot), state(b"cc"));
    }

    #[test]
    fn a_state_frames_its_value() {
        let long = vec![b'x'; MAX_TEXT];
        assert!(is_valid(&state(&long)));
        assert!(is_valid(&EMPTY));
        let mut longer = state(&long);
        longer.push(b'x');
        longer[1..HEAD].copy_from_slice(&(MAX_TEXT as u32 + 1).to_le_bytes());
        assert!(!is_valid(&longer));
        assert_eq!(framed_len(&longer[..HEAD]), None);
        let short = state(b"abc");
        assert!(!is_valid(&short[..short.len() - 1]));
        assert!(!is_valid(&[&short[..], b"d"].concat()));
        assert!(!is_valid(&[crate::sketch::SPARSE, 0, 0, 0, 0]));
        assert_eq!((len(&short), value(&short)), (HEAD + 3, &b"abc"[..]));
    }
}
