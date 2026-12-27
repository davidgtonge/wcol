//! Keeping some of a table's groups, and growing, shrinking, widening and reindexing it.

use super::index::Index;
use super::keys::Store;
use super::memory::{key_buffers, note_fullest};
use super::{slot_count, Find, GroupTable, Part};
use crate::columns::Widen;
use crate::pack::Packing;
use crate::{regrow, ConfigError};

/// Keep the groups whose count in row word `word` is within `counts`. `ids` holds at least the
/// table's groups.
pub(crate) fn retain_counts(
    t: &mut GroupTable,
    word: usize,
    counts: std::ops::RangeInclusive<u64>,
    ids: &mut [u32],
) {
    let mut kept = 0;
    t.each_count(word, |id, count| {
        if counts.contains(&count) {
            ids[kept] = id as u32;
            kept += 1;
        }
    });
    if kept < t.len() {
        retain_ids(t, &mut ids[..kept]);
    }
}

/// Keep only `ids`, in increasing id order, and rebuild the index. `ids` is sorted in place.
pub(crate) fn retain_ids(t: &mut GroupTable, ids: &mut [u32]) {
    ids.sort_unstable();
    for (kept, &id) in ids.iter().enumerate() {
        // Kept groups move only towards the front, so group `id` is read before it is written
        // over.
        t.keys.move_key(id as usize, kept);
    }
    t.states.retain(ids);
    compact_len(t, ids.len());
    reindex(t);
}

/// Keep the first `kept` groups. The kept ones have moved to the front, but no length has
/// changed yet, so what the table used before is still read.
pub(super) fn compact_len(t: &mut GroupTable, kept: usize) {
    note_fullest(t);
    t.len = kept;
    t.keys.truncate(kept);
    t.states.truncate(kept);
}

/// Grow `part` to hold `to` groups or bytes, at least what it holds. Key, row and hash buffers
/// reserve capacity without zeroing unused slots. Growing the groups rebuilds the index, whose
/// size follows them, from stored hashes. A refusal before the index leaves
/// extra reserved capacity, which is harmless. Packed keys grow with the groups, so growing
/// their key bytes does nothing.
pub(crate) fn grow(t: &mut GroupTable, part: Part, to: usize) -> Result<(), ConfigError> {
    match part {
        Part::Groups => {
            let slots = slot_count(to).ok_or(ConfigError::TooLarge)?;
            t.states.reserve(to)?;
            t.keys.grow_groups(to)?;
            t.groups = to;
            if slots > t.index.tags.len() {
                // The old index is freed before the new one is allocated: the bytes granted for
                // old buffers do not count it ([`largest_buffer`]), and one its groups do not
                // fill may be larger than any they do. A refusal leaves the table with no
                // index: it must not be read again, which holds because `OutOfMemory` ends its
                // reducer.
                t.index = Index {
                    tags: Vec::new(),
                    ids: Vec::new(),
                };
                t.index = Index::new(slots)?;
                reindex(t);
            }
        }
        Part::Keys => {
            if let Store::Var(s) = &mut t.keys.store {
                regrow(&mut s.bytes, to)?;
                s.capacity = to;
            }
        }
        Part::Sketches => t.sketches.grow(to)?,
    }
    Ok(())
}

/// Give the empty table room for `to` groups, fewer than it has, its key and sketch arenas
/// kept: what an emptied table gives up so that a column widens within the bytes it holds.
/// A refusal leaves the table with too little room to be used again, which holds because
/// `OutOfMemory` ends its reducer.
pub(crate) fn shrink_groups(t: &mut GroupTable, to: usize) -> Result<(), ConfigError> {
    debug_assert!(
        t.is_empty() && to <= t.groups,
        "shrank a table holding groups"
    );
    let slots = slot_count(to).ok_or(ConfigError::TooLarge)?;
    // Each buffer is freed before its smaller one is allocated: nothing in them is kept.
    t.states.release();
    t.states.reserve(to)?;
    t.keys.shrink_groups(to)?;
    t.groups = to;
    if slots < t.index.tags.len() {
        t.index = Index {
            tags: Vec::new(),
            ids: Vec::new(),
        };
        t.index = Index::new(slots)?;
    }
    Ok(())
}

/// Widen a column to take what [`Short::Wide`] stopped at, keeping its room for the
/// table's groups ([`Columns::widen`]): its old values are held beside the new while they are
/// copied, unless the table is empty.
///
/// [`Columns::widen`]: crate::columns::Columns::widen
/// [`Short::Wide`]: super::Short::Wide
pub(crate) fn widen(t: &mut GroupTable, w: Widen) -> Result<(), ConfigError> {
    t.states.widen(w, t.groups)
}

/// Bytes of the largest buffer of `part` at a capacity of `n` groups or bytes that growing it
/// from there holds beside its new one, the widest state column `column` bytes a group. Not
/// the index, which [`grow`] frees first.
pub(crate) fn largest_buffer(
    part: Part,
    n: usize,
    column: usize,
    packing: &Packing,
) -> Result<usize, ConfigError> {
    let largest = || match (part, packing) {
        (Part::Groups, _) => {
            let (keys, hashes) = key_buffers(n, packing)?;
            Some(keys.max(hashes).max(n.checked_mul(column)?))
        }
        (Part::Keys, Packing::Fixed(_)) => Some(0),
        (Part::Keys, Packing::Canonical) | (Part::Sketches, _) => Some(n),
    };
    largest().ok_or(ConfigError::TooLarge)
}

/// Index the groups again, unless they are appended, which leaves the index empty.
pub(super) fn reindex(t: &mut GroupTable) {
    let indexed = match t.find {
        Find::ByKey => t.len,
        Find::Append => 0,
    };
    let keys = &t.keys;
    t.index.rebuild(indexed, |id| keys.hash(id));
}
