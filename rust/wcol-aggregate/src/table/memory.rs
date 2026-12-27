//! A table's size and the bytes it holds: what it allocated, what its groups used, and
//! clearing and releasing it.

use super::index::{slot_count, Index, EMPTY};
use super::keys::{Keys, Store};
use super::{Find, GroupTable, Part};
use crate::arena::Arena;
use crate::pack::Packing;
use crate::{ConfigError, Invalid};

/// Bytes of an index slot: its tag and its id.
pub(super) const SLOT_BYTES: usize = 5;

/// Groups, and the key and sketch arena bytes they use.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct InUse {
    groups: usize,
    keys: usize,
    sketches: usize,
}

/// Bytes a part of the table allocated, and those its groups used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bytes {
    pub allocated: u64,
    pub live: u64,
}

impl Bytes {
    fn absorb(&mut self, other: Self) {
        self.allocated += other.allocated;
        self.live += other.live;
    }
}

/// Live bytes of aggregate state rows, by kind: [`crate::agg::Agg::words`] words a group each.
/// AVG is a SUM, which carries its count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct States {
    pub count: u64,
    pub sum_int: u64,
    pub sum_float: u64,
    pub min_max_int: u64,
    pub min_max_float: u64,
    /// A sketch's count and slot; its registers are in [`TableMemory::sketches`].
    pub sketch: u64,
    /// A text MIN or MAX's count and slot; its value is in [`TableMemory::sketches`].
    pub min_max_text: u64,
}

/// A table's bytes when it held the most groups, by what holds them ([`memory`]). Live is what
/// those groups used; allocated less live is the index's headroom (it is at most three quarters full)
/// and capacity grown for groups that never came.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableMemory {
    /// Tables counted.
    pub tables: u64,
    /// Groups held, and the groups there was room for.
    pub groups: u64,
    pub capacity: u64,
    /// Index slots; live is one a group. `index_least` is the index of a table sized for
    /// exactly these groups, so `index_least - index.live` is what the load factor costs.
    pub index: Bytes,
    pub index_least: u64,
    /// Each group's key hash, and its key's end offset.
    pub hashes: Bytes,
    pub offsets: Bytes,
    /// The key arena; `key_fixed` of its live bytes are keys' NULL masks, numeric parts and
    /// string lengths, the rest string values.
    pub keys: Bytes,
    pub key_fixed: u64,
    /// Aggregate state rows, and their live bytes by kind.
    pub rows: Bytes,
    pub states: States,
    /// The sketch arena; live counts slots in use, those that sketches abandoned as they grew
    /// included (less than four times the live sketches' bytes, [`crate::sketch`]).
    pub sketches: Bytes,
    /// The owner's group ids, sorted to flush, spill or output: not the table's, but a
    /// group's all the same.
    pub order: Bytes,
}

impl TableMemory {
    pub fn absorb(&mut self, other: Self) {
        self.tables += other.tables;
        self.groups += other.groups;
        self.capacity += other.capacity;
        self.index.absorb(other.index);
        self.index_least += other.index_least;
        self.hashes.absorb(other.hashes);
        self.offsets.absorb(other.offsets);
        self.keys.absorb(other.keys);
        self.key_fixed += other.key_fixed;
        self.rows.absorb(other.rows);
        let (s, o) = (&mut self.states, other.states);
        s.count += o.count;
        s.sum_int += o.sum_int;
        s.sum_float += o.sum_float;
        s.min_max_int += o.min_max_int;
        s.min_max_float += o.min_max_float;
        s.sketch += o.sketch;
        s.min_max_text += o.min_max_text;
        self.sketches.absorb(other.sketches);
        self.order.absorb(other.order);
    }

    /// Every part's bytes.
    pub fn total(&self) -> Bytes {
        let mut total = Bytes::default();
        for part in [
            self.index,
            self.hashes,
            self.offsets,
            self.keys,
            self.rows,
            self.sketches,
            self.order,
        ] {
            total.absorb(part);
        }
        total
    }
}

/// Breakdown of [`grow`]: exclusive nanoseconds, hashes never recomputed.
///
/// [`grow`]: super::grow
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct GrowNs {
    pub reserve: u64,
    pub slots: u64,
    pub reindex: u64,
}

/// A table's size: its groups, and the bytes of its key and sketch arenas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableSize {
    pub groups: usize,
    pub key_bytes: usize,
    pub sketch_bytes: usize,
}

impl TableSize {
    /// This size's count or bytes of `part`.
    pub(crate) fn of(self, part: Part) -> usize {
        match part {
            Part::Groups => self.groups,
            Part::Keys => self.key_bytes,
            Part::Sketches => self.sketch_bytes,
        }
    }
}

/// Bytes [`GroupTable::new`] allocates. [`Invalid::Groups`] when `groups` is outside
/// `1..u32::MAX` (ids must fit the index's `u32`s), [`Invalid::KeyArena`] when canonical keys'
/// offsets would not fit a `u32`, and `TooLarge` when sketch slots would not, or the size
/// overflows. Packed keys take their length a group, whatever `key_bytes` says.
///
/// The caller makes `key_bytes` hold the longest key, and `sketch_bytes` a longest sketch of
/// each aggregate, so every row fits an empty table and a spill always makes progress.
pub fn bytes_for(
    size: TableSize,
    state_bytes: usize,
    packing: &Packing,
) -> Result<usize, ConfigError> {
    let TableSize {
        groups,
        key_bytes,
        sketch_bytes,
    } = size;
    if !(1..u32::MAX as usize).contains(&groups) {
        return Err(ConfigError::Invalid(Invalid::Groups));
    }
    if u32::try_from(key_bytes).is_err() && *packing == Packing::Canonical {
        return Err(ConfigError::Invalid(Invalid::KeyArena));
    }
    if u32::try_from(sketch_bytes).is_err() {
        return Err(ConfigError::TooLarge);
    }
    let total = || {
        let (keys, hashes) = key_buffers(groups, packing)?;
        let arena = match packing {
            Packing::Fixed(_) => 0,
            Packing::Canonical => key_bytes,
        };
        let states = groups.checked_mul(state_bytes)?;
        let index = slot_count(groups)?.checked_mul(SLOT_BYTES)?;
        keys.checked_add(arena)?
            .checked_add(hashes)?
            .checked_add(states)?
            .checked_add(index)?
            .checked_add(sketch_bytes)
    };
    total().ok_or(ConfigError::TooLarge)
}

/// Bytes of a table's key buffers for `groups`, but a canonical key arena: its packed keys, or
/// its canonical keys' end offsets, and its hashes. `None` past `usize`.
pub(super) fn key_buffers(groups: usize, packing: &Packing) -> Option<(usize, usize)> {
    let keys = match packing {
        Packing::Fixed(fixed) => groups.checked_mul(fixed.key_len())?,
        Packing::Canonical => groups.checked_add(1)?.checked_mul(4)?,
    };
    Some((keys, groups.checked_mul(8)?))
}

pub(crate) fn grow_tick() -> Option<std::time::Instant> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Some(std::time::Instant::now())
    }
    #[cfg(target_arch = "wasm32")]
    {
        None
    }
}

pub(crate) fn grow_elapsed(start: Option<std::time::Instant>) -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        start
            .and_then(|t| u64::try_from(t.elapsed().as_nanos()).ok())
            .unwrap_or(0)
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = start;
        0
    }
}

fn in_use(t: &GroupTable) -> InUse {
    InUse {
        groups: t.len,
        keys: t.keys.used(),
        sketches: t.sketches.used(),
    }
}

/// Record what the table uses if it holds the most groups yet: called before groups are dropped.
pub(super) fn note_fullest(t: &mut GroupTable) {
    if t.len > t.fullest.groups {
        t.fullest = in_use(t);
    }
}

/// The table's bytes: allocated as it is now, which no part shrinks, and live when it held the
/// most groups, its states split by kind at their columns' widths now. A canonical key's fixed
/// part is `key_fixed` bytes ([`crate::schema::Schema::key_fixed`]), and a packed key is all
/// fixed. The order is the owner's to fill.
pub(crate) fn memory(t: &GroupTable, key_fixed: usize) -> TableMemory {
    let now = in_use(t);
    let used = match now.groups >= t.fullest.groups {
        true => now,
        false => t.fullest,
    };
    let (n, words) = (used.groups as u64, |len: usize| 8 * len as u64);
    let states = t.states.kinds(n);
    let hashes = Bytes {
        allocated: words(t.keys.hashes.capacity()),
        live: words(used.groups),
    };
    let (keys, key_fixed, offsets) = match &t.keys.store {
        Store::Fixed(s) => (s.bytes.capacity(), s.packing.key_len(), Bytes::default()),
        Store::Var(s) => (
            s.bytes.capacity(),
            key_fixed,
            Bytes {
                allocated: 4 * s.offsets.capacity() as u64,
                live: 4 * (n + 1),
            },
        ),
    };
    let slot = SLOT_BYTES as u64;
    TableMemory {
        tables: 1,
        groups: n,
        capacity: t.groups as u64,
        index: Bytes {
            allocated: t.index.bytes() as u64,
            live: slot * n,
        },
        index_least: match used.groups {
            0 => 0,
            g => slot_count(g).map_or(0, |slots| slot * slots as u64),
        },
        hashes,
        offsets,
        keys: Bytes {
            allocated: keys as u64,
            live: used.keys as u64,
        },
        key_fixed: n * key_fixed as u64,
        rows: Bytes {
            allocated: t.states.allocated() as u64,
            live: n * t.states.group_bytes() as u64,
        },
        states,
        sketches: Bytes {
            allocated: t.sketches.capacity() as u64,
            live: used.sketches as u64,
        },
        order: Bytes::default(),
    }
}

/// Drop every group, keeping the buffers, for the groups to come to be found as `find` says.
/// Arena bytes stay but are unreachable.
pub(crate) fn clear(t: &mut GroupTable, find: Find) {
    note_fullest(t);
    t.index.tags.fill(EMPTY);
    t.sketches.clear();
    t.keys.truncate(0);
    t.states.truncate(0);
    t.len = 0;
    t.find = find;
}

/// Free every buffer of an empty table, and return the bytes it held, as [`bytes_for`] counts
/// them. The table then has room for nothing until it grows again, and releasing it again
/// frees nothing.
pub(crate) fn release(t: &mut GroupTable) -> Result<usize, ConfigError> {
    debug_assert!(t.is_empty(), "released a table holding groups");
    if t.groups == 0 {
        return Ok(0);
    }
    let size = TableSize {
        groups: t.groups,
        key_bytes: t.capacity(Part::Keys),
        sketch_bytes: t.sketches.capacity(),
    };
    let held = bytes_for(size, t.states.group_bytes(), &packing_of(&t.keys))?;
    (t.len, t.groups) = (0, 0);
    t.keys = t.keys.released();
    t.states.release();
    t.sketches = Arena::new(0)?;
    t.index = Index {
        tags: Vec::new(),
        ids: Vec::new(),
    };
    Ok(held)
}

/// How `keys` are stored.
fn packing_of(keys: &Keys) -> Packing {
    match &keys.store {
        Store::Fixed(s) => Packing::Fixed(s.packing.clone()),
        Store::Var(_) => Packing::Canonical,
    }
}
