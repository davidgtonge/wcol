//! The probe index: slots of a tag and a group id, and how a key finds its group's.

use super::memory::SLOT_BYTES;
use crate::bytes::le_u64;
use crate::{vec_with, ConfigError};

/// Slots of a tag and a group id each, in groups of eight. An empty slot's tag is [`EMPTY`].
pub(super) struct Index {
    pub(super) tags: Vec<u8>,
    pub(super) ids: Vec<u32>,
}

pub(super) const EMPTY: u8 = 0x80;
const LANES: u64 = 0x0101_0101_0101_0101;
const HIGH: u64 = 0x8080_8080_8080_8080;

/// How [`group`] gives each key its group.
///
/// [`group`]: super::group
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Find {
    /// The table's group of the key, or one inserted for it: a key is in one group.
    ByKey,
    /// One inserted for it, unindexed, the index left empty: the probe a new key starts with,
    /// which a nearly unique key gains nothing from, is skipped.
    Append,
}

/// Seven bits of a key's hash that choose neither its reducer nor its slot ([`crate::key::Fold`]):
/// the lowest of the high half, which a reducer's keys still spread over.
pub(crate) fn tag_of(hash: u64) -> u8 {
    (hash >> 32) as u8 & 0x7f
}

/// The bytes of `word` equal to `tag`, as their high bits, and maybe some after a true one.
fn matching(word: u64, tag: u8) -> u64 {
    let x = word ^ LANES.wrapping_mul(u64::from(tag));
    x.wrapping_sub(LANES) & !x & HIGH
}

impl Index {
    pub(super) fn new(slots: usize) -> Result<Self, ConfigError> {
        let (mut tags, mut ids) = (vec_with(slots)?, vec_with(slots)?);
        tags.resize(slots, EMPTY);
        ids.resize(slots, 0);
        Ok(Self { tags, ids })
    }

    /// Its slots to look up and write: as slices, which keep their bounds in registers while a
    /// batch writes slots.
    pub(super) fn slots(&mut self) -> Slots<'_> {
        Slots {
            tags: &mut self.tags,
            ids: &mut self.ids,
        }
    }

    /// Put groups `0..len` back by their hashes into an emptied index. Every key is distinct,
    /// so each goes in the first empty slot of its probe.
    pub(super) fn rebuild(&mut self, len: usize, hash: impl Fn(usize) -> u64) {
        self.tags.fill(EMPTY);
        let mut slots = self.slots();
        for id in 0..len {
            let hash = hash(id);
            let slot = slots.find(hash, |_| false).expect_err("distinct keys");
            slots.put(slot, hash, id);
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.tags.len() + 4 * self.ids.len()
    }
}

/// An [`Index`]'s slots, borrowed.
pub(super) struct Slots<'a> {
    pub(super) tags: &'a mut [u8],
    pub(super) ids: &'a mut [u32],
}

impl Slots<'_> {
    /// `Ok(slot)` of the group `same` accepts among those whose tag is `hash`'s, or `Err(slot)`:
    /// the empty slot where its group goes.
    pub(super) fn find(&self, hash: u64, same: impl Fn(usize) -> bool) -> Result<usize, usize> {
        let mask = self.tags.len() / 8 - 1;
        let tag = tag_of(hash);
        let (mut group, mut step) = (hash as usize & mask, 0);
        loop {
            let at = group * 8;
            let word = le_u64(self.tags, at);
            let mut found = matching(word, tag);
            while found != 0 {
                let slot = at + found.trailing_zeros() as usize / 8;
                if self.tags[slot] == tag && same(self.ids[slot] as usize) {
                    return Ok(slot);
                }
                found &= found - 1;
            }
            let empty = word & HIGH;
            if empty != 0 {
                return Err(at + empty.trailing_zeros() as usize / 8);
            }
            step += 1;
            group = (group + step) & mask;
        }
    }

    /// Fetch the slots where each hash's probe starts, tags and ids: [`Slots::find`] then finds
    /// them in cache, and the fetches' misses overlap. Natively each is a [`prefetch`], which
    /// also takes the group's last id: a group's ids may end in the next cache line, where a new
    /// key's slot mostly is once the index fills. wasm32 reads them instead, waiting for each
    /// line, and keeps what it read from the optimizer, which would otherwise drop the reads.
    pub(super) fn warm(&self, hashes: &[u64]) {
        let mask = self.tags.len() / 8 - 1;
        let mut read = 0;
        for &hash in hashes {
            let at = (hash as usize & mask) * 8;
            if PREFETCHES {
                let ids = self.ids.as_ptr().wrapping_add(at);
                prefetch(self.tags.as_ptr().wrapping_add(at));
                prefetch(ids);
                prefetch(ids.wrapping_add(7));
            } else {
                read ^= le_u64(self.tags, at) ^ u64::from(self.ids[at]);
            }
        }
        std::hint::black_box(read);
    }

    /// The group of the first slot of `hash`'s first group of eight whose tag is `hash`'s: the
    /// key [`Slots::find`] compares first, mostly the one it finds.
    pub(super) fn candidate(&self, hash: u64) -> Option<usize> {
        let groups = self.tags.as_chunks::<8>().0;
        let group = hash as usize & (groups.len() - 1);
        let found = matching(u64::from_le_bytes(groups[group]), tag_of(hash));
        (found != 0).then(|| self.ids[group * 8 + found.trailing_zeros() as usize / 8] as usize)
    }

    pub(super) fn put(&mut self, slot: usize, hash: u64, id: usize) {
        self.tags[slot] = tag_of(hash);
        // Ids are below `u32::MAX` ([`bytes_for`]).
        self.ids[slot] = id as u32;
    }
}

/// Whether the target has a [`prefetch`]: natively. wasm32 has none.
pub(super) const PREFETCHES: bool = cfg!(any(target_arch = "x86_64", target_arch = "aarch64"));

/// Start bringing the cache line at `p` into the cache, and return at once: a hint, which reads
/// nothing the program sees. A target without one ([`PREFETCHES`]) does nothing.
#[cfg_attr(
    any(target_arch = "x86_64", target_arch = "aarch64"),
    expect(unsafe_code, reason = "the CPU's prefetch instruction")
)]
#[inline(always)]
pub(super) fn prefetch<T>(p: *const T) {
    // SAFETY: a prefetch never faults, whatever its address, and changes no state the program
    // can read.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(p.cast())
    };
    // SAFETY: as on x86-64; the instruction reads only its address's register, and writes no
    // register, memory or flag.
    #[cfg(target_arch = "aarch64")]
    unsafe {
        core::arch::asm!(
            "prfm pldl1keep, [{0}]",
            in(reg) p,
            options(nostack, readonly, preserves_flags),
        )
    };
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = p;
}

/// Whether [`group`] fetches a batch's index slots ahead ([`Slots::warm`]): only from an index of
/// [`WARM_FROM`] bytes, whose slots a core's first-level cache cannot hold. A smaller one's are
/// mostly there, and fetching them is only instructions.
///
/// [`group`]: super::group
pub(super) fn warms(slots: usize) -> bool {
    slots * SLOT_BYTES >= WARM_FROM
}

/// The index bytes from which [`group`] fetches ahead: 32 KiB, the smallest first-level data
/// cache of the cores WCOL runs on.
///
/// [`group`]: super::group
const WARM_FROM: usize = 32 << 10;

/// The most groups an index of `slots` holds: three quarters of them, so that a probe soon
/// meets an empty slot.
fn holds(slots: usize) -> usize {
    slots / 4 * 3
}

/// Index slots for `groups`: the fewest that hold them ([`holds`]), a power of two, at least
/// eight. `None` past `usize`.
pub(crate) fn slot_count(groups: usize) -> Option<usize> {
    let mut slots: usize = 8;
    while holds(slots) < groups {
        slots = slots.checked_mul(2)?;
    }
    Some(slots)
}

/// The fewest groups, at least `n`, that fill an index: the most the slots [`slot_count`] gives
/// `n` groups hold. `None` past `usize`.
pub(crate) fn index_full(n: usize) -> Option<usize> {
    slot_count(n).map(holds)
}
