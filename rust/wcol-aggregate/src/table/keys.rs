//! The groups' keys and their hashes, as the schema's packing stores them.

use super::index::prefetch;
use crate::pack::{Fixed, Packing};
use crate::{regrow, vec_with, ConfigError};

/// The groups' keys, as their schema's [`Packing`] stores them, and each key's hash, which
/// a packed key's bytes cannot give back.
pub(super) struct Keys {
    pub(super) hashes: Vec<u64>,
    pub(super) store: Store,
}

pub(super) enum Store {
    Fixed(Packed),
    Var(Canonical),
}

/// Packed keys, back to back.
pub(super) struct Packed {
    pub(super) packing: Fixed,
    pub(super) bytes: Vec<u8>,
}

/// Canonical keys in an arena of `capacity` bytes: `len + 1` end offsets from 0, capacity
/// `groups + 1`.
pub(super) struct Canonical {
    pub(super) capacity: usize,
    pub(super) offsets: Vec<u32>,
    pub(super) bytes: Vec<u8>,
}

/// A store of keys as a batch finds and inserts them ([`group`]): each kind compiles into the
/// batch's loops of its own, so no key matches on its kind.
///
/// [`group`]: super::group
pub(super) trait KeyStore {
    /// Key `id`.
    fn key(&self, id: usize) -> &[u8];

    /// The bytes its keys are in, end to end, and while a batch puts keys in, those it reserved
    /// past them.
    fn bytes(&mut self) -> &mut Vec<u8>;

    /// Bytes of keys it has room for past those it holds: for packed keys, room for every
    /// group's.
    fn room(&self) -> usize;

    /// Keys put in its bytes end at `ends`: an arena's offsets.
    fn ended(&mut self, ends: impl Iterator<Item = usize>);

    /// Reads after the index's that comparing a key waits on, each for the one before: one, the
    /// key's bytes, or two, its offset in the arena, then its bytes.
    const READS: usize;

    /// Prefetch read `read` of comparing key `id`, those before it already in cache.
    fn warm(&self, id: usize, read: usize);
}

impl KeyStore for Packed {
    fn key(&self, id: usize) -> &[u8] {
        let len = self.packing.key_len();
        &self.bytes[id * len..][..len]
    }

    fn bytes(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    fn room(&self) -> usize {
        self.bytes.capacity() - self.bytes.len()
    }

    fn ended(&mut self, _: impl Iterator<Item = usize>) {}

    const READS: usize = 1;

    fn warm(&self, id: usize, _: usize) {
        prefetch(
            self.bytes
                .as_ptr()
                .wrapping_add(id * self.packing.key_len()),
        );
    }
}

impl KeyStore for Canonical {
    fn key(&self, id: usize) -> &[u8] {
        &self.bytes[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    fn bytes(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    fn room(&self) -> usize {
        self.capacity - self.bytes.len()
    }

    fn ended(&mut self, ends: impl Iterator<Item = usize>) {
        // Within the arena, whose length fits a `u32`.
        self.offsets.extend(ends.map(|end| end as u32));
    }

    const READS: usize = 2;

    fn warm(&self, id: usize, read: usize) {
        match read {
            0 => prefetch(self.offsets.as_ptr().wrapping_add(id)),
            _ => prefetch(self.bytes.as_ptr().wrapping_add(self.offsets[id] as usize)),
        }
    }
}

impl Keys {
    pub(super) fn new(
        groups: usize,
        key_bytes: usize,
        packing: &Packing,
    ) -> Result<Self, ConfigError> {
        let store = match packing {
            Packing::Fixed(fixed) => Store::Fixed(Packed {
                packing: fixed.clone(),
                bytes: vec_with(
                    groups
                        .checked_mul(fixed.key_len())
                        .ok_or(ConfigError::TooLarge)?,
                )?,
            }),
            Packing::Canonical => {
                let mut offsets = vec_with(groups + 1)?;
                offsets.push(0);
                Store::Var(Canonical {
                    capacity: key_bytes,
                    offsets,
                    bytes: vec_with(key_bytes)?,
                })
            }
        };
        Ok(Keys {
            hashes: vec_with(groups)?,
            store,
        })
    }

    pub(super) fn key(&self, id: usize) -> &[u8] {
        match &self.store {
            Store::Fixed(s) => s.key(id),
            Store::Var(s) => s.key(id),
        }
    }

    pub(super) fn hash(&self, id: usize) -> u64 {
        self.hashes[id]
    }

    /// Keep the first `groups` keys.
    pub(super) fn truncate(&mut self, groups: usize) {
        self.hashes.truncate(groups);
        match &mut self.store {
            Store::Fixed(s) => s.bytes.truncate(groups * s.packing.key_len()),
            Store::Var(s) => {
                s.offsets.truncate(groups + 1);
                s.bytes.truncate(s.offsets[groups] as usize);
            }
        }
    }

    /// Move key `from` to `to`, below it, over keys already moved or dropped.
    pub(super) fn move_key(&mut self, from: usize, to: usize) {
        self.hashes[to] = self.hashes[from];
        match &mut self.store {
            Store::Fixed(s) => {
                let len = s.packing.key_len();
                s.bytes.copy_within(from * len..(from + 1) * len, to * len);
            }
            Store::Var(s) => {
                let (start, end) = (s.offsets[from] as usize, s.offsets[from + 1] as usize);
                let at = s.offsets[to] as usize;
                s.bytes.copy_within(start..end, at);
                // Within the arena, whose length fits a `u32`.
                s.offsets[to + 1] = (at + end - start) as u32;
            }
        }
    }

    /// Room for `groups` groups' keys of an empty store, and no more: their hashes, and their
    /// offsets or for packed keys the keys, freed and then allocated again, so the two are
    /// never held at once. A key arena keeps its room.
    pub(super) fn shrink_groups(&mut self, groups: usize) -> Result<(), ConfigError> {
        self.hashes = Vec::new();
        match &mut self.store {
            Store::Fixed(s) => s.bytes = Vec::new(),
            Store::Var(s) => s.offsets = Vec::new(),
        }
        self.grow_groups(groups)
    }

    /// Bytes the keys of `groups` groups use.
    pub(super) fn used(&self) -> usize {
        match &self.store {
            Store::Fixed(Packed { bytes, .. }) | Store::Var(Canonical { bytes, .. }) => bytes.len(),
        }
    }

    /// Room for `groups` groups' keys: their hashes, and their offsets or for packed keys the
    /// keys.
    pub(super) fn grow_groups(&mut self, groups: usize) -> Result<(), ConfigError> {
        regrow(&mut self.hashes, groups)?;
        match &mut self.store {
            Store::Fixed(s) => regrow(
                &mut s.bytes,
                groups
                    .checked_mul(s.packing.key_len())
                    .ok_or(ConfigError::TooLarge)?,
            ),
            Store::Var(s) => {
                regrow(&mut s.offsets, groups + 1)?;
                // Released, the offsets lost their leading 0 with their buffer.
                if s.offsets.is_empty() {
                    s.offsets.push(0);
                }
                Ok(())
            }
        }
    }

    /// An empty store of this kind with room for nothing.
    pub(super) fn released(&self) -> Self {
        let store = match &self.store {
            Store::Fixed(s) => Store::Fixed(Packed {
                packing: s.packing.clone(),
                bytes: Vec::new(),
            }),
            Store::Var(_) => Store::Var(Canonical {
                capacity: 0,
                offsets: Vec::new(),
                bytes: Vec::new(),
            }),
        };
        Keys {
            hashes: Vec::new(),
            store,
        }
    }
}
