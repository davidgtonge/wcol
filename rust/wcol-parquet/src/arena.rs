//! The page arena: one buffer for the scan, holding each column's current decompressed page.
//!
//! Each column has a slot and asks for its page by slot, never by offset, so pages can move. A
//! new page goes after the last one placed; when there is no room there, the live pages are
//! moved to the front, in order, and it goes after them. Decoder state holds offsets within its
//! page, so a move changes nothing in it. A move costs at most the live bytes, and happens only
//! when the end is reached. See `docs/pages-and-codecs.md`.
//!
//! Only placing a page moves pages, so the page being decompressed, the one placed last, stays
//! where it is until it is whole: libzstd keeps its address between pieces (`codec/zstd.rs`).

use std::ops::Range;

use crate::alloc::{filled, zeroed};
use crate::Error;

/// A page that does not fit even with every other page moved to the front.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLarge {
    pub page: usize,
    /// Bytes the other columns' pages hold.
    pub held: usize,
    pub arena: usize,
}

pub struct Arena {
    bytes: Vec<u8>,
    /// Each slot's page, if it holds one.
    pages: Vec<Option<Range<usize>>>,
    /// Where the next page goes: just past the last one placed.
    end: usize,
    /// High-water of [`Self::end`] after a place, including pages pinned for a lent batch.
    peak: usize,
    /// Room to sort the live slots by position when compacting, so that it allocates nothing:
    /// each page's start, and its slot.
    order: Vec<(usize, usize)>,
}

impl Arena {
    /// An arena of `bytes` bytes for `slots` columns, allocated here, once.
    pub fn new(bytes: usize, slots: usize) -> Result<Self, Error> {
        let mut order = Vec::new();
        order.try_reserve_exact(slots)?;
        Ok(Self {
            bytes: zeroed(bytes)?,
            pages: filled(slots, None)?,
            end: 0,
            peak: 0,
            order,
        })
    }

    /// Room for `bytes` bytes of pages in all, at least what it has, keeping the live ones where
    /// they are in it: a scan's host may grant more than its planner gave
    /// ([`crate::Scanner::grow`]).
    pub fn grow(&mut self, bytes: usize) -> Result<(), Error> {
        let mut grown = zeroed(bytes.max(self.bytes.len()))?;
        grown[..self.end].copy_from_slice(&self.bytes[..self.end]);
        self.bytes = grown;
        Ok(())
    }

    /// What [`Self::new`] allocates.
    pub fn bytes_for(bytes: usize, slots: usize) -> usize {
        let slot = size_of::<Option<Range<usize>>>() + size_of::<(usize, usize)>();
        bytes.saturating_add(slots.saturating_mul(slot))
    }

    /// `slot`'s page, if it holds one.
    pub fn page(&self, slot: usize) -> Option<&[u8]> {
        let range = self.pages[slot].clone()?;
        Some(&self.bytes[range])
    }

    /// `slot`'s page, writable: for room a page's decoder keeps beside it.
    pub fn page_mut(&mut self, slot: usize) -> Option<&mut [u8]> {
        let range = self.pages[slot].clone()?;
        Some(&mut self.bytes[range])
    }

    /// Drop `slot`'s page.
    pub fn free(&mut self, slot: usize) {
        if let Some(range) = self.pages[slot].take() {
            // The last page placed gives its room back at once.
            if range.end == self.end {
                self.end = range.start;
            }
        }
    }

    /// Room for `slot`'s next page, `size` bytes, in place of its current one. On an error the
    /// slot holds no page.
    pub fn place(&mut self, slot: usize, size: usize) -> Result<&mut [u8], TooLarge> {
        self.free(slot);
        if self.bytes.len() - self.end < size {
            self.compact();
        }
        if self.bytes.len() - self.end < size {
            return Err(TooLarge {
                page: size,
                held: self.end,
                arena: self.bytes.len(),
            });
        }
        let range = self.end..self.end + size;
        self.end = range.end;
        self.peak = self.peak.max(self.end);
        self.pages[slot] = Some(range.clone());
        Ok(&mut self.bytes[range])
    }

    /// Most bytes held at once since open: live pages, including those a lent batch still pins.
    pub fn peak(&self) -> usize {
        self.peak
    }

    /// Move the live pages to the front, keeping their order. Moving them in order of position
    /// never writes over a page not yet moved: each goes no further forward than the end of
    /// the one before it.
    fn compact(&mut self) {
        let pages = &mut self.pages;
        self.order.clear();
        let live = pages.iter().enumerate();
        self.order
            .extend(live.filter_map(|(slot, page)| Some((page.as_ref()?.start, slot))));
        self.order.sort_unstable();
        let mut to = 0;
        for &(_, slot) in &self.order {
            if let Some(range) = &mut pages[slot] {
                let len = range.len();
                self.bytes.copy_within(range.clone(), to);
                *range = to..to + len;
                to += len;
            }
        }
        self.end = to;
    }
}

#[cfg(test)]
mod tests;
