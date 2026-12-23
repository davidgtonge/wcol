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

use crate::{filled, zeroed, Error};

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
    /// Room to sort the live slots by position when compacting, so that it allocates nothing.
    order: Vec<usize>,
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
        let slot = size_of::<Option<Range<usize>>>() + size_of::<usize>();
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

    /// Bytes currently held: live pages, including those a lent batch still pins.
    pub fn occupied(&self) -> usize {
        self.end
    }

    /// Peak of [`Self::occupied`] since open.
    pub fn peak(&self) -> usize {
        self.peak
    }

    /// Move the live pages to the front, keeping their order. Moving them in order of position
    /// never writes over a page not yet moved: each goes no further forward than the end of
    /// the one before it.
    fn compact(&mut self) {
        let pages = &mut self.pages;
        self.order.clear();
        self.order
            .extend((0..pages.len()).filter(|&slot| pages[slot].is_some()));
        self.order
            .sort_unstable_by_key(|&slot| pages[slot].as_ref().map(|range| range.start));
        let mut to = 0;
        for &slot in &self.order {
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
mod tests {
    use super::*;
    use crate::codec::Codec;
    use crate::encoding::Physical;
    use crate::page::{self, ColumnType, DataPage, Kind, Out};
    use crate::testing::Rng;
    use compact_parquet_thrift::{SliceSink, Writer};

    /// Random places and frees against a model of what each slot should hold: every page keeps
    /// its bytes through every move, and a place fails exactly when the other pages and it do
    /// not fit together.
    #[test]
    fn pages_keep_their_bytes_through_every_move() {
        const SLOTS: usize = 6;
        let mut arena = Arena::new(1000, SLOTS).unwrap();
        let mut model: Vec<Option<Vec<u8>>> = vec![None; SLOTS];
        let (mut rng, mut moves, mut failures) = (Rng(7), 0, 0);
        for generation in 0..20_000u32 {
            let slot = rng.below(SLOTS as u64) as usize;
            if rng.below(4) == 0 {
                arena.free(slot);
                model[slot] = None;
            } else {
                let size = rng.below(400) as usize;
                let held: usize = (0..SLOTS)
                    .filter(|&s| s != slot)
                    .filter_map(|s| model[s].as_ref().map(Vec::len))
                    .sum();
                let before = arena.pages.clone();
                match arena.place(slot, size) {
                    Ok(page) => {
                        assert!(held + size <= 1000);
                        let fill: Vec<u8> = (0..size)
                            .map(|i| (generation as usize * 7 + slot * 31 + i) as u8)
                            .collect();
                        page.copy_from_slice(&fill);
                        model[slot] = Some(fill);
                        let moved = (0..SLOTS).any(|s| s != slot && arena.pages[s] != before[s]);
                        moves += usize::from(moved);
                    }
                    Err(error) => {
                        let want = TooLarge {
                            page: size,
                            held,
                            arena: 1000,
                        };
                        assert_eq!(error, want);
                        model[slot] = None;
                        failures += 1;
                    }
                }
            }
            for (s, want) in model.iter().enumerate() {
                assert_eq!(
                    arena.page(s),
                    want.as_deref(),
                    "slot {s}, step {generation}"
                );
            }
        }
        assert!(
            moves > 1000 && failures > 1000,
            "{moves} moves, {failures} failures"
        );
    }

    /// A required INT32 column's uncompressed PLAIN V1 page of `values`, header and body.
    fn int32_page(values: &[i32]) -> Vec<u8> {
        let body: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let mut buffer = [0u8; 64];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_i32(1, 0)?;
            w.field_i32(2, body.len() as i32)?;
            w.field_i32(3, body.len() as i32)?;
            w.field_struct(5, |w| {
                w.field_i32(1, values.len() as i32)?;
                w.field_i32(2, 0)?;
                w.field_i32(3, 3)?;
                w.field_i32(4, 3)
            })
        })
        .unwrap();
        let mut page = w.into_inner().as_written().to_vec();
        page.extend(body);
        page
    }

    #[test]
    fn a_page_reads_on_after_it_moves() {
        let column = ColumnType {
            physical: Physical::Int32,
            optional: false,
            codec: Codec::Uncompressed,
        };
        let values: Vec<i32> = (0..10).map(|i| i * 3 - 7).collect();
        let bytes = int32_page(&values);
        let (header, len) = page::header(&bytes, column).unwrap().unwrap();
        let Kind::Data(data) = header.kind else {
            panic!("a data page")
        };
        // Slot 1 first, then slot 0's page after it.
        let mut arena = Arena::new(100, 3).unwrap();
        arena.place(1, 30).unwrap();
        arena
            .place(0, header.size)
            .unwrap()
            .copy_from_slice(&bytes[len..]);
        let mut reader = DataPage::new(arena.page(0).unwrap(), data, None).unwrap();
        let (mut present, mut out) = ([0u8; 4], [0i32; 4]);
        let page = arena.page(0).unwrap();
        assert_eq!(reader.read(page, &mut present, Out::Int32(&mut out)), Ok(4));
        assert_eq!(out[..], values[..4]);
        // Slot 2 fits only once slot 0's page moves to the front, over slot 1's.
        arena.free(1);
        arena.place(2, 50).unwrap().fill(0xee);
        assert_eq!(arena.pages[0], Some(0..40));
        let page = arena.page(0).unwrap();
        assert_eq!(reader.read(page, &mut present, Out::Int32(&mut out)), Ok(4));
        assert_eq!(out[..], values[4..8]);
        assert_eq!(arena.page(2), Some(&[0xee; 50][..]));
    }

    #[test]
    fn a_page_of_any_size_fails_to_fit_without_overflow() {
        let mut arena = Arena::new(100, 2).unwrap();
        arena.place(0, 10).unwrap();
        let error = TooLarge {
            page: usize::MAX,
            held: 10,
            arena: 100,
        };
        assert_eq!(arena.place(1, usize::MAX), Err(error));
        assert_eq!(arena.page(0).map(<[u8]>::len), Some(10));
    }

    #[test]
    fn the_last_page_placed_gives_its_room_back() {
        let mut arena = Arena::new(100, 2).unwrap();
        arena.place(0, 60).unwrap();
        // Replacing it reuses its room without moving anything.
        arena.place(0, 90).unwrap();
        assert_eq!(arena.pages[0], Some(0..90));
        arena.place(1, 10).unwrap();
        arena.free(1);
        assert_eq!(arena.end, 90);
        let error = TooLarge {
            page: 11,
            held: 90,
            arena: 100,
        };
        assert_eq!(arena.place(1, 11), Err(error));
        assert_eq!(arena.page(1), None);
    }
}
