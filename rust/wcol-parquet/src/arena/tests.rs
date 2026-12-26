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
