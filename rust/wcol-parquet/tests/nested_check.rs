//! A file held whole, its leaves decoded to their levels and values (`NestedFile`): flat ones of
//! every codec and encoding, lists in pages of both kinds, and damaged files, which are errors and
//! never a panic.

#[expect(dead_code, reason = "only a part of it is used here")]
mod support;

use compact_parquet_thrift::{SliceSink, WireType, Writer};
use support::{file, hybrid, plain, Rng, Value as Truth};
use wcol_parquet::{NestedColumn, NestedError, NestedFile, Physical, Slot, Value};

const ROOM: u32 = 40 << 20;

fn of(value: &Truth) -> Value<'_> {
    match value {
        Truth::Int32(value) => Value::Int((*value).into()),
        Truth::Int64(value) => Value::Int(*value),
        Truth::Bytes(bytes) => Value::Bytes(bytes),
        other => panic!("{other:?}"),
    }
}

#[test]
fn flat_leaves_are_what_they_were_written_from() {
    let mut rng = Rng(0x0dd_ba11);
    for _ in 0..60 {
        let file = file::file(&mut rng);
        let read = NestedFile::open(&file.bytes).unwrap();
        assert!(read.groups.iter().all(Vec::is_empty));
        for (row_group, group) in file.row_groups.iter().enumerate() {
            for (leaf, of_leaf) in group.types.iter().enumerate() {
                let column = read.column(row_group, leaf, &mut { ROOM });
                if !of_leaf.codec.decodes() {
                    assert!(matches!(column, Err(NestedError::Unsupported(_))));
                    continue;
                }
                let decoded = [Physical::Int32, Physical::Int64, Physical::ByteArray];
                if !decoded.contains(&of_leaf.physical) {
                    assert!(matches!(column, Err(NestedError::Type(_))));
                    continue;
                }
                let truth = group.truths[leaf].iter().map(|value| Slot {
                    repetition: 0,
                    definition: u8::from(of_leaf.optional && value.is_some()),
                    value: value.as_ref().map(of),
                });
                assert!(column.unwrap().slots().eq(truth), "{of_leaf:?}");
            }
        }
    }
}

/// A list of texts, which may be NULL, as may each text.
type List = Option<Vec<Option<Truth>>>;

/// The levels and value of each entry of `rows`.
fn entries(rows: &[List]) -> Vec<(u32, u32, Option<&Truth>)> {
    let entries = rows.iter().flat_map(|row| match row.as_deref() {
        None => vec![(0, 0, None)],
        Some([]) => vec![(0, 1, None)],
        Some(list) => (list.iter().enumerate())
            .map(|(at, text)| {
                (
                    u32::from(at > 0),
                    2 + u32::from(text.is_some()),
                    text.as_ref(),
                )
            })
            .collect(),
    });
    entries.collect()
}

/// A page of `rows`, of V2 or not, in the encoding `code`.
fn page(rows: &[List], v2: bool, code: i32) -> Vec<u8> {
    let entries = entries(rows);
    let repetition: Vec<u32> = entries.iter().map(|entry| entry.0).collect();
    let definition: Vec<u32> = entries.iter().map(|entry| entry.1).collect();
    let texts: Vec<&Truth> = entries.iter().filter_map(|entry| entry.2).collect();
    let bytes: Vec<&[u8]> = (texts.iter())
        .map(|text| match text {
            Truth::Bytes(bytes) => &bytes[..],
            other => panic!("{other:?}"),
        })
        .collect();
    let values = match code {
        support::PLAIN => plain(Physical::ByteArray, &texts),
        support::DELTA_LENGTH_BYTE_ARRAY => support::delta_length_byte_array(&bytes),
        _ => support::delta_byte_array(&bytes),
    };
    let (repetition, definition) = (hybrid(&repetition, 1), hybrid(&definition, 2));
    let count = entries.len() as i32;
    let prefixed = |levels: &[u8]| [&(levels.len() as u32).to_le_bytes()[..], levels].concat();
    let body = match v2 {
        true => [&repetition[..], &definition, &values].concat(),
        false => [prefixed(&repetition), prefixed(&definition), values].concat(),
    };
    let size = body.len() as i32;
    let header = match v2 {
        true => {
            let (levels, nulls) = (definition.len() as i32, count - texts.len() as i32);
            let of = [
                count,
                nulls,
                rows.len() as i32,
                code,
                levels,
                repetition.len() as i32,
            ];
            support::v2_header(size, size, of, false)
        }
        false => support::v1_header(size, size, count, code),
    };
    [header, body].concat()
}

/// A file of one leaf, `a.list.element`, whose chunk is `pages`, of `rows` rows.
fn file_of(pages: &[u8], rows: usize) -> Vec<u8> {
    let mut buffer = [0; 512];
    let mut w = Writer::new(SliceSink::new(&mut buffer));
    w.structure(|w| {
        w.field_header(2, WireType::List)?;
        w.list_header(WireType::Struct, 4)?;
        for (name, repetition, children) in
            [("r", 0, 1), ("a", 1, 1), ("list", 2, 1), ("element", 1, 0)]
        {
            w.structure(|w| {
                if children == 0 {
                    w.field_i32(1, 6)?;
                }
                w.field_i32(3, repetition)?;
                w.field_binary(4, name.as_bytes())?;
                w.field_i32(5, children)
            })?;
        }
        w.field_i64(3, rows as i64)?;
        w.field_header(4, WireType::List)?;
        w.list_header(WireType::Struct, 1)?;
        w.structure(|w| {
            w.field_header(1, WireType::List)?;
            w.list_header(WireType::Struct, 1)?;
            w.structure(|w| {
                w.field_struct(3, |w| {
                    w.field_i32(1, 6)?;
                    w.field_i32(4, 0)?;
                    w.field_i64(5, rows as i64)?;
                    w.field_i64(6, pages.len() as i64)?;
                    w.field_i64(7, pages.len() as i64)?;
                    w.field_i64(9, 4)
                })
            })?;
            w.field_i64(3, rows as i64)
        })
    })
    .unwrap();
    let metadata = w.into_inner().as_written().to_vec();
    let len = (metadata.len() as u32).to_le_bytes();
    [b"PAR1", pages, &metadata, &len, b"PAR1"].concat()
}

fn read(file: &[u8], room: u32) -> Result<NestedColumn, NestedError> {
    let file = NestedFile::open(file).unwrap();
    assert_eq!(file.groups, [[1, 2]]);
    file.column(0, 0, &mut { room })
}

#[test]
fn lists_are_what_they_were_written_from() {
    let mut rng = Rng(0x11_57);
    for _ in 0..40 {
        let rows: Vec<List> = (0..1 + rng.below(3000))
            .map(|_| {
                let len = (!rng.one_in(5)).then(|| rng.below(4))?;
                let text = |_| {
                    let value = support::value(&mut rng, Physical::ByteArray, 1000);
                    (!rng.one_in(6)).then_some(value)
                };
                Some((0..len).map(text).collect())
            })
            .collect();
        let mut pages = Vec::new();
        for some in rows.chunks(1 + rng.below(900) as usize) {
            let code = [0, 6, 7][rng.below(3) as usize];
            pages.extend(page(some, rng.one_in(2), code));
        }
        let column = read(&file_of(&pages, rows.len()), ROOM).unwrap();
        let truth = entries(&rows);
        let truth = truth.iter().map(|(repetition, definition, value)| Slot {
            repetition: *repetition as u8,
            definition: *definition as u8,
            value: value.map(of),
        });
        assert!(column.slots().eq(truth));
    }
}

fn two_rows() -> Vec<List> {
    let text = |text: &str| Some(Truth::Bytes(text.into()));
    vec![Some(vec![text("one"), None, text("two")]), Some(vec![])]
}

#[test]
fn a_damaged_file_is_an_error_and_never_a_panic() {
    for (v2, code) in [(false, 0), (true, 0), (false, 7), (true, 6)] {
        let pages = page(&two_rows(), v2, code);
        let file = file_of(&pages, 2);
        assert_eq!(read(&file, ROOM).unwrap().slots().count(), 4);
        for rows in [0, 1, 3] {
            assert!(read(&file_of(&pages, rows), ROOM).is_err(), "{rows} rows");
        }
        for len in 1..pages.len() {
            assert!(
                read(&file_of(&pages[..len], 2), ROOM).is_err(),
                "{len} bytes"
            );
        }
        for at in 0..file.len() {
            for bit in 0..8 {
                let mut damaged = file.clone();
                damaged[at] ^= 1 << bit;
                let Ok(file) = NestedFile::open(&damaged) else {
                    continue;
                };
                for leaf in 0..file.plan.leaves.len() {
                    if let Ok(column) = file.column(0, leaf, &mut { ROOM }) {
                        assert!(column.slots().count() < 1 << 20);
                    }
                }
            }
        }
    }
}

/// A few bytes of levels stand for as many entries as a page can say it has.
#[test]
fn what_is_decoded_is_kept_within_the_room_given() {
    let nulls = 1 << 24;
    let run = [support::uleb(nulls << 1), vec![0]].concat();
    let levels = [&(run.len() as u32).to_le_bytes()[..], &run].concat();
    let body = [levels.clone(), levels].concat();
    let size = body.len() as i32;
    let header = support::v1_header(size, size, nulls as i32, 0);
    let file = file_of(&[header, body].concat(), nulls);
    assert_eq!(read(&file, ROOM).unwrap().slots().count(), nulls);
    assert_eq!(read(&file, nulls as u32).unwrap_err(), NestedError::Room);
    let file = file_of(&page(&two_rows(), false, 0), 2);
    assert_eq!(read(&file, 100).unwrap_err(), NestedError::Room);
}

/// Values that share their starts are far more once decoded than the page that has them.
#[test]
fn values_longer_than_their_page_are_kept_within_the_room_given() {
    let text = || Some(Truth::Bytes(vec![b'a'; 1000]));
    let rows: Vec<List> = (0..10_000).map(|_| Some(vec![text()])).collect();
    let file = file_of(&page(&rows, true, support::DELTA_BYTE_ARRAY), rows.len());
    assert!(file.len() < 50_000);
    assert_eq!(read(&file, ROOM).unwrap().slots().count(), rows.len());
    assert_eq!(read(&file, 5 << 20).unwrap_err(), NestedError::Room);
}
