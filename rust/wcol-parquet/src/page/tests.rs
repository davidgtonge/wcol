use compact_parquet_thrift::parquet::DataPageV2;

use super::data::spread;
use super::*;
use crate::testing::{bit_packed, Rng};

const OPTIONAL_INT32: ColumnType = ColumnType {
    physical: Physical::Int32,
    optional: true,
    codec: Codec::Uncompressed,
};

/// Booleans as one bit-packed hybrid run at width 1.
fn bits(flags: &[bool]) -> Vec<u8> {
    bit_packed(&flags.iter().map(|&f| u32::from(f)).collect::<Vec<_>>(), 1)
}

/// V1 definition levels: a 4-byte length, then the levels.
fn v1_levels(present: &[bool]) -> Vec<u8> {
    let levels = bits(present);
    let mut out = (levels.len() as u32).to_le_bytes().to_vec();
    out.extend(levels);
    out
}

fn v1(rows: usize, encoding: i32) -> PageHeader {
    PageHeader {
        page_type: Some(0),
        uncompressed_size: Some(100),
        compressed_size: Some(100),
        data_v1_num_values: Some(rows as i32),
        data_v1_encoding: Some(encoding),
        data_v1_definition_encoding: Some(3),
        ..PageHeader::default()
    }
}

fn v2(rows: i32, nulls: i32, defs: i32) -> PageHeader {
    PageHeader {
        page_type: Some(3),
        uncompressed_size: Some(100),
        compressed_size: Some(100),
        data_v2: Some(DataPageV2 {
            num_values: Some(rows),
            num_nulls: Some(nulls),
            num_rows: Some(rows),
            encoding: Some(0),
            definition_levels_bytes: Some(defs),
            repetition_levels_bytes: Some(0),
            is_compressed: true,
        }),
        ..PageHeader::default()
    }
}

fn data(h: PageHeader, column: ColumnType) -> Data {
    match check(h, column).unwrap().kind {
        Kind::Data(data) => data,
        kind => panic!("{kind:?}"),
    }
}

/// Random presence flags and the INT32 values of the present rows.
fn rows(rng: &mut Rng, n: usize) -> (Vec<bool>, Vec<i32>) {
    let present: Vec<bool> = (0..n).map(|_| rng.below(3) != 0).collect();
    let values = (0..n).map(|i| i as i32 * 7 - 50).collect();
    (present, values)
}

fn plain_i32(present: &[bool], values: &[i32]) -> Vec<u8> {
    let present = values.iter().zip(present).filter(|(_, &p)| p);
    present.flat_map(|(v, _)| v.to_le_bytes()).collect()
}

/// PLAIN integers are tested where they lie: the rows that pass are those whose value does,
/// at either width, with NULLs and without, read in any pieces. A page short of a value is
/// an error.
#[test]
fn plain_ints_pass_as_their_values_do() {
    fn check<const W: usize>(rng: &mut Rng, physical: Physical, le: fn(i64) -> [u8; W]) {
        let n = 1 + rng.below(300) as usize;
        let optional = rng.below(3) != 0;
        // Often few NULLs, so that some reads have none.
        let every = 1 + rng.below(90);
        let present: Vec<bool> = (0..n)
            .map(|_| !optional || rng.below(every + 1) != 0)
            .collect();
        let values: Vec<i64> = (0..n).map(|_| rng.below(50) as i64 - 25).collect();
        let mut page = if optional {
            v1_levels(&present)
        } else {
            Vec::new()
        };
        for (&v, _) in values.iter().zip(&present).filter(|(_, &p)| p) {
            page.extend(le(v));
        }
        let column = ColumnType {
            physical,
            optional,
            codec: Codec::Uncompressed,
        };
        let mut reader = DataPage::new(&page, data(v1(n, 0), column), None).unwrap();
        let (lo, hi) = (le(-10), le(5));
        let pass = |v: [u8; W]| (-10..=5).any(|x| le(x) == v);
        assert!(pass(lo) && pass(hi));
        let mut got = Vec::new();
        while reader.rows_left() > 0 {
            let mut flags = vec![9; 1 + rng.below(100) as usize];
            let base = got.len();
            reader
                .consume_plain_ints(&page, &mut flags, pass, |row, passed, rows| {
                    assert_eq!(row, got.len() - base);
                    got.extend((0..rows).map(|r| passed >> r & 1 == 1));
                })
                .unwrap();
        }
        let rows = values.iter().zip(&present);
        let expected: Vec<bool> = rows.map(|(v, &p)| p && (-10..=5).contains(v)).collect();
        assert_eq!(got, expected);
        if present.contains(&true) {
            let short = &page[..page.len() - 1];
            let mut reader = DataPage::new(short, data(v1(n, 0), column), None).unwrap();
            let read = reader.consume_plain_ints(short, &mut vec![0; n], pass, |_, _, _| {});
            assert_eq!(read, Err(Malformed::Truncated));
        }
    }
    for seed in 1..=300 {
        let mut rng = Rng(seed);
        check(&mut rng, Physical::Int32, |v| (v as i32).to_le_bytes());
        check(&mut rng, Physical::Int64, i64::to_le_bytes);
    }
}

/// Read all of `page`, of INT32, in reads of the sizes `sizes` cycles through.
fn read_i32(page: &[u8], data: Data, sizes: &[usize]) -> Result<(Vec<u8>, Vec<i32>), Malformed> {
    let mut reader = DataPage::new(page, data, None)?;
    let (mut present, mut values) = (Vec::new(), Vec::new());
    for (i, &size) in sizes.iter().cycle().enumerate() {
        if reader.rows_left() == 0 {
            break;
        }
        // The page moves between reads, as pages in the arena do: decoding holds offsets
        // into it, never references.
        let moved = [vec![0; i % 3], page.to_vec()].concat();
        let page = &moved[i % 3..];
        let (mut p, mut v) = (vec![9; size], vec![9; size]);
        let rows = reader.read(page, &mut p, Out::Int32(&mut v))?;
        present.extend(&p[..rows]);
        values.extend(&v[..rows]);
    }
    Ok((present, values))
}

/// INT32 values as they are read: a NULL row's is zero.
fn expected(present: &[bool], values: &[i32]) -> (Vec<u8>, Vec<i32>) {
    let flags = present.iter().map(|&p| u8::from(p)).collect();
    let values = values
        .iter()
        .zip(present)
        .map(|(&v, &p)| if p { v } else { 0 });
    (flags, values.collect())
}

#[test]
fn spreading_places_dense_values_among_nulls() {
    let mut rng = Rng(7);
    for n in 0..40 {
        let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(2) == 0)).collect();
        let dense = present.iter().filter(|&&p| p != 0).count();
        let mut values: Vec<u32> = (1..=n as u32).collect();
        spread(&present, &mut values, dense, |last| {
            last.unwrap_or(0) + 1000
        });
        let (mut k, mut last) = (0, None);
        for (row, &p) in present.iter().enumerate() {
            let want = if p != 0 {
                k += 1;
                last = Some(k as u32);
                k as u32
            } else {
                last.unwrap_or(0) + 1000
            };
            assert_eq!(values[row], want, "{present:?} row {row}");
        }
    }
}

#[test]
fn v1_and_v2_pages_resume_at_any_row() {
    let mut rng = Rng(11);
    let (present, values) = rows(&mut rng, 100);
    let nulls = present.iter().filter(|&&p| !p).count() as i32;
    let want = expected(&present, &values);
    let v1_page = [v1_levels(&present), plain_i32(&present, &values)].concat();
    let levels = bits(&present);
    let v2_page = [levels.clone(), plain_i32(&present, &values)].concat();
    let v1_data = data(v1(100, 0), OPTIONAL_INT32);
    let v2_data = data(v2(100, nulls, levels.len() as i32), OPTIONAL_INT32);
    for sizes in [&[1][..], &[3, 1, 7], &[64, 5], &[100], &[1000]] {
        assert_eq!(read_i32(&v1_page, v1_data, sizes), Ok(want.clone()));
        assert_eq!(read_i32(&v2_page, v2_data, sizes), Ok(want.clone()));
    }
    // Repetition levels, which say nothing of a flat column, are passed over.
    let repeated = |mut h: PageHeader| {
        h.data_v2.as_mut().unwrap().repetition_levels_bytes = Some(2);
        h
    };
    let header = repeated(v2(100, nulls, levels.len() as i32));
    let page = [&[200, 1][..], &v2_page].concat();
    assert_eq!(
        read_i32(&page, data(header, OPTIONAL_INT32), &[3, 8]),
        Ok(want)
    );
    // A required column's page has no levels, and every row is present.
    let required = ColumnType {
        optional: false,
        ..OPTIONAL_INT32
    };
    let all = vec![true; 100];
    let page = plain_i32(&all, &values);
    let read = read_i32(&page, data(v1(100, 0), required), &[3, 8]);
    assert_eq!(read, Ok(expected(&all, &values)));
    let page = [&[200, 1][..], &page].concat();
    let read = read_i32(&page, data(repeated(v2(100, 0, 0)), required), &[3, 8]);
    assert_eq!(read, Ok(expected(&all, &values)));
}

#[test]
fn a_v2_page_must_hold_the_nulls_its_header_declares() {
    let present = [true, false, true, false, true];
    let page = [bits(&present), plain_i32(&present, &[1, 2, 3, 4, 5])].concat();
    let defs = bits(&present).len() as i32;
    for (declared, sizes) in [(3, &[5][..]), (1, &[1][..]), (1, &[5][..])] {
        let data = data(v2(5, declared, defs), OPTIONAL_INT32);
        assert_eq!(read_i32(&page, data, sizes), Err(Malformed::NullCount));
    }
}

#[test]
fn byte_arrays_stop_before_a_value_that_does_not_fit() {
    let column = ColumnType {
        physical: Physical::ByteArray,
        ..OPTIONAL_INT32
    };
    let strings = ["", "ab", "cde", "", "fghij", "k"];
    let present = [false, true, true, false, false, true, true, true, false];
    let mut page = v1_levels(&present);
    for s in strings {
        page.extend((s.len() as u32).to_le_bytes());
        page.extend(s.as_bytes());
    }
    let data = data(v1(present.len(), 0), column);
    for cap in [0, 1, 3, 5, 6, 100] {
        let mut reader = DataPage::new(&page, data, None).unwrap();
        let (mut flags, mut values) = (Vec::new(), Vec::<String>::new());
        let mut previous = [];
        while reader.rows_left() > 0 {
            // Two bytes are already used: values and NULLs start after them.
            let (mut p, mut ends, mut bytes, mut used) = ([9; 4], [9; 4], vec![0; cap + 2], 2);
            let out = Out::Bytes {
                ends: &mut ends,
                data: &mut bytes,
                used: &mut used,
                previous: &mut previous,
            };
            let rows = reader.read(&page, &mut p, out).unwrap();
            if rows == 0 {
                break;
            }
            let mut start = 2;
            for (&p, &end) in p[..rows].iter().zip(&ends) {
                flags.push(p);
                values.push(String::from_utf8(bytes[start..end as usize].to_vec()).unwrap());
                start = end as usize;
            }
        }
        // Each read stops before the first value that does not fit, keeping the NULLs
        // before it; a value larger than the buffer never fits.
        let fits = strings.iter().take_while(|s| s.len() <= cap).count();
        let rows = present.iter().scan(0, |k, &p| {
            *k += usize::from(p);
            Some(*k - usize::from(p) < fits || !p)
        });
        let rows = rows.take_while(|&r| r).count();
        assert_eq!(flags.len(), rows, "buffer of {cap}");
        let mut k = 0;
        for (row, &p) in present[..rows].iter().enumerate() {
            assert_eq!(flags[row], u8::from(p));
            let want = if p { strings[k] } else { "" };
            k += usize::from(p);
            assert_eq!(values[row], want, "buffer of {cap}, row {row}");
        }
    }
}

#[test]
fn plain_byte_arrays_are_lent_from_the_page() {
    let column = ColumnType {
        physical: Physical::ByteArray,
        optional: false,
        codec: Codec::Uncompressed,
    };
    let mut page = Vec::new();
    for s in [b"ab".as_slice(), b"", b"cdef"] {
        page.extend((s.len() as u32).to_le_bytes());
        page.extend(s);
    }
    let page_data = data(v1(3, 0), column);
    let mut reader = DataPage::new(&page, page_data, None).unwrap();
    assert!(reader.lends_bytes());
    let mut present = [1u8; 3];
    let page_start = page.as_ptr() as usize;
    let page_end = page_start + page.len();
    let mut got = Vec::new();
    let rows = reader
        .consume_plain_bytes(&page, &mut present, |row, slice| {
            let inside = slice.is_some_and(|s| {
                let start = s.as_ptr() as usize;
                start >= page_start && start + s.len() <= page_end
            });
            got.push((row, slice.map(ToOwned::to_owned), inside));
        })
        .unwrap();
    assert_eq!(rows, 3);
    assert_eq!(
        got,
        [
            (0, Some(b"ab".to_vec()), true),
            (1, Some(b"".to_vec()), true),
            (2, Some(b"cdef".to_vec()), true),
        ]
    );
    let fixed = ColumnType {
        physical: Physical::FixedLenByteArray(2),
        optional: false,
        codec: Codec::Uncompressed,
    };
    let fixed_reader = DataPage::new(&[1, 2, 3, 4], data(v1(2, 0), fixed), None).unwrap();
    assert!(!fixed_reader.lends_bytes());
}

#[test]
fn booleans_ids_and_deltas_spread_among_nulls() {
    let present = [true, false, false, true, true, false, true];
    let flags: Vec<u8> = present.iter().map(|&p| u8::from(p)).collect();
    let levels = v1_levels(&present);
    let read = |page: &[u8], data: Data, dictionary, out: Out<'_>| {
        let mut reader = DataPage::new(page, data, dictionary).unwrap();
        let mut p = [9; 7];
        assert_eq!(reader.read(page, &mut p, out), Ok(7));
        assert_eq!(p[..], flags[..]);
    };
    let booleans = ColumnType {
        physical: Physical::Boolean,
        ..OPTIONAL_INT32
    };
    // PLAIN booleans, bit-packed: 1, 0, 1, 1 for the present rows.
    let mut out = [9u8; 7];
    let page = [levels.clone(), vec![0b1101]].concat();
    read(&page, data(v1(7, 0), booleans), None, Out::Bools(&mut out));
    assert_eq!(out, [1, 0, 0, 0, 1, 0, 1]);
    // RLE booleans: a 4-byte length, then the hybrid.
    let rle = [2, 0, 0, 0, 0b11, 0b1101].to_vec();
    let page = [levels.clone(), rle].concat();
    let mut out = [9u8; 7];
    read(&page, data(v1(7, 3), booleans), None, Out::Bools(&mut out));
    assert_eq!(out, [1, 0, 0, 0, 1, 0, 1]);
    // Dictionary ids: a bit width, then the hybrid; a NULL row's id is 0.
    let page = [levels.clone(), vec![2, 0b11, 0b11_10_01_11, 0b00]].concat();
    let mut out = [9; 7];
    read(
        &page,
        data(v1(7, 8), OPTIONAL_INT32),
        Some(4),
        Out::Ids(&mut out),
    );
    assert_eq!(out, [3, 0, 0, 1, 2, 0, 3]);
    let none = DataPage::new(&page, data(v1(7, 8), OPTIONAL_INT32), None);
    assert_eq!(none, Err(Malformed::NoDictionary));
    // DELTA_BINARY_PACKED: block of 128 in 4 miniblocks, 4 values from 10, deltas 1.
    let delta = [128, 1, 4, 4, 20, 2, 0, 0, 0, 0].to_vec();
    let page = [levels, delta].concat();
    let mut out = [9i32; 7];
    read(
        &page,
        data(v1(7, 5), OPTIONAL_INT32),
        None,
        Out::Int32(&mut out),
    );
    assert_eq!(out, [10, 0, 0, 11, 12, 0, 13]);
}

#[test]
fn an_ids_page_of_nulls_alone_may_end_before_its_bit_width() {
    // compact-parquet-thrift writes such a page with its levels alone; Arrow reads it.
    let present = [false; 7];
    let levels = bits(&present);
    let mut v2 = v2(7, 7, levels.len() as i32);
    v2.data_v2.as_mut().unwrap().encoding = Some(8);
    let pages = [
        (v1_levels(&present), data(v1(7, 8), OPTIONAL_INT32)),
        (levels, data(v2, OPTIONAL_INT32)),
    ];
    for (page, data) in pages {
        let (mut p, mut out) = ([9; 7], [9; 7]);
        let mut reader = DataPage::new(&page, data, Some(0)).unwrap();
        assert_eq!(
            reader.read(&page, &mut p[..3], Out::Ids(&mut out[..3])),
            Ok(3)
        );
        assert_eq!(reader.skip(&page, 1, &mut []), Ok(1));
        let mut nulls = Vec::new();
        let consumed = reader.consume_dict(&page, &mut p[4..], &mut [0; 8], |emit| {
            nulls.push(match emit {
                DictEmit::Null { row } => row,
                emit => panic!("{emit:?}"),
            });
        });
        let skipped = [0, 0, 0, 9, 0, 0, 0];
        assert_eq!((consumed, p, out), (Ok(3), skipped, [0, 0, 0, 9, 9, 9, 9]));
        assert_eq!(nulls, [0, 1, 2]);
    }
    // A row present needs its id.
    let page = v1_levels(&[false, true]);
    let mut reader = DataPage::new(&page, data(v1(2, 8), OPTIONAL_INT32), Some(1)).unwrap();
    let read = reader.read(&page, &mut [9; 2], Out::Ids(&mut [9; 2]));
    assert_eq!(read, Err(Malformed::Truncated));
}

#[test]
fn dictionary_pages_hold_plain_values() {
    let page = [5i64, -1, 9].map(i64::to_le_bytes).concat();
    let mut out = [0; 3];
    assert_eq!(
        dictionary(&page, Physical::Int64, 3, Out::Int64(&mut out)),
        Ok(())
    );
    assert_eq!(out, [5, -1, 9]);
    let mut out = [0; 4];
    let short = dictionary(&page, Physical::Int64, 4, Out::Int64(&mut out));
    assert_eq!(short, Err(Malformed::Truncated));
    // Byte arrays are decoded whole, or not at all.
    let page = [&2u32.to_le_bytes()[..], b"ab", &1u32.to_le_bytes(), b"c"].concat();
    for (room, want) in [(3, Ok(())), (2, Err(Malformed::ValueTooLong))] {
        let (mut ends, mut data, mut used) = ([0; 2], vec![0; room], 0);
        let out = Out::Bytes {
            ends: &mut ends,
            data: &mut data,
            used: &mut used,
            previous: &mut [],
        };
        assert_eq!(dictionary(&page, Physical::ByteArray, 2, out), want);
    }
}

#[test]
#[should_panic(expected = "cannot go to this output")]
fn an_output_of_the_wrong_type_panics() {
    let page = plain_i32(&[true], &[1]);
    let required = ColumnType {
        optional: false,
        ..OPTIONAL_INT32
    };
    let mut reader = DataPage::new(&page, data(v1(1, 0), required), None).unwrap();
    // INT32 decodes to INT32 values, not to floats.
    let _ = reader.read(&page, &mut [0], Out::Double(&mut [0.0]));
}

#[test]
#[should_panic(expected = "cannot go to this output")]
fn numbers_into_byte_array_output_panic() {
    let page = plain_i32(&[true], &[1]);
    let required = ColumnType {
        optional: false,
        ..OPTIONAL_INT32
    };
    let mut reader = DataPage::new(&page, data(v1(1, 0), required), None).unwrap();
    let (mut ends, mut bytes, mut used) = ([0], [0; 8], 0);
    let out = Out::Bytes {
        ends: &mut ends,
        data: &mut bytes,
        used: &mut used,
        previous: &mut [],
    };
    let _ = reader.read(&page, &mut [0], out);
}

#[test]
fn every_truncation_of_a_page_is_an_error() {
    let mut rng = Rng(5);
    let (present, values) = rows(&mut rng, 30);
    let page = [v1_levels(&present), plain_i32(&present, &values)].concat();
    let data = data(v1(30, 0), OPTIONAL_INT32);
    for len in 0..page.len() {
        assert!(read_i32(&page[..len], data, &[4]).is_err(), "{len} bytes");
    }
    assert!(read_i32(&page, data, &[4]).is_ok());
}

#[test]
fn headers_are_checked_against_their_column() {
    use Malformed::{Encoding as Enc, Header as Bad};
    let int32 = OPTIONAL_INT32;
    let required = ColumnType {
        optional: false,
        ..int32
    };
    let snappy = ColumnType {
        codec: Codec::Snappy,
        ..int32
    };
    let dictionary = |encoding| PageHeader {
        page_type: Some(2),
        uncompressed_size: Some(8),
        compressed_size: Some(8),
        dictionary_num_values: Some(2),
        dictionary_encoding: encoding,
        ..PageHeader::default()
    };
    let edit = |mut h: PageHeader, f: fn(&mut PageHeader)| {
        f(&mut h);
        h
    };
    let v2_edit = |f: fn(&mut DataPageV2)| {
        let mut h = v2(10, 2, 4);
        f(h.data_v2.as_mut().unwrap());
        h
    };
    let cases: [(PageHeader, ColumnType, Result<(), Malformed>); 24] = [
        (v1(10, 0), int32, Ok(())),
        (v2(10, 2, 4), int32, Ok(())),
        (dictionary(Some(0)), int32, Ok(())),
        (dictionary(Some(2)), int32, Ok(())),
        (dictionary(Some(8)), int32, Err(Enc(8))),
        (dictionary(None), int32, Err(Bad)),
        (edit(v1(10, 0), |h| h.page_type = Some(1)), int32, Err(Bad)),
        (
            edit(v1(10, 0), |h| h.compressed_size = Some(-1)),
            int32,
            Err(Bad),
        ),
        (
            edit(v1(10, 0), |h| h.uncompressed_size = None),
            int32,
            Err(Bad),
        ),
        (
            edit(v1(10, 0), |h| h.data_v1_num_values = None),
            int32,
            Err(Bad),
        ),
        // Levels must be RLE, unless the column is required and has none.
        (
            edit(v1(10, 0), |h| h.data_v1_definition_encoding = Some(4)),
            int32,
            Err(Enc(4)),
        ),
        (
            edit(v1(10, 0), |h| h.data_v1_definition_encoding = Some(4)),
            required,
            Ok(()),
        ),
        // Encodings the column's type supports.
        (v1(10, 3), int32, Err(Enc(3))),
        (v1(10, 9), int32, Err(Enc(9))),
        (v1(10, 6), int32, Err(Enc(6))),
        // Codes of no encoding.
        (v1(10, 1), int32, Err(Bad)),
        (v1(10, -9), int32, Err(Bad)),
        (dictionary(Some(77)), int32, Err(Bad)),
        // V2: flat, its levels within the page's 100 bytes, and a required column has no NULLs
        // or definition levels.
        (
            v2_edit(|v| v.repetition_levels_bytes = Some(96)),
            int32,
            Ok(()),
        ),
        (
            v2_edit(|v| v.repetition_levels_bytes = Some(97)),
            int32,
            Err(Bad),
        ),
        (
            v2_edit(|v| v.repetition_levels_bytes = Some(-1)),
            int32,
            Err(Bad),
        ),
        (v2_edit(|v| v.num_values = Some(11)), int32, Err(Bad)),
        (v2_edit(|v| v.num_nulls = Some(11)), int32, Err(Bad)),
        (v2(10, 0, 4), required, Err(Bad)),
    ];
    for (h, column, want) in cases {
        assert_eq!(check(h, column).map(|_| ()), want, "{h:?} {column:?}");
    }
    assert_eq!(check(v2(10, 2, 101), int32).map(|_| ()), Err(Bad));
    assert_eq!(check(v2(10, 0, 0), required).map(|_| ()), Ok(()));
    // What is compressed: a V2 page's values only, and only when it says so.
    assert_eq!(check(v1(10, 0), snappy).unwrap().codec, Codec::Snappy);
    let v2_page = check(v2(10, 2, 4), snappy).unwrap();
    assert_eq!((v2_page.raw, v2_page.codec), (4, Codec::Snappy));
    let repeated = v2_edit(|v| v.repetition_levels_bytes = Some(2));
    assert_eq!(check(repeated, snappy).unwrap().raw, 6);
    let raw = v2_edit(|v| v.is_compressed = false);
    assert_eq!(check(raw, snappy).unwrap().codec, Codec::Uncompressed);
}

#[test]
fn a_v2_pages_levels_are_stored_uncompressed() {
    let levels = [9, 8, 7];
    let values = b"compressed values";
    // A Snappy block of one literal: the length, then a literal tag and the bytes.
    let snappy = [
        &[values.len() as u8, (values.len() as u8 - 1) << 2][..],
        values,
    ]
    .concat();
    let body = [&levels[..], &snappy].concat();
    let column = ColumnType {
        codec: Codec::Snappy,
        ..OPTIONAL_INT32
    };
    let mut h = v2(10, 2, 3);
    h.compressed_size = Some(body.len() as i32);
    h.uncompressed_size = Some((levels.len() + values.len()) as i32);
    let header = check(h, column).unwrap();
    let mut page = vec![0; header.size];
    let mut decompressor = Decompressor::default();
    header
        .decompress(&body, &mut page, &mut decompressor)
        .unwrap();
    assert_eq!(page, [&levels[..], values].concat());
    let short = header.decompress(&body[..2], &mut page, &mut decompressor);
    assert_eq!(short, Err(Malformed::Truncated));
    // In two pieces cut anywhere, the levels too; or cut short anywhere.
    for cut in 0..=body.len() {
        page.fill(0);
        header.start(&mut decompressor);
        header
            .feed(&body[..cut], 0, &mut page, &mut decompressor)
            .unwrap();
        header
            .feed(&body[cut..], cut, &mut page, &mut decompressor)
            .unwrap();
        assert_eq!(header.finish(body.len(), &page, &mut decompressor), Ok(()));
        assert_eq!(page, [&levels[..], values].concat(), "cut at {cut}");
        header.start(&mut decompressor);
        header
            .feed(&body[..cut], 0, &mut page, &mut decompressor)
            .unwrap();
        if cut < body.len() {
            assert!(header.finish(cut, &page, &mut decompressor).is_err());
        }
    }
    // A page of levels and no values, stored as it is: cut short, only the count of its
    // stored bytes shows it.
    let mut h = v2(3, 3, 3);
    (h.compressed_size, h.uncompressed_size) = (Some(3), Some(3));
    let header = check(h, OPTIONAL_INT32).unwrap();
    let mut page = vec![0; 3];
    assert_eq!(
        header.decompress(&levels, &mut page, &mut decompressor),
        Ok(())
    );
    let short = header.decompress(&levels[..2], &mut page, &mut decompressor);
    assert_eq!(short, Err(Malformed::Truncated));
}

/// A page's part of no bytes, which the page says holds none, is of no codec, though none of
/// them compresses nothing to nothing: a V2 page of NULLs alone, whose values it is, or a
/// dictionary of no entries. One that says it holds bytes, or stores fewer than it says, is cut
/// short, and one that stores its codec's empty stream reads as it did.
#[test]
fn a_page_that_stores_no_values_has_nothing_to_decompress() {
    let levels = [9, 8, 7];
    for codec in [Codec::Snappy, Codec::Gzip, Codec::Zstd] {
        let column = ColumnType {
            codec,
            ..OPTIONAL_INT32
        };
        let mut decompressor = Decompressor::new([codec]).unwrap();
        let mut read = |mut h: PageHeader, stored: i32, size: i32, body: &[u8]| {
            (h.compressed_size, h.uncompressed_size) = (Some(stored), Some(size));
            let header = check(h, column).unwrap();
            let mut page = vec![0; header.size];
            let read = header.decompress(body, &mut page, &mut decompressor);
            read.map(|()| page)
        };
        let nulls = || v2(3, 3, 3);
        assert_eq!(read(nulls(), 3, 3, &levels), Ok(levels.to_vec()));
        assert_eq!(read(nulls(), 3, 3, &levels[..2]), Err(Malformed::Truncated));
        assert_eq!(read(nulls(), 3, 7, &levels), Err(Malformed::Truncated));
        let dictionary = PageHeader {
            page_type: Some(2),
            dictionary_encoding: Some(0),
            dictionary_num_values: Some(0),
            ..PageHeader::default()
        };
        assert_eq!(read(dictionary, 0, 0, &[]), Ok(Vec::new()));
        if codec == Codec::Snappy {
            assert_eq!(read(nulls(), 4, 3, &[9, 8, 7, 0]), Ok(levels.to_vec()));
        }
    }
}
