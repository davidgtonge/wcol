use super::regex::tests::{replaced_text, HOST};
use super::*;
use wcol_data::catalog::{CatalogColumn, ColumnKind, PhysicalType};
use wcol_data::DictRef;

use crate::kernels::compute::tests::{limits, strings, text_column, Rng};
use crate::kernels::compute::{Computing, Kind, Limits};
use crate::program::compute::{ColumnExpr, Computed, Matches, TextMap};

/// Batches of 2 rows and `text_bytes` of text a batch, no dictionary.
fn bytes_limits(text_bytes: usize) -> Limits {
    Limits {
        batch_rows: 2,
        dictionary_bytes: 0,
        text_bytes,
    }
}

fn regexp(pattern: &str, replacement: &str) -> TextMap {
    TextMap::RegexpReplace {
        pattern: pattern.into(),
        replacement: replacement.into(),
        matches: Matches::First,
    }
}

/// A replacement writes no more than its bound for any value, which a batch's room counts on.
#[test]
fn a_replacement_writes_within_its_growth() {
    for (pattern, replacement) in [
        (HOST, r"\1"),
        ("(.)", r"\1\1\1"),
        ("a", "longer than a"),
        ("^", r"\0x"),
        ("(.*)", r"\0\1"),
    ] {
        let mut replace = Replace::new(pattern, replacement).unwrap();
        for value in ["", "a", "aaaa", "http://www.x.org/y", "ab\nab"] {
            let mut out = Vec::new();
            replace.replace_first(value.as_bytes(), &mut out);
            let most = Growth::of(&regexp(pattern, replacement))
                .most(value.len(), 1)
                .unwrap();
            assert!(out.len() <= most, "{pattern} {replacement} {value}");
        }
    }
}

fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("Referer", ColumnKind::Text, PhysicalType::ByteArray),
        column("SearchEngineID", ColumnKind::Number, PhysicalType::Int32),
    ]
}

fn replace_host() -> Computed {
    Computed {
        id: 10,
        expr: ColumnExpr::MapText {
            text: 0,
            map: regexp(HOST, r"\1"),
        },
    }
}

/// A map reads text, a column the scan reads or computes.
#[test]
fn a_map_reads_text() {
    let length = Computed {
        id: 9,
        expr: ColumnExpr::ByteLength { text: 0 },
    };
    let over_length = Computed {
        id: 10,
        expr: ColumnExpr::MapText {
            text: 9,
            map: TextMap::Lower,
        },
    };
    let mut computing =
        Computing::open(&[length, over_length], &catalog(), |id| id < 2, limits(4)).unwrap();
    let columns = [text_column(0, &[0, 1], b"a", &[1])];
    let batch = WcolBatch {
        row_count: 1,
        dict_scope: 0,
        columns: &columns,
    };
    assert!(computing.fill(&batch, None).is_err());
}

/// Plain rows: a replacement writes the rows a filter keeps, and keeps NULLs.
#[test]
fn a_replacement_writes_plain_rows() {
    const BYTES: &[u8] = b"http://www.a.com/xhttps://b.org/y/zno-hosthttp://c.net/";
    let columns = [text_column(
        0,
        &[0, 18, 35, 35, 42, 55],
        BYTES,
        &[1, 1, 0, 1, 1],
    )];
    let batch = WcolBatch {
        row_count: 5,
        dict_scope: 0,
        columns: &columns,
    };
    let mut computing =
        Computing::open(&[replace_host()], &catalog(), |id| id == 0, limits(8)).unwrap();
    let got = |computing: &mut Computing| {
        computing
            .with(&batch, |lent| Ok(strings(&lent.columns[1])))
            .unwrap()
    };
    computing.fill(&batch, None).unwrap();
    let s = |text: &str| Some(text.to_string());
    assert_eq!(
        got(&mut computing),
        [s("a.com"), s("b.org"), None, s("no-host"), s("c.net")]
    );
    // Rows the filter drops are not computed.
    computing.fill(&batch, Some(&[0b10000])).unwrap();
    assert_eq!(got(&mut computing), [s(""), s(""), None, s(""), s("c.net")]);
}

/// A batch of empty values still lends its bytes from an allocation, though removing a match
/// from them takes no room: comparing two rows' values reads from their address even for no
/// bytes, and an unallocated buffer's dangles.
#[test]
fn a_batch_of_empty_values_lends_allocated_bytes() {
    let columns = [text_column(0, &[0, 0, 0], b"", &[1, 1])];
    let batch = WcolBatch {
        row_count: 2,
        dict_scope: 0,
        columns: &columns,
    };
    let remove = Computed {
        id: 10,
        expr: ColumnExpr::MapText {
            text: 0,
            map: regexp(HOST, ""),
        },
    };
    let mut computing = Computing::open(&[remove], &catalog(), |id| id == 0, limits(8)).unwrap();
    computing.fill(&batch, None).unwrap();
    let dangling = std::ptr::NonNull::<u8>::dangling().as_ptr().cast_const();
    computing
        .with(&batch, |lent| {
            let WcolColumn::Utf8 { bytes, .. } = lent.columns[1] else {
                panic!("plain rows");
            };
            assert_eq!(bytes, b"");
            assert_ne!(bytes.as_ptr(), dangling);
            Ok(())
        })
        .unwrap();
}

/// Plain rows that repeat a value copy what its first row wrote: in a batch of few values,
/// each row is what replacing it alone writes, whichever rows the filter keeps or are NULL,
/// and a row the filter drops is no value's first.
#[test]
fn a_replacement_copies_what_a_repeated_value_wrote() {
    let values = [
        "http://www.a.com/x",
        "https://b.org/y",
        "no-host",
        "http://c.net/",
        "",
    ];
    let rows = 64;
    let at = |row: usize| (row * 7 + row / 5) % values.len();
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for row in 0..rows {
        bytes.extend_from_slice(values[at(row)].as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let nulls: Vec<u8> = (0..rows).map(|row| u8::from(row % 9 != 4)).collect();
    let columns = [WcolColumn::Utf8 {
        column: 0,
        offsets: &offsets,
        lengths: None,
        bytes: &bytes,
        nulls: &nulls,
    }];
    let batch = WcolBatch {
        row_count: rows,
        dict_scope: 0,
        columns: &columns,
    };
    let mut computing =
        Computing::open(&[replace_host()], &catalog(), |id| id == 0, limits(rows)).unwrap();
    // The filter drops each value's first row, and then keeps every other row.
    let kept = |row: usize| (0..row).any(|before| at(before) == at(row)) && row % 2 == 1;
    let mut words = vec![0u32; rows.div_ceil(32)];
    for row in (0..rows).filter(|&row| kept(row)) {
        words[row / 32] |= 1 << (row % 32);
    }
    for selected in [None, Some(&words[..])] {
        computing.fill(&batch, selected).unwrap();
        let got = computing
            .with(&batch, |lent| Ok(strings(&lent.columns[1])))
            .unwrap();
        let want: Vec<Option<String>> = (0..rows)
            .map(|row| {
                let value = values[at(row)];
                let replaced = match selected {
                    Some(_) if !kept(row) => String::new(),
                    _ => replaced_text(HOST, r"\1", value),
                };
                (nulls[row] != 0).then_some(replaced)
            })
            .collect();
        assert_eq!(got, want, "{selected:?}");
    }
}

/// A dictionary's entries are replaced once a dictionary, the rows keeping their ids and
/// nulls, so entries that become equal stay apart.
#[test]
fn a_replacement_derives_a_dictionary_once() {
    let words = DictionaryValues {
        scope: 4,
        column: 0,
        entries: DictEntries::byte_arrays(&[
            &b"http://www.a.com/x"[..],
            b"https://a.com/y",
            b"plain",
        ]),
    };
    let columns = [WcolColumn::DictId {
        column: 0,
        ids: &[1, 0, 2, 2],
        nulls: &[1, 1, 1, 0],
        dictionary: DictRef::Shared(&words),
    }];
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 4,
        columns: &columns,
    };
    let mut computing =
        Computing::open(&[replace_host()], &catalog(), |id| id == 0, limits(4)).unwrap();
    let derived = |computing: &mut Computing| {
        computing
            .with(&batch, |lent| match lent.columns[1] {
                WcolColumn::DictId {
                    dictionary, ids, ..
                } => Ok((
                    dictionary.as_entries().len(),
                    dictionary.id(),
                    ids.to_vec(),
                    dictionary.as_entries().bytes(0).unwrap().as_ptr(),
                    strings(&lent.columns[1]),
                )),
                ref other => panic!("{other:?}"),
            })
            .unwrap()
    };
    computing.fill(&batch, None).unwrap();
    let (len, id, ids, first, got) = derived(&mut computing);
    let s = |text: &str| Some(text.to_string());
    assert_eq!(got, [s("a.com"), s("a.com"), s("plain"), None]);
    assert_eq!(
        (len, id, ids),
        (
            3,
            DictionaryId {
                scope: 4,
                column: 10,
                entries: 3
            },
            vec![1, 0, 2, 2]
        )
    );
    // The next batch of the same dictionary keeps the derived one.
    computing.fill(&batch, None).unwrap();
    assert_eq!(derived(&mut computing).3, first);
}

/// A batch's replaced text takes no more than its column's bound: rows of at most
/// `text_bytes` in all grow by the replacement's growth, and the room taken once a batch is
/// that and no more.
#[test]
fn a_batch_of_replaced_text_takes_its_bound() {
    const BYTES: &[u8] = b"http://www.a.com/xhttps://b.org/y/z";
    let columns = [text_column(0, &[0, 18, 35], BYTES, &[1, 1])];
    let batch = WcolBatch {
        row_count: 2,
        dict_scope: 0,
        columns: &columns,
    };
    let exprs = [replace_host()];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id == 0, limits(2)).unwrap();
    computing.fill(&batch, None).unwrap();
    let Kind::Text(text) = &computing.columns[0].kind else {
        panic!("a text column")
    };
    let most = Growth::of(&regexp(HOST, r"\1"))
        .most(BYTES.len(), 2)
        .unwrap();
    assert_eq!(text.bytes.capacity(), most);
    let bound = Computing::bytes_for(&exprs, &catalog(), bytes_limits(BYTES.len()));
    assert!(bound >= most + 3 * 4 + 2, "{bound}");
}

/// A replacement maps bytes as they are, as LIKE matches them, where the maps that read code
/// points refuse text that is not UTF-8. A byte that is no code point's ends the automata's
/// match of a class, and the byte plan takes it where its class takes every byte past ASCII.
#[test]
fn a_replacement_maps_text_that_is_not_utf8() {
    let mapped = |map: &TextMap, value: &[u8]| {
        let mut out = Vec::new();
        Map::new(map)
            .unwrap()
            .map_into(value, &mut out)
            .map(|()| out)
    };
    let (planned, automata) = (regexp(HOST, r"\1"), regexp(&HOST[1..], r"\1"));
    let value = b"http://\xFFa/\xFE";
    assert_eq!(mapped(&planned, value).unwrap(), b"\xFFa");
    assert_eq!(mapped(&automata, value).unwrap(), value);
    assert_eq!(mapped(&automata, b"http://a/\xFE").unwrap(), b"a");
    assert!(mapped(&TextMap::Lower, value).is_err());
}

fn map_text(map: &TextMap, value: &str) -> String {
    let mut out = Vec::new();
    Map::new(map)
        .unwrap()
        .map_into(value.as_bytes(), &mut out)
        .unwrap();
    String::from_utf8(out).unwrap()
}

/// Each map gives what DuckDB's function does. Case is one code point for one: ß takes ẞ, a
/// Greek letter with ypogegrammeni its title case, İ i, and one Rust's mapping would expand
/// into several is itself. Checked against DuckDB 2.0.1 on every code point, it differs only on
/// 110 that Unicode 16 added or paired, which DuckDB's tables do not case. TRIM takes Unicode's
/// space separators alone, REPLACE each `from` left to right (an empty one none), and SUBSTRING
/// counts code points.
#[test]
fn maps_give_what_duckdb_does() {
    let replace = |from: &str, to: &str| TextMap::Replace {
        from: from.into(),
        to: to.into(),
    };
    let substring = |start, length| TextMap::Substring { start, length };
    let trim = |ends, of: &str| TextMap::Trim {
        ends,
        of: of.into(),
    };
    let split = |separator: &str, part| TextMap::SplitPart {
        separator: separator.into(),
        part,
    };
    for (map, value, want) in [
        (split("/", 1), "a/b/c", "a"),
        (split("/", -1), "a/b/c", "c"),
        (split("/", -3), "a/b/c", "a"),
        (split("/", -4), "a/b/c", ""),
        (split("/", 4), "a/b/c", ""),
        (split("/", 0), "a/b/c", ""),
        (split("/", -1), "abc", "abc"),
        (split("/", 2), "abc", ""),
        (split("/", 1), "", ""),
        (split("aa", 2), "aaa", "a"),
        (split("aa", -1), "aaa", "a"),
        (split("aa", -2), "aaa", ""),
        (split("é", 2), "aébéc", "b"),
        (split("", 2), "äöü", "ö"),
        (split("", -1), "äöü", "ü"),
        (split("", 1), "e\u{301}x", "e"),
        (split("", 1), "", ""),
        (split("", 0), "abc", ""),
        (split("/", i64::MIN), "a/b", ""),
        (split("", i64::MAX), "ab", ""),
        (
            TextMap::Lower,
            "HeLLo, ΩΜΈΓΑ İ Ⱥ ẞ \u{212A}",
            "hello, ωμέγα i ⱥ ß k",
        ),
        (
            TextMap::Upper,
            "hello, ωμέγα ß ᾳ ᾀ ŉ ǰ ﬃ ȿ ı",
            "HELLO, ΩΜΈΓΑ ẞ ᾼ ᾈ ŉ ǰ ﬃ Ȿ I",
        ),
        (TextMap::Upper, "", ""),
        (
            trim(Ends::Both, " é\u{3000}"),
            "\u{3000} éa éb\u{3000}é ",
            "a éb",
        ),
        (trim(Ends::Both, " é"), "\ta\n", "\ta\n"),
        (trim(Ends::Start, " é"), "é a é", "a é"),
        (trim(Ends::End, " é"), "é a é", "é a"),
        (trim(Ends::End, " "), "  ", ""),
        (trim(Ends::Both, ""), " a ", " a "),
        (trim(Ends::Both, "\0\u{7F}"), "\u{7F}\0a?\0", "a?"),
        (replace("bc", "x"), "abcabcb", "axaxb"),
        (replace("aa", "b"), "aaa", "ba"),
        (replace("", "x"), "abc", "abc"),
        (substring(2, Some(2)), "héllo", "él"),
        (substring(5, Some(3)), "hello", "o"),
        (substring(6, Some(1)), "hello", ""),
        (substring(3, None), "hello", "llo"),
        (substring(2, Some(0)), "hello", ""),
        (substring(1, Some(2)), "", ""),
        (
            TextMap::Affix {
                before: "social:".into(),
                after: "!".into(),
            },
            "é",
            "social:é!",
        ),
    ] {
        assert_eq!(map_text(&map, value), want, "{map:?} {value:?}");
    }
    assert!(Map::new(&substring(0, Some(2))).is_err());
}

/// Every code point's case takes at most half again its bytes, as [`Growth`] counts on.
#[test]
fn a_case_takes_at_most_half_again_the_bytes() {
    for c in (0..=0x10_FFFF).filter_map(char::from_u32) {
        for cased in [upper(c), lower(c)] {
            assert!(2 * cased.len_utf8() <= 3 * c.len_utf8(), "{c:?}");
        }
    }
}

/// Random text through each map, as plain rows and as a dictionary's entries, and through two
/// maps chained, gives each value mapped alone, within the map's growth.
#[test]
fn maps_of_rows_and_entries_match_each_value_mapped() {
    const PIECES: [&str; 8] = ["a", "B", " ", "\u{3000}", "ß", "Ω", "ab", "ᾳ"];
    let trim = |ends, of: &str| TextMap::Trim {
        ends,
        of: of.into(),
    };
    let maps = [
        TextMap::Lower,
        TextMap::Upper,
        trim(Ends::Both, " \u{3000}"),
        trim(Ends::Start, " a"),
        trim(Ends::End, "Ωß"),
        TextMap::Replace {
            from: "ab".into(),
            to: "xyz".into(),
        },
        TextMap::Substring {
            start: 2,
            length: Some(3),
        },
        TextMap::Substring {
            start: 1,
            length: None,
        },
        regexp("a(.)", r"\1\1"),
        TextMap::RegexpReplace {
            pattern: "a|(ß?)".into(),
            replacement: r"-\1\1".into(),
            matches: Matches::All,
        },
        TextMap::Affix {
            before: "<".into(),
            after: "ab>".into(),
        },
    ];
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    for round in 0..200 {
        let rows = 1 + rng.below(40) as usize;
        let values: Vec<String> = (0..rows)
            .map(|_| {
                let pieces = rng.below(6);
                (0..pieces)
                    .map(|_| PIECES[rng.below(PIECES.len() as u64) as usize])
                    .collect()
            })
            .collect();
        let nulls: Vec<u8> = (0..rows).map(|_| u8::from(rng.below(5) != 0)).collect();
        let mut offsets = vec![0u32];
        let mut bytes = Vec::new();
        for value in &values {
            bytes.extend_from_slice(value.as_bytes());
            offsets.push(bytes.len() as u32);
        }
        let entries: Vec<&[u8]> = values.iter().map(|value| value.as_bytes()).collect();
        let dictionary = DictionaryValues {
            scope: 3,
            column: 0,
            entries: DictEntries::byte_arrays(&entries),
        };
        let ids: Vec<u32> = (0..rows as u32).collect();
        let plain = [WcolColumn::Utf8 {
            column: 0,
            offsets: &offsets,
            lengths: None,
            bytes: &bytes,
            nulls: &nulls,
        }];
        let coded = [WcolColumn::DictId {
            column: 0,
            ids: &ids,
            nulls: &nulls,
            dictionary: DictRef::Shared(&dictionary),
        }];
        let first = &maps[rng.below(maps.len() as u64) as usize];
        let second = &maps[rng.below(maps.len() as u64) as usize];
        let exprs = [
            Computed {
                id: 10,
                expr: ColumnExpr::MapText {
                    text: 0,
                    map: first.clone(),
                },
            },
            Computed {
                id: 11,
                expr: ColumnExpr::MapText {
                    text: 10,
                    map: second.clone(),
                },
            },
        ];
        for columns in [&plain, &coded] {
            let batch = WcolBatch {
                row_count: rows,
                dict_scope: 3,
                columns,
            };
            let mut computing =
                Computing::open(&exprs, &catalog(), |id| id == 0, limits(rows)).unwrap();
            computing.fill(&batch, None).unwrap();
            let (once, twice) = computing
                .with(&batch, |lent| {
                    Ok((strings(&lent.columns[1]), strings(&lent.columns[2])))
                })
                .unwrap();
            for row in 0..rows {
                let present = nulls[row] != 0;
                let mapped = map_text(first, &values[row]);
                let most = Growth::of(first).most(values[row].len(), 1).unwrap();
                assert!(mapped.len() <= most, "{first:?} {:?}", values[row]);
                let want = (
                    present.then(|| mapped.clone()),
                    present.then(|| map_text(second, &mapped)),
                );
                assert_eq!(
                    (once[row].clone(), twice[row].clone()),
                    want,
                    "round {round} row {row}"
                );
            }
        }
    }
}

/// Text past the 4 GiB a column's offsets reach is WCOL's limit on valid rows, refused and
/// not a bug, before its room is asked for: a batch's mapped rows, and a dictionary's entries.
#[test]
fn mapped_text_past_4_gib_is_refused() {
    let past = u32::MAX as usize + 1;
    let refused = |err: WcolError| (err.class(), err.as_str().to_string());
    let batch = write_rows(&mut [0], &mut Vec::new(), 0, past, |_, _, _| Ok(()));
    assert_eq!(
        refused(batch.unwrap_err()),
        (
            ErrorClass::Refused,
            "a batch of text past 4 GiB".to_string()
        )
    );
    // A megabyte entry that a map may make 4097 times as long.
    let (ends, bytes) = ([1u32 << 20], vec![b'a'; 1 << 20]);
    let entries = Entries::Bytes(&ends, &bytes);
    let dictionary = "a dictionary's mapped text past 4 GiB".to_string();
    for times in [4097, usize::MAX] {
        let growth = Growth {
            times,
            per: 1,
            text: 0,
        };
        let mut map = Map::new(&TextMap::Lower).unwrap();
        assert_eq!(
            refused(mapped(&mut map, growth, entries).unwrap_err()),
            (ErrorClass::Refused, dictionary.clone())
        );
    }
}

/// A batch's rows whose bound overflows is as much WCOL's limit on valid rows as one past
/// 4 GiB, and refused as it is.
#[test]
fn a_batch_whose_mapped_text_bound_overflows_is_refused() {
    let columns = [text_column(0, &[0, 2], b"ab", &[1])];
    let batch = WcolBatch {
        row_count: 1,
        dict_scope: 0,
        columns: &columns,
    };
    let mut text = Text::new(&TextMap::Lower, 1).unwrap();
    text.growth = Growth {
        times: usize::MAX,
        per: 1,
        text: 0,
    };
    let refused = text
        .compute(1, columns[0], &batch, None, &mut [0])
        .unwrap_err();
    assert_eq!(refused.class(), ErrorClass::Refused);
    assert_eq!(refused.as_str(), "a batch's mapped text past memory");
}
