use wcol_data::catalog::{ColumnKind, Logical, PhysicalType};
use wcol_data::mask::is_set;
use wcol_predicate::{CmpOp, Literal, Predicate};

use super::*;
use crate::kernels::compute::tests::{limits, strings, text_column, Rng};
use crate::kernels::compute::{Computing, Kind, Limits};
use crate::program::compute::{ColumnExpr, Computed, TextMap, Value};

fn catalog() -> Vec<CatalogColumn> {
    let column = |kind, physical| CatalogColumn {
        name: String::new(),
        kind,
        physical,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column(ColumnKind::Number, PhysicalType::Int32),
        column(ColumnKind::Number, PhysicalType::Int64),
        column(ColumnKind::Text, PhysicalType::ByteArray),
        column(ColumnKind::Number, PhysicalType::Double),
    ]
}

fn compare(column: u32, op: CmpOp, value: i64) -> Vec<Predicate> {
    vec![Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    }]
}

fn constant(id: u32, value: Value) -> Computed {
    Computed {
        id,
        expr: ColumnExpr::Constant(value),
    }
}

fn case(id: u32, branches: Vec<Branch>, otherwise: Option<u32>, of: Type) -> Computed {
    Computed {
        id,
        expr: ColumnExpr::Case {
            branches,
            otherwise,
            of,
        },
    }
}

fn ints(column: &WcolColumn<'_>) -> Vec<Option<i64>> {
    let WcolColumn::I64 {
        values: IntValues::I64(values),
        nulls,
        ..
    } = *column
    else {
        panic!("{column:?}")
    };
    (values.iter().zip(nulls))
        .map(|(&value, &present)| (present != 0).then_some(value))
        .collect()
}

fn floats(column: &WcolColumn<'_>) -> Vec<Option<f64>> {
    let WcolColumn::F64 {
        values: FloatValues::F64(values),
        nulls,
        ..
    } = *column
    else {
        panic!("{column:?}")
    };
    (values.iter().zip(nulls))
        .map(|(&value, &present)| (present != 0).then_some(value))
        .collect()
}

/// `computing`'s columns from `from` on, over `batch`, filled for the rows `selected` keeps.
fn filled<T>(
    computing: &mut Computing,
    batch: &WcolBatch<'_>,
    selected: Option<&[u32]>,
    from: usize,
    each: impl Fn(&WcolColumn<'_>) -> T,
) -> Result<Vec<T>, String> {
    computing
        .fill(batch, selected)
        .map_err(|error| error.to_string())?;
    let got = computing.with(batch, |lent| {
        Ok(lent.columns[from..].iter().map(&each).collect())
    });
    Ok(got.unwrap())
}

/// A branch's predicates test computed columns before the `CASE` as they test the table's:
/// a lower-cased text's pattern and a length's comparison.
#[test]
fn a_branch_tests_computed_columns() {
    let columns = [text_column(
        2,
        &[0, 3, 6, 8, 9],
        b"ABCxyzaBq",
        &[1, 1, 1, 1],
    )];
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 0,
        columns: &columns,
    };
    let mut catalog = catalog();
    catalog.resize(5, catalog[2].clone());
    catalog.extend([catalog[0].clone(), catalog[0].clone(), catalog[0].clone()]);
    let like = Predicate::Like {
        column: 4,
        pattern: "%b%".into(),
        negated: false,
    };
    let branch = |when, then| Branch { when, then };
    let exprs = [
        Computed {
            id: 4,
            expr: ColumnExpr::MapText {
                text: 2,
                map: TextMap::Lower,
            },
        },
        Computed {
            id: 5,
            expr: ColumnExpr::CharLength { text: 2 },
        },
        constant(6, Value::Int(1)),
        case(
            7,
            vec![branch(vec![like], 6), branch(compare(5, CmpOp::LtEq, 1), 5)],
            None,
            Type::Int,
        ),
    ];
    let mut computing = Computing::open(&exprs, &catalog, |id| id == 2, limits(4)).unwrap();
    let got = filled(&mut computing, &batch, None, 4, ints).unwrap();
    assert_eq!(got[0], [Some(1), None, Some(1), Some(1)]);
}

/// A row takes the first branch whose predicates hold on it, a predicate on NULL holding on
/// none; the rows none take the `ELSE`, NULL without one; a NULL value stays NULL, and a row
/// not selected is NULL.
#[test]
fn a_row_takes_the_first_branch_that_holds() {
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[0, 3, 0, 0, 5, 7]),
            nulls: &[1, 1, 1, 0, 1, 1],
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(&[10, 20, 30, 40, 50, 60]),
            nulls: &[1, 1, 0, 1, 1, 1],
        },
    ];
    let batch = WcolBatch {
        row_count: 6,
        dict_scope: 0,
        columns: &columns,
    };
    let branch = |when, then| Branch { when, then };
    let exprs = [
        constant(5, Value::Int(1)),
        constant(6, Value::Int(2)),
        case(
            7,
            vec![
                branch(compare(0, CmpOp::Eq, 0), 5),
                branch(compare(0, CmpOp::GtEq, 5), 1),
            ],
            Some(6),
            Type::Int,
        ),
        case(
            8,
            vec![branch(compare(0, CmpOp::Eq, 3), 1)],
            None,
            Type::Int,
        ),
    ];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 2, limits(8)).unwrap();
    let (some, none) = (Some, None::<i64>);
    let got = filled(&mut computing, &batch, None, 4, ints).unwrap();
    assert_eq!(
        got,
        [
            vec![some(1), some(2), some(1), some(2), some(50), some(60)],
            vec![none, some(20), none, none, none, none],
        ]
    );
    let got = filled(&mut computing, &batch, Some(&[0b11_0010]), 4, ints).unwrap();
    assert_eq!(
        got,
        [
            vec![none, some(2), none, none, some(50), some(60)],
            vec![none, some(20), none, none, none, none],
        ]
    );
}

/// Text of dictionaries stays a dictionary, theirs back to back under the batch's scope,
/// built once while they last and again when one changes.
#[test]
fn text_of_dictionaries_stays_a_dictionary() {
    let words = |scope, entries: &[&str]| DictionaryValues {
        scope,
        column: 2,
        entries: DictEntries::byte_arrays(entries),
    };
    let (first, second) = (words(4, &["a", "bb", "c"]), words(5, &["x", "y", "z"]));
    let batch = |dictionary: &DictionaryValues, f: &mut dyn FnMut(&WcolBatch<'_>)| {
        let columns = [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I32(&[0, 1, 0, 0]),
                nulls: &[1; 4],
            },
            WcolColumn::DictId {
                column: 2,
                ids: &[2, 0, 0, 1],
                nulls: &[1, 1, 0, 1],
                dictionary: DictRef::Shared(dictionary),
            },
        ];
        f(&WcolBatch {
            row_count: 4,
            dict_scope: dictionary.scope,
            columns: &columns,
        })
    };
    let then = Branch {
        when: compare(0, CmpOp::Eq, 0),
        then: 2,
    };
    let exprs = [
        constant(5, Value::Text("none".into())),
        case(6, vec![then], Some(5), Type::Text),
    ];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 3, limits(4)).unwrap();
    let joined = |column: &WcolColumn<'_>| match *column {
        WcolColumn::DictId { dictionary, .. } => {
            let first = dictionary.as_entries().bytes(0).unwrap().as_ptr();
            (dictionary.id(), first as usize, strings(column))
        }
        ref other => panic!("{other:?}"),
    };
    let s = |text: &str| Some(text.to_string());
    let mut got = Vec::new();
    batch(&first, &mut |batch| {
        got.push(filled(&mut computing, batch, None, 3, joined).unwrap());
        got.push(filled(&mut computing, batch, None, 3, joined).unwrap());
    });
    batch(&second, &mut |batch| {
        got.push(filled(&mut computing, batch, None, 3, joined).unwrap());
    });
    let [(id, at, rows)] = &got[0][..] else {
        panic!()
    };
    assert_eq!(
        (*id, &rows[..]),
        (
            DictionaryId {
                scope: 4,
                column: 6,
                entries: 4
            },
            &[s("c"), s("none"), None, s("bb")][..]
        )
    );
    assert_eq!(got[1][0].1, *at, "kept while its dictionaries last");
    let [(id, _, rows)] = &got[2][..] else {
        panic!()
    };
    assert_eq!(
        (*id, &rows[..]),
        (
            DictionaryId {
                scope: 5,
                column: 6,
                entries: 4
            },
            &[s("z"), s("none"), None, s("y")][..]
        )
    );
}

/// A CASE of NULLs alone, which joins no dictionary, is one under each batch's scope: a stream
/// refuses a column of another.
#[test]
fn text_of_nulls_alone_is_under_each_batchs_scope() {
    let exprs = [Computed {
        id: 4,
        expr: ColumnExpr::null(Type::Text),
    }];
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 4, limits(2)).unwrap();
    for scope in [1, 2] {
        let batch = WcolBatch {
            row_count: 2,
            dict_scope: scope,
            columns: &[],
        };
        computing.fill(&batch, None).unwrap();
        let held = computing.with(&batch, |lent| match lent.columns[0] {
            WcolColumn::DictId { dictionary, .. } => Ok(dictionary.id().scope),
            other => panic!("{other:?}"),
        });
        assert_eq!(held.unwrap(), scope);
    }
}

/// Text of plain rows is written in two passes into a buffer of the batch's bytes, which take
/// at most each value's bound: a dictionary written row by row past it fails.
#[test]
fn text_of_plain_rows_takes_its_bound() {
    const BYTES: &[u8] = b"http://a.com/xhttps://b.org/y";
    let long = DictionaryValues {
        scope: 0,
        column: 1,
        entries: DictEntries::byte_arrays(&["0123456789".repeat(4)]),
    };
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[0, 1, 0]),
            nulls: &[1, 1, 1],
        },
        WcolColumn::DictId {
            column: 1,
            ids: &[0; 3],
            nulls: &[1; 3],
            dictionary: DictRef::Shared(&long),
        },
        text_column(2, &[0, 14, 14, 29], BYTES, &[1, 0, 1]),
    ];
    let batch = WcolBatch {
        row_count: 3,
        dict_scope: 0,
        columns: &columns,
    };
    let then = |then| Branch {
        when: compare(0, CmpOp::Eq, 0),
        then,
    };
    let exprs = [
        constant(5, Value::Text("-".into())),
        case(6, vec![then(2)], Some(5), Type::Text),
    ];
    let limits = Limits {
        batch_rows: 3,
        dictionary_bytes: 64,
        text_bytes: BYTES.len(),
    };
    let mut computing = Computing::open(&exprs, &catalog(), |id| id < 3, limits).unwrap();
    let s = |text: &str| Some(text.to_string());
    let got = filled(&mut computing, &batch, None, 4, strings).unwrap();
    assert_eq!(
        got,
        [vec![s("http://a.com/x"), s("-"), s("https://b.org/y")]]
    );
    let Kind::Case(held) = &computing.columns[1].kind else {
        panic!("a CASE")
    };
    let Rows::Text(text) = &held.rows else {
        panic!("text")
    };
    assert_eq!(text.bytes.capacity(), BYTES.len() + 1);
    let held = Computing::bytes_for(&exprs, &catalog(), limits);
    assert!(held >= BYTES.len() + 3 + 4 * 4 + 3, "{held}");
    // Forty bytes a row of the dictionary: one row within the bound of its 29 and the plain
    // column's 29, two past it.
    let past = [
        constant(5, Value::Text("-".into())),
        case(6, vec![then(1)], Some(2), Type::Text),
    ];
    let mut computing = Computing::open(&past, &catalog(), |id| id < 3, limits).unwrap();
    assert!(computing.fill(&batch, Some(&[0b001])).is_ok());
    assert!(computing.fill(&batch, None).is_err());
}

/// A value of another type than the `CASE`'s fails the batch.
#[test]
fn a_value_of_another_type_fails() {
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[0]),
            nulls: &[1],
        },
        text_column(2, &[0, 1], b"a", &[1]),
    ];
    let batch = WcolBatch {
        row_count: 1,
        dict_scope: 0,
        columns: &columns,
    };
    for (then, of) in [
        (0, Type::Text),
        (2, Type::Int),
        (0, Type::Float),
        (2, Type::Float),
    ] {
        let branch = Branch {
            when: Vec::new(),
            then,
        };
        let exprs = [case(5, vec![branch], None, of)];
        let mut computing = Computing::open(&exprs, &catalog(), |id| id < 3, limits(1)).unwrap();
        assert!(computing.fill(&batch, None).is_err(), "{of:?}");
    }
}

/// xorshift64: the same numbers for the same seed.
/// Random `CASE`s of integers, floats and text, over plain and dictionary columns with NULLs and
/// random selections, give what a row-by-row reading of SQL gives on every selected row.
#[test]
fn cases_match_a_row_by_row_reference() {
    const OPS: [CmpOp; 6] = [
        CmpOp::Eq,
        CmpOp::NotEq,
        CmpOp::Lt,
        CmpOp::LtEq,
        CmpOp::Gt,
        CmpOp::GtEq,
    ];
    const WORDS: [&str; 4] = ["", "a", "ab", "naïve"];
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for round in 0..300 {
        let rows = 1 + rng.below(70) as usize;
        let mut draw = |n: u64| (0..rows).map(|_| rng.below(n)).collect::<Vec<_>>();
        let tested: Vec<i32> = draw(5).iter().map(|&v| v as i32 - 2).collect();
        let tested_nulls: Vec<u8> = draw(4).iter().map(|&v| u8::from(v != 0)).collect();
        let numbers: Vec<i64> = draw(1000).iter().map(|&v| v as i64 - 500).collect();
        let ids: Vec<u32> = draw(WORDS.len() as u64).iter().map(|&v| v as u32).collect();
        let nulls: Vec<u8> = draw(5).iter().map(|&v| u8::from(v != 0)).collect();
        let selected: Vec<bool> = draw(3).iter().map(|&v| v != 0).collect();
        let words = DictionaryValues {
            scope: 1,
            column: 2,
            entries: DictEntries::byte_arrays(&WORDS),
        };
        let int_entries = DictionaryValues {
            scope: 1,
            column: 1,
            entries: DictEntries::int64(&numbers),
        };
        let halves: Vec<f64> = numbers.iter().map(|&v| v as f64 / 2.0).collect();
        let narrow: Vec<f32> = halves.iter().map(|&v| v as f32).collect();
        let float_entries = DictionaryValues {
            scope: 1,
            column: 3,
            entries: DictEntries::double(&halves),
        };
        let row_ids: Vec<u32> = (0..rows as u32).collect();
        let (mut offsets, mut bytes) = (vec![0u32], Vec::new());
        for &id in &ids {
            bytes.extend_from_slice(WORDS[id as usize].as_bytes());
            offsets.push(bytes.len() as u32);
        }
        let plain = round % 2 == 0;
        let columns = [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I32(&tested),
                nulls: &tested_nulls,
            },
            match plain {
                true => WcolColumn::I64 {
                    column: 1,
                    values: IntValues::I64(&numbers),
                    nulls: &nulls,
                },
                false => WcolColumn::DictId {
                    column: 1,
                    ids: &row_ids,
                    nulls: &nulls,
                    dictionary: DictRef::Shared(&int_entries),
                },
            },
            match plain {
                true => WcolColumn::Utf8 {
                    column: 2,
                    offsets: &offsets,
                    lengths: None,
                    bytes: &bytes,
                    nulls: &nulls,
                },
                false => WcolColumn::DictId {
                    column: 2,
                    ids: &ids,
                    nulls: &nulls,
                    dictionary: DictRef::Shared(&words),
                },
            },
            match round % 3 {
                0 => WcolColumn::F64 {
                    column: 3,
                    values: FloatValues::F64(&halves),
                    nulls: &nulls,
                },
                1 => WcolColumn::F64 {
                    column: 3,
                    values: FloatValues::F32(&narrow),
                    nulls: &nulls,
                },
                _ => WcolColumn::DictId {
                    column: 3,
                    ids: &row_ids,
                    nulls: &nulls,
                    dictionary: DictRef::Shared(&float_entries),
                },
            },
        ];
        let batch = WcolBatch {
            row_count: rows,
            dict_scope: 1,
            columns: &columns,
        };
        // Two constants of each type, then a CASE of each with the same branches.
        let mut whens = Vec::new();
        for _ in 0..1 + rng.below(4) {
            let op = OPS[rng.below(6) as usize];
            whens.push((op, rng.below(5) as i64 - 2, rng.below(2) == 0));
        }
        let otherwise = rng.below(3);
        let case_of = |id, column, constant, of| {
            let branches = (whens.iter())
                .map(|&(op, value, own)| Branch {
                    when: compare(0, op, value),
                    then: if own { column } else { constant },
                })
                .collect();
            let otherwise = [None, Some(column), Some(constant + 1)][otherwise as usize];
            case(id, branches, otherwise, of)
        };
        let exprs = [
            constant(10, Value::Int(7)),
            constant(11, Value::Int(-7)),
            constant(12, Value::Text("x".into())),
            constant(13, Value::Text("yz".into())),
            constant(14, Value::Float(0.5f64.to_bits())),
            constant(15, Value::Float((-0.5f64).to_bits())),
            case_of(16, 1, 10, Type::Int),
            case_of(17, 2, 12, Type::Text),
            case_of(18, 3, 14, Type::Float),
        ];
        let mut computing = Computing::open(&exprs, &catalog(), |id| id < 4, limits(70)).unwrap();
        let mut mask = vec![0u32; words_for(rows)];
        (0..rows)
            .filter(|&row| selected[row])
            .for_each(|row| mask[row / 32] |= 1 << (row % 32));
        computing.fill(&batch, Some(&mask)).unwrap();
        let got = computing.with(&batch, |lent| {
            let [.., int, text, float] = lent.columns else {
                panic!("three CASEs")
            };
            Ok((ints(int), strings(text), floats(float)))
        });
        let (got_ints, got_texts, got_floats) = got.unwrap();
        for row in (0..rows).filter(|&row| is_set(&mask, row)) {
            let x = i64::from(tested[row]);
            let holds = |&&(op, value, _): &&(CmpOp, i64, bool)| {
                tested_nulls[row] != 0 && cmp(op, x, value)
            };
            let pick = match whens.iter().find(holds) {
                Some(&(_, _, true)) => Pick::Column,
                Some(&(_, _, false)) => Pick::Branch,
                None => [Pick::Null, Pick::Column, Pick::Else][otherwise as usize],
            };
            let present = nulls[row] != 0;
            let expected = match pick {
                Pick::Null => (None, None, None),
                Pick::Column => (
                    present.then_some(numbers[row]),
                    present.then(|| WORDS[ids[row] as usize].to_string()),
                    present.then_some(halves[row]),
                ),
                Pick::Branch => (Some(7), Some("x".to_string()), Some(0.5)),
                Pick::Else => (Some(-7), Some("yz".to_string()), Some(-0.5)),
            };
            let got = (got_ints[row], got_texts[row].clone(), got_floats[row]);
            assert_eq!(got, expected, "round {round} row {row}");
        }
    }
}

/// The value a row takes: none, the column's, a branch's constant, or the `ELSE`'s constant.
#[derive(Clone, Copy)]
enum Pick {
    Null,
    Column,
    Branch,
    Else,
}

fn cmp(op: CmpOp, x: i64, value: i64) -> bool {
    match op {
        CmpOp::Eq => x == value,
        CmpOp::NotEq => x != value,
        CmpOp::Lt => x < value,
        CmpOp::LtEq => x <= value,
        CmpOp::Gt => x > value,
        CmpOp::GtEq => x >= value,
    }
}

/// Dictionaries too long to hold back to back are WCOL's limit on valid rows, refused and not
/// a bug.
#[test]
fn dictionaries_past_4_gib_together_are_refused() {
    let mut text = Text {
        offsets: vec![0],
        bytes: Vec::new(),
        most: 0,
        ids: Vec::new(),
        bases: vec![0; 2],
        joined_from: Vec::new(),
        held: Held::Plain,
    };
    // Each says it ends at 2 GiB: their length is checked before a byte of them is read.
    let ends = [1 << 31];
    let lent = |_| {
        Some(DictRef::Lent {
            scope: 0,
            column: 0,
            entries: Entries::Bytes(&ends, &[]),
        })
    };
    let refused = text.join(1, 0, 2, lent).unwrap_err();
    assert_eq!(refused.class(), wcol_data::error::ErrorClass::Refused);
    assert_eq!(refused.as_str(), "a CASE's dictionary past 4 GiB");
}

/// Rows' lengths that pass 4 GiB together are refused with their sum, whatever `usize` holds:
/// one long value named by many rows is all it takes.
#[test]
fn lengths_past_4_gib_together_are_refused_with_their_sum() {
    let mut offsets = [0, u32::MAX, u32::MAX, 2];
    let mut bytes = Vec::new();
    let refused = summed(&mut offsets, &mut bytes, usize::MAX);
    assert_eq!(refused, Err(2 * u64::from(u32::MAX) + 2));
    assert!(bytes.is_empty());
}
