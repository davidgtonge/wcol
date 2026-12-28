use super::*;
use crate::program::compute::{ArithOp, CastTo, DateField, MathFn, Ticks};
use wcol_data::catalog::{Logical, PhysicalType, TimeUnit};
use wcol_data::error::ErrorClass;
use wcol_data::{utf8_span, DictEntries, Entry, OwnedColumn, OwnedWcolBatch};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// Batches of up to `batch_rows` rows, of text and dictionaries far within their room.
pub(super) fn limits(batch_rows: usize) -> Limits {
    Limits {
        batch_rows,
        dictionary_bytes: 1 << 20,
        text_bytes: 1 << 20,
    }
}

/// The minute of `column`'s seconds since the epoch.
pub(super) fn minute_of(column: u32) -> ColumnExpr {
    ColumnExpr::DateTrunc {
        column,
        field: DateField::Minute,
        ticks: Ticks::Of(TimeUnit::Seconds),
    }
}

/// Xorshift: random enough for property tests, and the same each run.
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

pub(super) fn text_column(
    column: u32,
    offsets: &'static [u32],
    bytes: &'static [u8],
    present: &'static [u8],
) -> WcolColumn<'static> {
    WcolColumn::Utf8 {
        column,
        offsets,
        lengths: None,
        bytes,
        present,
    }
}

pub(super) fn strings(column: &WcolColumn<'_>) -> Vec<Option<String>> {
    let string = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
    match *column {
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            present,
            ..
        } => (0..present.len())
            .map(|row| (present[row] != 0).then(|| string(utf8_span(offsets, lengths, bytes, row))))
            .collect(),
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => (0..present.len())
            .map(|row| {
                let entries = dictionary.as_entries();
                (present[row] != 0).then(|| string(entries.bytes(ids[row] as usize).unwrap()))
            })
            .collect(),
        ref other => panic!("{other:?}"),
    }
}

impl Computing {
    /// [`Self::fill_stage`] of every stage, for the same rows.
    pub(super) fn fill(
        &mut self,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
    ) -> WcolResult<()> {
        (0..self.ends.len()).try_for_each(|stage| self.fill_stage(stage, batch, selected).map(drop))
    }

    /// `f` of `batch` with the columns last filled.
    pub(super) fn with<T>(
        &mut self,
        batch: &WcolBatch<'_>,
        f: impl FnOnce(&WcolBatch<'_>) -> WcolResult<T>,
    ) -> WcolResult<T> {
        self.again(batch)?.with(f)
    }
}

/// A batch of an INT32 column 0, an INT64 column 1, and a text column 2 of dictionary ids.
fn columns<'a>(
    int32: &'a [i32],
    int64: &'a [i64],
    ids: &'a [u32],
    present: &'a [u8],
    words: &'a DictEntries,
) -> [WcolColumn<'a>; 3] {
    [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(int32),
            present,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(int64),
            present,
        },
        WcolColumn::DictId {
            column: 2,
            ids,
            present,
            dictionary: DictRef::Shared(words),
        },
    ]
}

fn ints(column: &WcolColumn<'_>) -> Vec<Option<i64>> {
    match *column {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            present,
            ..
        } => values
            .iter()
            .zip(present)
            .map(|(&v, &p)| (p != 0).then_some(v))
            .collect(),
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => ids
            .iter()
            .zip(present)
            .map(|(&id, &p)| {
                (p != 0).then(|| match dictionary.as_entries().get(id as usize) {
                    Some(Entry::Int(v)) => v,
                    other => panic!("{other:?}"),
                })
            })
            .collect(),
        other => panic!("{other:?}"),
    }
}

fn arith(op: ArithOp, left: u32, right: u32) -> ColumnExpr {
    ColumnExpr::Arith {
        op,
        left,
        right,
        of: Type::Int,
    }
}

fn computed(id: u32, expr: ColumnExpr) -> Computed {
    Computed { id, expr }
}

/// Each expression on plain integers, a dictionary and text: the minute of an hour and its
/// start floor negative seconds as timestamps do, and a byte length is a dictionary's, once an
/// entry, so equal lengths share no id but are equal values.
#[test]
fn each_expression_computes_its_rows_and_a_dictionary_once_an_entry() {
    let words = DictEntries::byte_arrays(&[&b"ab"[..], b"", b"xy", b"hello"]);
    let int32 = [5, -6, 7, 0];
    let int64 = [3_599, -1, 61, 7_260];
    let (ids, present) = ([3, 0, 2, 1], [1, 1, 0, 1]);
    let columns = columns(&int32, &int64, &ids, &present, &words);
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 7,
        columns: &columns,
    };
    let exprs = [
        computed(10, ColumnExpr::Constant(Value::Int(1))),
        computed(11, arith(ArithOp::Sub, 0, 10)),
        computed(12, minute_of(1)),
        computed(13, ColumnExpr::MinuteOfHour { seconds: 1 }),
        computed(14, ColumnExpr::ByteLength { text: 2 }),
        // One computed column read by another: the start of the minute, plus a second.
        computed(15, arith(ArithOp::Add, 12, 10)),
    ];
    let mut computing = Computing::open(&exprs, &[], |id| id < 3, limits(4)).unwrap();
    computing.fill(&batch, None).unwrap();
    let got: Vec<_> = computing
        .with(&batch, |lent| {
            Ok(lent.columns[3..].iter().map(ints).collect())
        })
        .unwrap();
    let (some, none) = (Some, None::<i64>);
    assert_eq!(
        got,
        vec![
            vec![some(1), some(1), some(1), some(1)],
            vec![some(4), some(-7), none, some(-1)],
            vec![some(3_540), some(-60), none, some(7_260)],
            vec![some(59), some(59), none, some(1)],
            vec![some(5), some(2), none, some(0)],
            vec![some(3_541), some(-59), none, some(7_261)],
        ]
    );
    let derived = computing.with(&batch, |lent| match lent.columns[7] {
        WcolColumn::DictId { dictionary, .. } => Ok(dictionary.entry_count()),
        _ => Err("a text column's length keeps its dictionary's ids".into()),
    });
    assert_eq!(derived.unwrap(), 4);
}

/// An integer sum is checked at its column's width on the rows a filter keeps, not on the
/// rows it drops, which the scanner may leave holding anything.
#[test]
fn an_overflow_fails_only_on_a_kept_row() {
    let words = DictEntries::byte_arrays(&[&b"a"[..]]);
    let int32 = [i32::MIN, 5, i32::MIN, 1];
    let int64 = [0; 4];
    let (ids, present) = ([0; 4], [1, 1, 0, 1]);
    let columns = columns(&int32, &int64, &ids, &present, &words);
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 0,
        columns: &columns,
    };
    let exprs = [
        computed(9, ColumnExpr::Constant(Value::Int(1))),
        computed(10, arith(ArithOp::Sub, 0, 9)),
    ];
    let mut computing = Computing::open(&exprs, &[], |id| id < 3, limits(4)).unwrap();
    // Row 0 overflows INT32; row 2 would, but it is NULL.
    let error = computing.fill(&batch, None).unwrap_err();
    assert!(error.as_str().contains("row 0"), "{error}");
    assert_eq!(error.class(), ErrorClass::BadInput);
    computing.fill(&batch, Some(&[0b1110])).unwrap();
    let sums = computing.with(&batch, |lent| Ok(ints(&lent.columns[4])));
    assert_eq!(sums.unwrap()[1..], [Some(4), None, Some(0)]);
}

/// A float constant is its value on every row, and arithmetic with it a float, NULL where its
/// other operand is.
#[test]
fn a_float_constant_computes_as_a_double() {
    let words = DictEntries::byte_arrays(&[&b"a"[..]]);
    let int32 = [3, -1, 7];
    let (int64, ids, valued) = ([0; 3], [0; 3], [1, 1, 0]);
    let columns = columns(&int32, &int64, &ids, &valued, &words);
    let batch = WcolBatch {
        row_count: 3,
        dict_scope: 0,
        columns: &columns,
    };
    let float = |op, left, right| ColumnExpr::Arith {
        op,
        left,
        right,
        of: Type::Float,
    };
    let exprs = [
        computed(9, ColumnExpr::Constant(Value::Float(2.5f64.to_bits()))),
        computed(10, float(ArithOp::Sub, 0, 9)),
        computed(11, float(ArithOp::Div, 9, 0)),
    ];
    let mut computing = Computing::open(&exprs, &[], |id| id < 3, limits(3)).unwrap();
    computing.fill(&batch, None).unwrap();
    let got = computing.with(&batch, |lent| {
        let floats = |column: &WcolColumn<'_>| match *column {
            WcolColumn::F64 {
                values: FloatValues::F64(values),
                present,
                ..
            } => (values.iter().zip(present))
                .map(|(&v, &p)| (p != 0).then_some(v))
                .collect::<Vec<_>>(),
            ref other => panic!("{other:?}"),
        };
        Ok(lent.columns[3..].iter().map(floats).collect::<Vec<_>>())
    });
    let got = got.unwrap();
    assert_eq!(got[0], [Some(2.5); 3]);
    assert_eq!(got[1], [Some(0.5), Some(-3.5), None]);
    assert_eq!(got[2], [Some(2.5 / 3.0), Some(-2.5), None]);
}

/// A minute's start below INT64's least fails as a sum past its width does, only on a kept
/// row; and an integer past INT32 adds in INT64, as DuckDB adds it.
#[test]
fn a_minute_past_int64_fails_and_a_wide_integer_widens() {
    let words = DictEntries::byte_arrays(&[&b"a"[..]]);
    let int32 = [i32::MAX, 0, -1, 0];
    let int64 = [i64::MIN, 0, 61, -61];
    let (ids, present) = ([0; 4], [1; 4]);
    let columns = columns(&int32, &int64, &ids, &present, &words);
    let batch = WcolBatch {
        row_count: 4,
        dict_scope: 0,
        columns: &columns,
    };
    let wide = 3_000_000_000;
    let exprs = [
        computed(9, minute_of(1)),
        computed(10, ColumnExpr::Constant(Value::Int(wide))),
        computed(11, arith(ArithOp::Add, 0, 10)),
    ];
    let mut computing = Computing::open(&exprs, &[], |id| id < 3, limits(4)).unwrap();
    let error = computing.fill(&batch, None).unwrap_err();
    assert!(
        (error.as_str()).contains("column 9 overflows its type at row 0"),
        "{error}"
    );
    computing.fill(&batch, Some(&[0b1110])).unwrap();
    let got = computing.with(&batch, |lent| {
        Ok(lent.columns[3..].iter().map(ints).collect::<Vec<_>>())
    });
    let got = got.unwrap();
    assert_eq!(got[0][1..], [Some(0), Some(60), Some(-120)]);
    let sums = [i64::from(i32::MAX) + wide, wide, wide - 1, wide];
    assert_eq!(got[2], sums.map(Some));
}

/// A text column's length is its characters (code points), and its strlen its bytes, over
/// packed rows, rows lent from a page, and a dictionary's entries: ASCII, two-, three- and
/// four-byte characters, and an `e` with a combining accent, two characters. The last row is
/// NULL, its span past the bytes, as a row the scanner left unset may be.
#[test]
fn a_length_counts_characters_and_a_strlen_bytes() {
    let texts = [
        "apple",
        "\u{c4}pfel",
        "\u{65e5}\u{672c}",
        "\u{1f600} ok",
        "e\u{301}",
    ];
    let chars = [5, 5, 2, 4, 2];
    let valued = [1, 1, 1, 1, 1, 0];
    let lengths = |column: WcolColumn<'_>| {
        let exprs = [
            computed(9, ColumnExpr::CharLength { text: 2 }),
            computed(10, ColumnExpr::ByteLength { text: 2 }),
        ];
        let mut computing = Computing::open(&exprs, &[], |id| id == 2, limits(6)).unwrap();
        let columns = [column];
        let batch = WcolBatch {
            row_count: 6,
            dict_scope: 0,
            columns: &columns,
        };
        computing.fill(&batch, None).unwrap();
        let lent = computing.with(&batch, |lent| {
            Ok([ints(&lent.columns[1]), ints(&lent.columns[2])])
        });
        lent.unwrap()
    };
    // The lengths of the texts at `at`, then NULL.
    let expected = |at: [usize; 5]| {
        let of = |f: &dyn Fn(usize) -> i64| {
            let values = at.iter().map(|&at| Some(f(at)));
            values.chain([None]).collect::<Vec<_>>()
        };
        [of(&|at| chars[at]), of(&|at| texts[at].len() as i64)]
    };
    let in_order = [0, 1, 2, 3, 4];

    let bytes = texts.concat();
    let mut ends = vec![0];
    for text in texts {
        ends.push(ends[ends.len() - 1] + text.len() as u32);
    }
    let starts: Vec<u32> = ends[..5].iter().copied().chain([99]).collect();
    ends.push(120);
    let packed = WcolColumn::Utf8 {
        column: 2,
        offsets: &ends,
        lengths: None,
        bytes: bytes.as_bytes(),
        present: &valued,
    };
    assert_eq!(lengths(packed), expected(in_order));
    let sizes: Vec<u32> = texts
        .iter()
        .map(|text| text.len() as u32)
        .chain([7])
        .collect();
    let lent = WcolColumn::Utf8 {
        column: 2,
        offsets: &starts,
        lengths: Some(&sizes),
        bytes: bytes.as_bytes(),
        present: &valued,
    };
    assert_eq!(lengths(lent), expected(in_order));

    let words = DictEntries::byte_arrays(&texts.map(str::as_bytes));
    let ids = [4, 3, 2, 1, 0, 0];
    let dictionary = WcolColumn::DictId {
        column: 2,
        ids: &ids,
        present: &valued,
        dictionary: DictRef::Shared(&words),
    };
    assert_eq!(lengths(dictionary), expected([4, 3, 2, 1, 0]));
}

/// A text's fingerprint is its hash's two halves, the same however the scan holds the text,
/// and NULL where the text is; the high half is read from the column that hashed it.
#[test]
fn a_fingerprint_is_its_texts_two_halves_in_any_layout() {
    let texts = ["apple", "", "\u{c4}pfel", "apple"];
    let valued = [1, 1, 1, 1, 0];
    let halves = |column: WcolColumn<'_>, selected: Option<&[u32]>| {
        let exprs = [
            computed(9, ColumnExpr::Fingerprint { text: 2 }),
            computed(10, ColumnExpr::FingerprintHigh { low: 9 }),
        ];
        let mut computing = Computing::open(&exprs, &[], |id| id == 2, limits(5)).unwrap();
        let columns = [column];
        let batch = WcolBatch {
            row_count: 5,
            dict_scope: 0,
            columns: &columns,
        };
        computing.fill(&batch, selected).unwrap();
        let lent = computing.with(&batch, |lent| {
            Ok([ints(&lent.columns[1]), ints(&lent.columns[2])])
        });
        lent.unwrap()
    };
    let of = |half: fn(u128) -> u64| {
        let values =
            texts.map(|text| Some(half(wcol_aggregate::fingerprint(text.as_bytes())) as i64));
        values.into_iter().chain([None]).collect::<Vec<_>>()
    };
    let expected = [of(|print| print as u64), of(|print| (print >> 64) as u64)];
    assert_eq!(expected[0][0], expected[0][3]);
    assert_ne!(expected[0][0], expected[0][1]);

    let bytes = texts.concat();
    let mut ends = vec![0];
    for text in texts {
        ends.push(ends[ends.len() - 1] + text.len() as u32);
    }
    let starts: Vec<u32> = ends[..4].iter().copied().chain([99]).collect();
    ends.push(120);
    let packed = WcolColumn::Utf8 {
        column: 2,
        offsets: &ends,
        lengths: None,
        bytes: bytes.as_bytes(),
        present: &valued,
    };
    assert_eq!(halves(packed, None), expected);
    // A row the selection drops is not hashed: its text may be long, and no group reads it.
    let kept = halves(packed, Some(&[0b0101]));
    let (first, third) = (expected[0][0], expected[0][2]);
    assert_eq!(kept[0][..4], [first, Some(0), third, Some(0)]);
    let sizes: Vec<u32> = (texts.iter().map(|text| text.len() as u32))
        .chain([7])
        .collect();
    let lent = WcolColumn::Utf8 {
        column: 2,
        offsets: &starts,
        lengths: Some(&sizes),
        bytes: bytes.as_bytes(),
        present: &valued,
    };
    assert_eq!(halves(lent, None), expected);
    let words = DictEntries::byte_arrays(&["\u{c4}pfel", "apple", ""].map(str::as_bytes));
    let ids = [1, 2, 0, 1, 77];
    let dictionary = WcolColumn::DictId {
        column: 2,
        ids: &ids,
        present: &valued,
        dictionary: DictRef::Shared(&words),
    };
    assert_eq!(halves(dictionary, None), expected);
    // The high half is only of a fingerprint column before it.
    let alone = [computed(10, ColumnExpr::FingerprintHigh { low: 2 })];
    assert!(Computing::open(&alone, &[], |id| id == 2, limits(5)).is_err());
}

/// A computed column's input is read, or computed before it, and its id is new.
#[test]
fn a_computed_column_reads_only_what_comes_before_it() {
    let later = [
        computed(
            5,
            ColumnExpr::Math {
                column: 6,
                f: MathFn::Floor,
            },
        ),
        computed(6, ColumnExpr::Constant(Value::Int(0))),
    ];
    assert!(Computing::open(&later, &[], |id| id == 0, limits(8)).is_err());
    let taken = [computed(0, ColumnExpr::Constant(Value::Int(0)))];
    assert!(Computing::open(&taken, &[], |id| id == 0, limits(8)).is_err());
    let row_id = [computed(5, ColumnExpr::RowId)];
    assert!(Computing::open(&row_id, &[], |id| id == 0, limits(8)).is_err());
}

#[test]
fn row_ids_go_on_through_a_row_group_from_its_first_row() {
    let first = RowPosition {
        source: 2,
        row_group: 7,
        row: 100,
    };
    let mut ids = [0; 3];
    row_ids(&mut ids, first).unwrap();
    let id = |row| row_id(RowPosition { row, ..first }).unwrap();
    assert_eq!(ids, [id(100), id(101), id(102)]);
    let last = RowPosition {
        row: crate::program::row_id::MAX_GROUP_ROWS - 1,
        ..first
    };
    assert!(
        row_ids(&mut ids, last).is_err(),
        "a row past a row group's ids"
    );
}

/// What an expression keeps of a dictionary it takes for no other's: one of another scope at
/// the same column number, one renumbered onto that number, or the first again, each of as many
/// entries, is computed as by an expression that has seen no other.
#[test]
fn an_expression_tells_dictionaries_of_one_column_number_apart() {
    let text = CatalogColumn {
        name: String::new(),
        kind: ColumnKind::Text,
        physical: PhysicalType::ByteArray,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    let catalog = [text];
    let one = Predicate::Compare {
        column: 0,
        op: CmpOp::Eq,
        value: Literal::Text("one".into()),
    };
    let case = ColumnExpr::Case {
        branches: vec![Branch {
            when: vec![one],
            then: 1,
        }],
        otherwise: Some(0),
        of: Type::Text,
    };
    let upper = ColumnExpr::MapText {
        text: 0,
        map: TextMap::Upper,
    };
    let exprs = [
        computed(1, upper),
        computed(2, ColumnExpr::ByteLength { text: 0 }),
        computed(3, ColumnExpr::CharLength { text: 0 }),
        computed(4, ColumnExpr::Fingerprint { text: 0 }),
        computed(5, case),
        computed(
            6,
            ColumnExpr::Cast {
                column: 0,
                to: CastTo::TryInt64,
            },
        ),
    ];
    let open = || Computing::open(&exprs, &catalog, |id| id == 0, limits(3)).unwrap();
    let rows = |computing: &mut Computing, batch: &WcolBatch<'_>| {
        computing.fill(batch, None).unwrap();
        let lent = computing.with(batch, |lent| {
            let [_, upper, bytes, length, print, case, number] = lent.columns else {
                panic!("{} columns", lent.columns.len());
            };
            Ok((
                [strings(upper), strings(case)],
                [ints(bytes), ints(length), ints(print), ints(number)],
            ))
        });
        lent.unwrap()
    };
    let mut kept = open();
    for (scope, column, words, upper) in [
        (1, 0, ["one", "3"], ["ONE", "3"]),
        (2, 0, ["3", "one"], ["3", "ONE"]),
        (3, 7, ["four", "z\u{e9}ro"], ["FOUR", "Z\u{c9}RO"]),
        (4, 7, ["one", "3"], ["ONE", "3"]),
        (1, 0, ["one", "3"], ["ONE", "3"]),
    ] {
        let dictionary = DictEntries::byte_arrays(&words);
        let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
            column,
            vec![1, 0, 1],
            vec![1, 1, 0],
            dictionary,
        )])
        .unwrap();
        batch.renumber(scope, |_| Some(0)).unwrap();
        let mut columns = Vec::new();
        let batch = batch.view_with(&mut columns);
        let got = rows(&mut kept, &batch);
        assert_eq!(got, rows(&mut open(), &batch), "scope {scope}");
        let expected = [Some(upper[1].to_string()), Some(upper[0].to_string()), None];
        assert_eq!(got.0[0], expected, "scope {scope}");
        let number = |word: &str| word.parse().ok();
        let numbers = [number(words[1]), number(words[0]), None];
        assert_eq!(got.1[3], numbers, "scope {scope}");
    }
}

/// Each filter's stage holds what it tests, and what that reads, that no stage before it does; the
/// last holds the rest. A row the filter drops fails no column of a later stage.
#[test]
fn a_column_is_computed_after_the_filters_that_do_not_test_it() {
    let constant = |id, value| computed(id, ColumnExpr::Constant(Value::Int(value)));
    let exprs = [
        constant(9, 1),
        computed(10, arith(ArithOp::Sub, 0, 9)),
        constant(11, 2),
        computed(12, arith(ArithOp::Mul, 1, 11)),
        computed(13, arith(ArithOp::Add, 12, 9)),
    ];
    let tests = |column| {
        [Predicate::Compare {
            column,
            op: wcol_predicate::CmpOp::Eq,
            value: wcol_predicate::Literal::Int(4),
        }]
    };
    let ids = |filters: &[&[Predicate]]| {
        let (columns, ends) = staged(&exprs, filters);
        (columns.iter().map(|c| c.id).collect::<Vec<_>>(), ends)
    };
    assert_eq!(ids(&[&[]]), (vec![9, 10, 11, 12, 13], vec![0, 5]));
    let (first, second) = (tests(12), tests(13));
    let both = (vec![11, 12, 9, 13, 10], vec![2, 4, 5]);
    assert_eq!(ids(&[&first, &second]), both);

    let words = DictEntries::byte_arrays(&[&b"a"[..]]);
    // Column 10 overflows on row 0, which column 12 says to drop.
    let columns = columns(&[i32::MIN, 5], &[1, 2], &[0; 2], &[1; 2], &words);
    let batch = WcolBatch {
        row_count: 2,
        dict_scope: 0,
        columns: &columns,
    };
    let mut computing = Computing::staged(&exprs, &[&first], &[], |id| id < 3, limits(2)).unwrap();
    assert!(computing.again(&batch).is_err(), "none is filled");
    let tested = computing.fill_stage(0, &batch, None).unwrap();
    let tested = tested.with(|lent| Ok(ints(&lent.columns[4])));
    assert_eq!(tested.unwrap(), [Some(2), Some(4)]);
    assert!(computing.again(&batch).is_err(), "the last stage is not");
    assert!(computing.fill_stage(1, &batch, None).is_err());
    assert!(computing.again(&batch).is_err(), "it failed");
    let rest = computing.fill_last(&batch, Some(&[0b10])).unwrap();
    let rest = rest.with(|lent| Ok(ints(&lent.columns[6])));
    assert_eq!(rest.unwrap()[1], Some(4));
    let again = computing.with(&batch, |lent| Ok(ints(&lent.columns[6])));
    assert_eq!(again.unwrap()[1], Some(4));
    let one = WcolBatch {
        row_count: 1,
        ..batch
    };
    assert!(computing.again(&one).is_err(), "another batch's rows");
}
