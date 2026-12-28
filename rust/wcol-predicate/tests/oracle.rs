//! Independent batch-oracle tests for every compiled predicate variant.
//! These do not share a decoder with a fused path.

use std::sync::Arc;

use wcol_data::catalog::PhysicalType;
use wcol_data::error::ErrorClass;
use wcol_data::float_key::float_key;
use wcol_data::mask::{count, for_each_set, full_mask, is_set};
use wcol_data::{
    DictEntries, DictRef, FloatValues, IntValues, OwnedColumn, OwnedWcolBatch, WcolBatch,
    WcolColumn,
};
use wcol_predicate::float::FloatPred;
use wcol_predicate::integer::{retain_ints, IntPred};
use wcol_predicate::mask::{retain, retain_range};
use wcol_predicate::text::TextPred;
use wcol_predicate::{compile, CompiledPredicate, Conjunction, Filter, List};
use wcol_predicate::{CmpOp, Literal, Predicate};

/// AND `filters` onto `mask` over `column`, catalog column 0.
fn apply(filters: &[wcol_predicate::Filter], column: WcolColumn<'_>, mask: &mut [u32]) {
    let present = match column {
        WcolColumn::I64 { present, .. }
        | WcolColumn::F64 { present, .. }
        | WcolColumn::DictId { present, .. }
        | WcolColumn::Utf8 { present, .. } => present,
    };
    let columns = [column];
    let batch = WcolBatch::new(present.len(), 0, &columns).unwrap();
    let mut filters = Conjunction::new(filters.to_vec());
    filters.retain(&batch, mask).unwrap();
}

fn selected(mask: &[u32]) -> Vec<usize> {
    let mut rows = Vec::new();
    for_each_set(mask, |row| rows.push(row));
    rows
}

/// The rows of `values` that pass `spec`. A narrower column holding the same values, INT32 or
/// booleans where they fit, passes the same rows.
fn eval_int(spec: Predicate, values: &[i64]) -> Vec<usize> {
    let wide = eval_int_at(spec.clone(), IntValues::I64(values));
    let narrow: Result<Vec<i32>, _> = values.iter().map(|&v| i32::try_from(v)).collect();
    if let Ok(narrow) = narrow {
        assert_eq!(eval_int_at(spec.clone(), IntValues::I32(&narrow)), wide);
    }
    let bools: Result<Vec<u8>, _> = values.iter().map(|&v| u8::try_from(v)).collect();
    if let Some(bools) = bools.ok().filter(|b| b.iter().all(|&b| b <= 1)) {
        assert_eq!(eval_int_at(spec, IntValues::Bools(&bools)), wide);
    }
    wide
}

fn eval_int_at(spec: Predicate, values: IntValues<'_>) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let filters = compile(&[spec], &[PhysicalType::Int64]).expect("compiles");
    let view = WcolColumn::I64 {
        column: 0,
        values,
        present: &present,
    };
    let mut mask = full_mask(values.len());
    apply(&filters, view, &mut mask);
    selected(&mask)
}

/// The rows of `values` that pass `spec`; FLOAT values that hold them exactly pass the same.
fn eval_float(spec: Predicate, values: &[f64]) -> Vec<usize> {
    let wide = eval_float_at(spec.clone(), FloatValues::F64(values));
    let narrow: Vec<f32> = values.iter().map(|&v| v as f32).collect();
    let exact = values.iter().zip(&narrow);
    if exact
        .into_iter()
        .all(|(&v, &n)| f64::from(n).total_cmp(&v).is_eq())
    {
        assert_eq!(eval_float_at(spec, FloatValues::F32(&narrow)), wide);
    }
    wide
}

fn eval_float_at(spec: Predicate, values: FloatValues<'_>) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let filters = compile(&[spec], &[PhysicalType::Double]).expect("compiles");
    let view = WcolColumn::F64 {
        column: 0,
        values,
        present: &present,
    };
    let mut mask = full_mask(values.len());
    apply(&filters, view, &mut mask);
    selected(&mask)
}

fn eval_text(spec: Predicate, values: &[&str]) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for v in values {
        bytes.extend_from_slice(v.as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let filters = compile(&[spec], &[PhysicalType::ByteArray]).expect("compiles");
    let view = WcolColumn::Utf8 {
        column: 0,
        lengths: None,
        offsets: &offsets,
        bytes: &bytes,
        present: &present,
    };
    let mut mask = full_mask(values.len());
    apply(&filters, view, &mut mask);
    selected(&mask)
}

#[test]
fn every_int_compare_and_in_shape() {
    let values: Vec<i64> = (0..16).collect();
    let spec = |op, v| Predicate::Compare {
        column: 0,
        op,
        value: Literal::Int(v),
    };
    assert_eq!(eval_int(spec(CmpOp::Eq, 3), &values), vec![3]);
    assert_eq!(
        eval_int(spec(CmpOp::NotEq, 0), &values),
        (1..16).collect::<Vec<_>>()
    );
    assert_eq!(eval_int(spec(CmpOp::Lt, 3), &values), vec![0, 1, 2]);
    assert_eq!(eval_int(spec(CmpOp::LtEq, 3), &values), vec![0, 1, 2, 3]);
    assert_eq!(eval_int(spec(CmpOp::Gt, 13), &values), vec![14, 15]);
    assert_eq!(eval_int(spec(CmpOp::GtEq, 14), &values), vec![14, 15]);

    let small = Predicate::In {
        column: 0,
        values: vec![Literal::Int(1), Literal::Int(4)],
        negated: false,
    };
    assert_eq!(eval_int(small, &values), vec![1, 4]);

    let many: Vec<Literal> = (0..12).map(Literal::Int).collect();
    let set = Predicate::In {
        column: 0,
        values: many,
        negated: false,
    };
    assert_eq!(eval_int(set, &values), (0..12).collect::<Vec<_>>());

    let empty = Predicate::In {
        column: 0,
        values: vec![],
        negated: false,
    };
    assert!(eval_int(empty, &values).is_empty());
}

#[test]
fn int_nulls_are_dropped() {
    let values = [1i64, 2, 3];
    let present = [1u8, 0, 1];
    let spec = Predicate::Compare {
        column: 0,
        op: CmpOp::Gt,
        value: Literal::Int(0),
    };
    let filters = compile(&[spec], &[PhysicalType::Int64]).unwrap();
    let view = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &present,
    };
    let mut mask = full_mask(3);
    apply(&filters, view, &mut mask);
    assert_eq!(selected(&mask), vec![0, 2]);
}

#[test]
fn every_float_compare_and_in_shape() {
    let values = [f64::NEG_INFINITY, -1.0, 0.0, 1.0, f64::INFINITY];
    let spec = |op, v| Predicate::Compare {
        column: 0,
        op,
        value: Literal::float(v),
    };
    assert_eq!(eval_float(spec(CmpOp::Eq, 0.0), &values), vec![2]);
    assert_eq!(eval_float(spec(CmpOp::Gt, 0.0), &values), vec![3, 4]);
    assert_eq!(eval_float(spec(CmpOp::Lt, 0.0), &values), vec![0, 1]);
    let inn = Predicate::In {
        column: 0,
        values: vec![Literal::float(-1.0), Literal::float(1.0)],
        negated: false,
    };
    assert_eq!(eval_float(inn, &values), vec![1, 3]);
}

#[test]
fn every_text_compare_in_and_like_shape() {
    let values: &[&str] = &["", "aa", "ab", "ba", "abc", "zzz"];
    let spec = |op, t: &str| Predicate::Compare {
        column: 0,
        op,
        value: Literal::Text(t.into()),
    };
    assert_eq!(eval_text(spec(CmpOp::Eq, "ab"), values), vec![2]);
    assert_eq!(eval_text(spec(CmpOp::Eq, ""), values), vec![0]);
    assert_eq!(
        eval_text(spec(CmpOp::NotEq, ""), values),
        vec![1, 2, 3, 4, 5]
    );

    let listed = |texts: &[&str], negated| Predicate::In {
        column: 0,
        values: (texts.iter())
            .map(|text| Literal::Text(text.to_string()))
            .collect(),
        negated,
    };
    assert_eq!(eval_text(listed(&["aa", "abc"], false), values), vec![1, 4]);
    assert_eq!(
        eval_text(listed(&["aa", "abc"], true), values),
        vec![0, 2, 3, 5]
    );
    // Over eight texts are hashed.
    let many = ["aa", "abc", "", "c", "d", "e", "f", "g", "h", "i"];
    assert_eq!(eval_text(listed(&many, false), values), vec![0, 1, 4]);
    assert_eq!(eval_text(listed(&many, true), values), vec![2, 3, 5]);

    let like = |pattern: &str| Predicate::Like {
        column: 0,
        pattern: pattern.into(),
        negated: false,
    };
    assert_eq!(eval_text(like("%"), values), (0..6).collect::<Vec<_>>());
    assert_eq!(eval_text(like("ab"), values), vec![2]);
    assert_eq!(eval_text(like("a%"), values), vec![1, 2, 4]);
    assert_eq!(eval_text(like("%c"), values), vec![4]);
    assert_eq!(eval_text(like("%b%"), values), vec![2, 3, 4]);
    assert_eq!(eval_text(like("a_c"), values), vec![4]);
}

/// A number is no text column's value: such a comparison does not compile, rather than match
/// nothing (or, for `<>`, every row), where DuckDB would cast the text to a number.
#[test]
fn a_number_against_a_text_column_does_not_compile() {
    let compare = |op, value| Predicate::Compare {
        column: 0,
        op,
        value,
    };
    let ops = [
        CmpOp::Eq,
        CmpOp::NotEq,
        CmpOp::Lt,
        CmpOp::LtEq,
        CmpOp::Gt,
        CmpOp::GtEq,
    ];
    for op in ops {
        for value in [Literal::Int(5), Literal::float(5.5)] {
            let spec = compare(op, value);
            assert!(
                compile(std::slice::from_ref(&spec), &[PhysicalType::ByteArray]).is_none(),
                "{spec:?}"
            );
        }
    }
    for negated in [false, true] {
        for values in [
            vec![Literal::Int(5), Literal::Int(7)],
            vec![Literal::Text("5".into()), Literal::Int(5)],
        ] {
            let spec = Predicate::In {
                column: 0,
                values,
                negated,
            };
            assert!(
                compile(std::slice::from_ref(&spec), &[PhysicalType::ByteArray]).is_none(),
                "{spec:?}"
            );
        }
    }
}

#[test]
fn compiled_int_pred_variants_cover_the_enum() {
    use wcol_predicate::integer::{compile_compare, compile_in};
    let compare = |op| compile_compare(op, &Literal::Int(1)).unwrap();
    assert!(matches!(
        compare(CmpOp::Eq),
        IntPred::Range { lo: 1, hi: 1 }
    ));
    assert!(matches!(compare(CmpOp::NotEq), IntPred::NotEq(1)));
    let one = [Literal::Int(1)];
    let of = |values: &[Literal], negated| compile_in(values, negated).unwrap();
    assert!(matches!(of(&[], false), IntPred::Never));
    assert!(matches!(
        of(&one, false),
        IntPred::In { negated: false, .. }
    ));
    assert!(matches!(of(&one, true), IntPred::In { negated: true, .. }));
}

#[test]
fn compiled_float_pred_variants_cover_the_enum() {
    use wcol_predicate::float::{compile_compare, compile_in};
    let one = Literal::float(1.0);
    let compare = |op| compile_compare(op, &one).unwrap();
    assert!(matches!(compare(CmpOp::Eq), FloatPred::Range { .. }));
    assert!(matches!(compare(CmpOp::NotEq), FloatPred::NotEq(_)));
    let one = [one.clone()];
    let of = |values: &[Literal], negated| compile_in(values, negated).unwrap();
    assert!(matches!(of(&[], false), FloatPred::Never));
    assert!(matches!(
        of(&one, false),
        FloatPred::In { negated: false, .. }
    ));
    assert!(matches!(
        of(&one, true),
        FloatPred::In { negated: true, .. }
    ));
}

/// A text compares with a number only where it names a float and the column holds floats: no
/// other filter of one compiles, so its caller refuses it rather than keep every row, or none.
#[test]
fn a_text_that_names_no_number_of_the_column_does_not_compile() {
    use PhysicalType::*;
    let text = |text: &str| Literal::Text(text.into());
    let compiles = |physical, value: Literal| {
        let ops = [CmpOp::Eq, CmpOp::NotEq, CmpOp::Lt, CmpOp::GtEq];
        let compares = ops.map(|op| Predicate::Compare {
            column: 0,
            op,
            value: value.clone(),
        });
        let lists = [false, true].map(|negated| Predicate::In {
            column: 0,
            values: vec![Literal::Int(1), value.clone()],
            negated,
        });
        let compiled = (compares.iter().chain(&lists))
            .map(|spec| compile([spec], &[physical]).is_some())
            .collect::<Vec<_>>();
        assert!(compiled.iter().all(|&one| one == compiled[0]), "{value:?}");
        compiled[0]
    };
    for physical in [Boolean, Int32, Int64, Int96] {
        assert!(compiles(physical, Literal::Int(5)), "{physical:?}");
        for value in ["inf", "nan", "5", "x"] {
            assert!(!compiles(physical, text(value)), "{physical:?} {value}");
        }
    }
    for physical in [Float, Double] {
        for (value, names) in [
            ("inf", true),
            ("-Infinity", true),
            ("nan", true),
            ("5", false),
        ] {
            assert_eq!(
                compiles(physical, text(value)),
                names,
                "{physical:?} {value}"
            );
        }
    }
}

/// Every float comparison with every edge of DuckDB's order keeps the rows whose keys compare so:
/// -0.0 as 0.0, a NaN as equal to any other and above all else, whichever side it is on. In row
/// counts either side of a word's 32, all rows tested 32 at a time and few of them one by one.
#[test]
fn float_comparisons_keep_the_order_of_their_keys() {
    let around = |v: f64| [v.next_down(), v, v.next_up()];
    let mut edges = vec![f64::NAN, f64::from_bits(0xfff0_0000_0000_0001), -0.0];
    let numbers = [
        0.0,
        1.5,
        f64::MAX,
        f64::INFINITY,
        -1.5,
        f64::MIN,
        f64::NEG_INFINITY,
    ];
    edges.extend(numbers.into_iter().flat_map(around));
    let holds = |a: u64, op, b: u64| match op {
        CmpOp::Eq => a == b,
        CmpOp::NotEq => a != b,
        CmpOp::Lt => a < b,
        CmpOp::LtEq => a <= b,
        CmpOp::Gt => a > b,
        CmpOp::GtEq => a >= b,
    };
    let ops = [
        CmpOp::Eq,
        CmpOp::NotEq,
        CmpOp::Lt,
        CmpOp::LtEq,
        CmpOp::Gt,
        CmpOp::GtEq,
    ];
    for rows in [31, 32, 33, 63, 64, 65, 97] {
        let values: Vec<f64> = edges.iter().copied().cycle().take(rows).collect();
        let present: Vec<u8> = (0..rows).map(|row| u8::from(row % 7 != 3)).collect();
        let every = full_mask(rows);
        let mut few = every.clone();
        retain(&mut few, |row| row % 5 == 0);
        for (&literal, op) in edges.iter().flat_map(|v| ops.map(|op| (v, op))) {
            let spec = Predicate::Compare {
                column: 0,
                op,
                value: Literal::float(literal),
            };
            let filters = compile(&[spec], &[PhysicalType::Double]).unwrap();
            for mask in [&every, &few] {
                let column = WcolColumn::F64 {
                    column: 0,
                    values: FloatValues::F64(&values),
                    present: &present,
                };
                let mut kept = mask.clone();
                apply(&filters, column, &mut kept);
                let passes = |&row: &usize| {
                    present[row] != 0 && holds(float_key(values[row]), op, float_key(literal))
                };
                let expected: Vec<usize> = selected(mask).into_iter().filter(passes).collect();
                assert_eq!(selected(&kept), expected, "{op:?} {literal} in {rows} rows");
            }
        }
    }
}

#[test]
fn compiled_text_pred_variants_cover_the_enum() {
    use wcol_predicate::text::{compile_like, compile_text_compare, compile_text_in, TextList};
    assert!(matches!(
        compile_text_compare(CmpOp::Eq, "x").unwrap(),
        TextPred::Eq(_)
    ));
    assert!(matches!(
        compile_text_compare(CmpOp::NotEq, "x").unwrap(),
        TextPred::Ne(_)
    ));
    assert!(matches!(
        compile_text_compare(CmpOp::Eq, "").unwrap(),
        TextPred::Eq(_)
    ));
    assert!(matches!(compile_text_in(&[], false), TextPred::Never));
    let small = |values: &[&str], not: bool| {
        matches!(
            compile_text_in(values, not),
            TextPred::In { list: TextList::Small(_), negated } if negated == not
        )
    };
    assert!(small(&["a"], false) && small(&["a"], true) && small(&[], true));
    let many: Vec<&str> = (0..12).map(|_| "x").collect();
    // After dedup this is one value.
    assert!(small(&many, false));
    let distinct: Vec<String> = (0..12).map(|i| format!("v{i}")).collect();
    let refs: Vec<&str> = distinct.iter().map(|s| s.as_str()).collect();
    assert!(matches!(
        compile_text_in(&refs, true),
        TextPred::In {
            list: TextList::Set(_),
            negated: true
        }
    ));
    assert!(matches!(compile_like("%", false), TextPred::Like { .. }));
}

#[test]
fn conjunction_uses_keep_row_null_semantics() {
    let values = [10i64, 20, 30];
    let present = [1u8, 0, 1];
    let specs = [
        Predicate::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(0),
        },
        Predicate::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: Literal::Int(25),
        },
    ];
    let filters = compile(&specs, &[PhysicalType::Int64]).unwrap();
    let view = WcolColumn::I64 {
        column: 0,
        values: IntValues::I64(&values),
        present: &present,
    };
    let mut mask = full_mask(3);
    apply(&filters, view, &mut mask);
    assert_eq!(selected(&mask), vec![0]);
    assert_eq!(count(&mask), 1);
}

#[test]
fn same_column_integer_ranges_merge() {
    let specs = [
        Predicate::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(20),
        },
        Predicate::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: Literal::Int(60),
        },
    ];
    let filters = compile(&specs, &[PhysicalType::Int64]).unwrap();
    assert_eq!(filters.len(), 1);
    match &filters[0].pred {
        wcol_predicate::CompiledPredicate::Int(IntPred::Range { lo: 21, hi: 59 }) => {}
        other => panic!("{other:?}"),
    }
}

#[test]
fn integer_in_accepts_exact_i64_near_max() {
    let near_max = 9_223_372_036_854_773_760.0;
    let spec = Predicate::In {
        column: 0,
        values: vec![Literal::float(near_max)],
        negated: false,
    };
    let values = [near_max as i64, 0];
    assert_eq!(eval_int(spec, &values), vec![0]);
}

#[test]
fn numeric_dictionary_skips_null_ids() {
    let spec = Predicate::Compare {
        column: 0,
        op: CmpOp::Eq,
        value: Literal::Int(7),
    };
    let filters = compile(&[spec], &[PhysicalType::Int64]).unwrap();
    let dictionary = DictEntries::int64(&[7, 8]);
    let ids = [0u32, 99, 1];
    let present = [1u8, 0, 1];
    let view = WcolColumn::DictId {
        column: 0,
        ids: &ids,
        present: &present,
        dictionary: DictRef::Shared(&dictionary),
    };
    let mut mask = full_mask(3);
    apply(&filters, view, &mut mask);
    assert_eq!(selected(&mask), vec![0]);
}

/// IS NULL keeps the rows the presence vector marks NULL and IS NOT NULL the others, whatever
/// the column holds, and the rows an earlier predicate cleared stay cleared.
#[test]
fn is_null_keeps_the_rows_marked_null_and_is_not_null_the_rest() {
    let present = [1u8, 0, 1, 0, 0];
    let (ints, floats, ids) = (
        [5i64, 0, 7, 0, 0],
        [0.5f64, 0.0, f64::NAN, 0.0, 0.0],
        [1u32, 0, 0, 0, 0],
    );
    let (offsets, bytes) = ([0u32, 1, 1, 3, 3, 3], b"abc");
    let dictionary = DictEntries::int64(&[7, 8]);
    let columns = [
        (
            PhysicalType::Int64,
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&ints),
                present: &present,
            },
        ),
        (
            PhysicalType::Double,
            WcolColumn::F64 {
                column: 0,
                values: FloatValues::F64(&floats),
                present: &present,
            },
        ),
        (
            PhysicalType::Int64,
            WcolColumn::DictId {
                column: 0,
                ids: &ids,
                present: &present,
                dictionary: DictRef::Shared(&dictionary),
            },
        ),
        (
            PhysicalType::ByteArray,
            WcolColumn::Utf8 {
                column: 0,
                offsets: &offsets,
                lengths: None,
                bytes,
                present: &present,
            },
        ),
    ];
    for (meta, column) in columns {
        for (negated, kept) in [(false, vec![1, 3]), (true, vec![2])] {
            let spec = Predicate::IsNull { column: 0, negated };
            let filters = compile(&[spec], &[meta]).unwrap();
            let mut mask = full_mask(present.len());
            mask[0] &= !(1 << 0 | 1 << 4);
            apply(&filters, column, &mut mask);
            assert_eq!(selected(&mask), kept, "{column:?} negated: {negated}");
        }
    }
}

/// A filter keeps its dictionary's tests between batches, and takes no other for it: one of
/// another scope at the same column number, one renumbered onto that number, or the first again,
/// each of as many entries.
#[test]
fn a_filter_tells_dictionaries_of_one_column_number_apart() {
    let of = |values: [i64; 2]| {
        [
            (PhysicalType::Int64, DictEntries::int64(&values)),
            (
                PhysicalType::Double,
                DictEntries::double(&values.map(|v| v as f64)),
            ),
            (
                PhysicalType::ByteArray,
                DictEntries::byte_arrays(&values.map(|v| v.to_string())),
            ),
        ]
    };
    let equal = |value| Predicate::Compare {
        column: 0,
        op: CmpOp::Eq,
        value,
    };
    let like = Predicate::Like {
        column: 0,
        pattern: "%7%".into(),
        negated: false,
    };
    let specs = [equal(Literal::Int(7)), equal(Literal::float(7.0)), like];
    let batches = [
        (1, 0, [7, 8], [0, 2]),
        (2, 0, [8, 7], [1, 3]),
        (3, 5, [7, 9], [0, 2]),
        (4, 5, [9, 7], [1, 3]),
        (1, 0, [7, 8], [0, 2]),
    ];
    for (kind, spec) in specs.into_iter().enumerate() {
        let filters = compile(&[spec], &[of([0, 0])[kind].0]).unwrap();
        let mut filters = Conjunction::new(filters);
        for (scope, column, values, kept) in batches {
            let (_, dictionary) = of(values)[kind].clone();
            let mut batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::dict_id(
                column,
                vec![0, 1, 0, 1],
                vec![1; 4],
                dictionary,
            )])
            .unwrap();
            batch.renumber(scope, |_| Some(0)).unwrap();
            let mut mask = full_mask(4);
            let mut columns = Vec::new();
            let view = batch.view_with(&mut columns);
            filters.retain(&view, &mut mask).unwrap();
            assert_eq!(selected(&mask), kept, "kind {kind}, scope {scope}");
        }
    }
}

/// Tests run from the cheapest: a number's, a whole text's, then a LIKE's.
#[test]
fn a_like_is_compiled_last() {
    let compare = |column, op, value| Predicate::Compare { column, op, value };
    let specs = [
        Predicate::Like {
            column: 1,
            pattern: "%a%".into(),
            negated: false,
        },
        compare(1, CmpOp::NotEq, Literal::Text(String::new())),
        compare(0, CmpOp::Gt, Literal::Int(1)),
    ];
    let compiled = compile(&specs, &[PhysicalType::Int64, PhysicalType::ByteArray]).unwrap();
    let preds: Vec<&CompiledPredicate> = compiled.iter().map(|filter| &filter.pred).collect();
    assert!(matches!(
        preds[..],
        [
            CompiledPredicate::Int(_),
            CompiledPredicate::Text(TextPred::Ne(_)),
            CompiledPredicate::Text(TextPred::Like { .. }),
        ]
    ));
}

/// A batch whose column is not of the type its filter was compiled for breaks an invariant, plain
/// or as dictionary ids, whichever the types.
#[test]
fn a_column_of_another_type_than_the_catalogs_is_a_bug() {
    let equal = |value| Predicate::Compare {
        column: 0,
        op: CmpOp::Eq,
        value,
    };
    let filters = [
        (equal(Literal::Int(7)), PhysicalType::Int64),
        (equal(Literal::float(7.0)), PhysicalType::Double),
        (equal(Literal::Text("7".into())), PhysicalType::ByteArray),
    ];
    let dictionary = |entries| OwnedColumn::dict_id(0, vec![0], vec![1], entries);
    let columns = [
        vec![
            OwnedColumn::i64(0, vec![7], vec![1]),
            dictionary(DictEntries::int64(&[7])),
        ],
        vec![
            OwnedColumn::f64(0, vec![7.0], vec![1]),
            dictionary(DictEntries::double(&[7.0])),
        ],
        vec![
            OwnedColumn::utf8(0, vec![0, 1], b"7".to_vec(), vec![1]),
            dictionary(DictEntries::byte_arrays(&["7"])),
        ],
    ];
    for (of_filter, (spec, meta)) in filters.into_iter().enumerate() {
        let mut filter = Conjunction::new(compile(&[spec], &[meta]).unwrap());
        for (of_column, column) in columns.iter().enumerate() {
            for column in column {
                let batch = OwnedWcolBatch::of_columns(vec![column.clone()]).unwrap();
                let mut views = Vec::new();
                let mut mask = full_mask(1);
                let result = filter.retain(&batch.view_with(&mut views), &mut mask);
                match of_filter == of_column {
                    true => assert_eq!((result, mask), (Ok(()), vec![1])),
                    false => assert_eq!(result.unwrap_err().class(), ErrorClass::Bug),
                }
            }
        }
    }
}

/// Masks of `rows` rows with about none, few, a quarter and all of them selected, on both sides
/// of the edge between testing the selected rows and testing 32 at a time.
fn masks(rows: usize) -> Vec<Vec<u32>> {
    let keeping = |keep: &dyn Fn(usize) -> bool| {
        let mut mask = full_mask(rows);
        retain(&mut mask, keep);
        mask
    };
    let edge = rows / 4;
    vec![
        keeping(&|_| false),
        keeping(&|row| row % 16 == 5),
        keeping(&|row| row < edge.saturating_sub(1)),
        keeping(&|row| row < edge),
        keeping(&|row| row >= rows - edge),
        keeping(&|row| row % 3 != 0),
        full_mask(rows),
    ]
}

/// However many rows are selected, a predicate keeps those that pass it one by one: at every
/// width, on dictionary ids, with NULLs, with rows that do not fill the last word, and from a row
/// inside a word, as the scanner's pages start.
#[test]
fn a_predicate_keeps_the_same_rows_however_many_are_selected() {
    let range = |lo, hi| IntPred::Range { lo, hi };
    let preds = [
        range(1, 1),
        range(-3, 4),
        range(i64::MIN, 0),
        range(1, i64::MAX),
        IntPred::NotEq(1),
        IntPred::AnyValid,
        IntPred::Never,
        IntPred::In {
            list: List::of([0, 4]),
            negated: true,
        },
    ];
    let filters = preds.map(|pred| {
        let pred = CompiledPredicate::Int(pred);
        [Filter { column: 0, pred }]
    });
    let entries = (-5i64..8).flat_map(i64::to_le_bytes).collect();
    let entries = DictEntries::Int64(Arc::new(entries));
    for rows in [1, 31, 32, 33, 100, 257] {
        let small: Vec<i32> = (0..rows as i32).map(|row| row * 7 % 13 - 5).collect();
        let wide: Vec<i64> = small.iter().map(|&v| i64::from(v)).collect();
        let bools: Vec<u8> = (0..rows).map(|row| u8::from(row % 5 < 2)).collect();
        let present: Vec<u8> = (0..rows).map(|row| u8::from(row % 7 != 3)).collect();
        // A NULL row's id is past the entries.
        let ids: Vec<u32> = (wide.iter().zip(&present))
            .map(|(&v, &n)| if n == 0 { 99 } else { (v + 5) as u32 })
            .collect();
        let columns = [
            IntValues::I64(&wide),
            IntValues::I32(&small),
            IntValues::Bools(&bools),
        ];
        for (filter, mask) in
            (filters.iter()).flat_map(|f| masks(rows).into_iter().map(move |m| (f, m)))
        {
            let CompiledPredicate::Int(pred) = &filter[0].pred else {
                unreachable!("every one is of integers")
            };
            let kept_of = |values: IntValues<'_>| -> Vec<usize> {
                let passes = |&row: &usize| present[row] != 0 && pred.test(values.get(row));
                selected(&mask).into_iter().filter(passes).collect()
            };
            for values in columns {
                let mut kept = mask.clone();
                let present = &present[..];
                let column = WcolColumn::I64 {
                    column: 0,
                    values,
                    present,
                };
                apply(filter, column, &mut kept);
                assert_eq!(selected(&kept), kept_of(values), "{pred:?} on {values:?}");

                let start = 13;
                let mut kept = full_mask(start + rows);
                retain_range(&mut kept, start, start + rows, |r| is_set(&mask, r - start));
                retain_ints(&mut kept, start, values, present, pred);
                let expected = (0..start).chain(kept_of(values).into_iter().map(|r| start + r));
                assert!(
                    selected(&kept).into_iter().eq(expected),
                    "{pred:?} from {start}"
                );
            }
            let mut kept = mask.clone();
            let column = WcolColumn::DictId {
                column: 0,
                ids: &ids,
                present: &present,
                dictionary: DictRef::Shared(&entries),
            };
            apply(filter, column, &mut kept);
            assert_eq!(selected(&kept), kept_of(columns[0]), "{pred:?} on ids");
        }
    }
}
