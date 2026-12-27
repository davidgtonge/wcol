//! Fusion's pieces against known values: the kernel each page gets, and the predicates' kernels.

use wcol_data::catalog::{ColumnKind, PhysicalType};
use wcol_data::mask::for_each_set;
use wcol_data::IntValues;
use wcol_parquet::encoding::{Encoding, Physical};
use wcol_parquet::predicate;
use wcol_parquet::selection::Selection;
use wcol_parquet::{ColumnPlan, ColumnPreds, ColumnRole, IntTest, PageKernel};
use wcol_predicate::integer::IntPred;
use wcol_predicate::{CmpOp, ColumnMeta, CompiledPredicate, Literal, Predicate, TextPred};

/// The plan of a column of `physical` type, kept or not, filtered by `specs`.
fn plan(physical: PhysicalType, materialize: bool, specs: &[Predicate]) -> ColumnPlan {
    let meta = ColumnMeta {
        kind: match physical.is_bytes() {
            true => ColumnKind::Text,
            false => ColumnKind::Number,
        },
        physical,
    };
    let compiled = wcol_predicate::compile(specs, &[meta]).expect("compiles");
    let preds = ColumnPreds::of(compiled.into_iter().map(|filter| filter.pred));
    ColumnPlan {
        materialize,
        preds: preds.expect("of the column's type"),
    }
}

fn int(op: CmpOp, value: i64) -> Predicate {
    Predicate::Compare {
        column: 0,
        op,
        value: Literal::Int(value),
    }
}

/// The rows a mask keeps.
fn kept(mask: &Selection) -> Vec<usize> {
    let mut rows = Vec::new();
    for_each_set(&mask.words, |row| rows.push(row));
    rows
}

/// A PLAIN page of a column only filtered is tested where it lies, its predicates one range. One
/// they do not make is read into values and evaluated there, never fused in part, and so is a
/// column that keeps its values.
#[test]
fn a_range_on_a_plain_page_is_fused_when_no_values_are_kept() {
    let (min, max) = (i64::from(i32::MIN), i64::from(i32::MAX));
    let cases = [
        (vec![int(CmpOp::Eq, 7)], Some((7, 7))),
        (vec![int(CmpOp::GtEq, 7), int(CmpOp::LtEq, 7)], Some((7, 7))),
        (vec![int(CmpOp::Gt, 5), int(CmpOp::Lt, 10)], Some((6, 9))),
        (vec![int(CmpOp::Gt, 7)], Some((8, i64::MAX))),
        (vec![int(CmpOp::Lt, 10)], Some((i64::MIN, 9))),
        (vec![int(CmpOp::LtEq, 10)], Some((i64::MIN, 10))),
        (vec![int(CmpOp::NotEq, 8)], None),
        (vec![int(CmpOp::Gt, 5), int(CmpOp::NotEq, 8)], None),
    ];
    for (specs, range) in cases {
        let select = |physical: Physical, materialize| {
            let plan = plan(physical.into(), materialize, &specs);
            PageKernel::select(physical, Encoding::Plain, &plan)
        };
        let int64 = range.map(|(lo, hi)| PageKernel::PlainInt64 { lo, hi });
        let int32 = range.map(|(lo, hi)| PageKernel::PlainInt32 {
            lo: lo.max(min) as i32,
            hi: hi.min(max) as i32,
        });
        for (physical, fused) in [(Physical::Int32, int32), (Physical::Int64, int64)] {
            let fused = fused.unwrap_or(PageKernel::Materialize);
            assert_eq!(select(physical, false), fused, "{specs:?}");
            assert_eq!(select(physical, true), PageKernel::Materialize);
        }
    }
}

/// Every integer predicate on values read from a page keeps the rows it passes, from any row of
/// the mask, at either width, NULLs aside.
#[test]
fn every_int_predicate_on_values_read_keeps_the_rows_it_passes() {
    let narrow: Vec<i32> = (-60..60).chain([i32::MIN, i32::MAX]).collect();
    let wide: Vec<i64> = narrow.iter().map(|&v| i64::from(v)).collect();
    let present: Vec<u8> = (0..narrow.len()).map(|r| u8::from(r % 7 != 3)).collect();
    let range = |lo, hi| IntPred::Range { lo, hi };
    let preds = [
        range(10, 10),
        range(-5, 40),
        range(i64::MIN, 3),
        range(3, i64::MAX),
        range(i64::from(i32::MAX), i64::from(i32::MAX)),
        IntPred::NotEq(0),
        IntPred::AnyValid,
        IntPred::Never,
        IntPred::InSmall(vec![2, 5]),
    ];
    for (pred, negated) in preds.iter().flat_map(|p| [(p, false), (p, true)]) {
        for start in [0, 5, 32, 45] {
            let passes = |r: usize| present[r] != 0 && pred.test(wide[r]) != negated;
            let rows = (0..wide.len()).filter(|&r| passes(r));
            let expected: Vec<usize> = (0..start).chain(rows.map(|r| start + r)).collect();
            for values in [IntValues::I32(&narrow), IntValues::I64(&wide)] {
                let mut mask = Selection::all(start + wide.len());
                let tests = [IntTest {
                    pred: pred.clone(),
                    negated,
                }];
                predicate::and_int_tests(&mut mask, start, values, &present, &tests);
                assert_eq!(kept(&mask), expected, "{tests:?} from {start}");
            }
        }
    }
}

#[test]
fn a_dictionary_page_is_fused_and_other_encodings_are_read() {
    let filter = plan(
        PhysicalType::Int32,
        false,
        &[int(CmpOp::Gt, 5), int(CmpOp::Lt, 10)],
    );
    for encoding in [
        Encoding::Dictionary,
        Encoding::Rle,
        Encoding::DeltaBinaryPacked,
    ] {
        let kernel = PageKernel::select(Physical::Int32, encoding, &filter);
        match encoding {
            Encoding::Dictionary => assert_eq!(kernel, PageKernel::DictFilter),
            _ => assert_eq!(kernel, PageKernel::Materialize, "{encoding:?}"),
        }
    }
}

#[test]
fn page_local_nulls_fail_the_predicate() {
    let values = [7i64, 7, 8, 7];
    let present = [1u8, 0, 1, 1];
    let mut mask = Selection::all(4);
    let test = IntTest {
        pred: IntPred::Range { lo: 7, hi: 7 },
        negated: false,
    };
    predicate::and_int_tests(&mut mask, 0, IntValues::I64(&values), &present, &[test]);
    assert_eq!(kept(&mask), vec![0, 3]);
}

#[test]
fn two_predicates_on_one_column_both_apply() {
    let values: Vec<i64> = (0..16).collect();
    let present = vec![1u8; 16];
    let mut mask = Selection::all(16);
    let tests = [IntPred::NotEq(3), IntPred::Range { lo: 2, hi: 10 }].map(|pred| IntTest {
        pred,
        negated: false,
    });
    predicate::and_int_tests(&mut mask, 0, IntValues::I64(&values), &present, &tests);
    assert_eq!(kept(&mask), vec![2, 4, 5, 6, 7, 8, 9, 10]);
}

/// A column's predicates are of one type, or no plan holds them.
#[test]
fn predicates_of_two_types_make_no_plan() {
    let integer = CompiledPredicate::Int {
        pred: IntPred::NotEq(3),
        negated: false,
    };
    let text = CompiledPredicate::Text(TextPred::Eq((*b"a").into()));
    let of = |preds: &[&CompiledPredicate]| ColumnPreds::of(preds.iter().copied().cloned());
    assert!(matches!(of(&[]), Some(ColumnPreds::None)));
    assert!(
        matches!(of(&[&integer, &integer]), Some(ColumnPreds::Ints(tests)) if tests.len() == 2)
    );
    assert!(matches!(of(&[&text]), Some(ColumnPreds::Texts(preds)) if preds.len() == 1));
    assert!(of(&[&integer, &text]).is_none());
    assert!(of(&[&text, &integer]).is_none());
    assert!(of(&[&CompiledPredicate::Null { negated: false }]).is_none());
}

#[test]
fn page_kernel_selects_plain_bytes_like() {
    let like = [Predicate::Like {
        column: 0,
        pattern: "%google%".into(),
        negated: false,
    }];
    let select = |materialize| {
        let plan = plan(PhysicalType::ByteArray, materialize, &like);
        PageKernel::select(Physical::ByteArray, Encoding::Plain, &plan)
    };
    assert_eq!(select(false), PageKernel::PlainBytes);
    assert_eq!(select(true), PageKernel::Materialize);
}

#[test]
fn borrowed_plain_bytes_eq_matches_known_values() {
    let values: [&[u8]; 4] = [b"aa", b"bb", b"aa", b"cc"];
    let mut bytes = Vec::new();
    for v in values {
        bytes.extend_from_slice(&(v.len() as u32).to_le_bytes());
        bytes.extend_from_slice(v);
    }
    let mut at = 0;
    let mut mask = Selection::all(values.len());
    let mut row = 0usize;
    wcol_parquet::decode::plain::byte_arrays(&bytes, &mut at, bytes.len(), values.len(), |s| {
        predicate::and_dict_run(&mut mask, row, 1, s == b"aa");
        row += 1;
    })
    .unwrap();
    assert_eq!(kept(&mask), vec![0, 2]);
}

#[test]
fn dict_rle_run_updates_mask_range() {
    let mut mask = Selection::all(16);
    predicate::and_dict_run(&mut mask, 4, 6, false);
    assert_eq!(kept(&mask), vec![0, 1, 2, 3, 10, 11, 12, 13, 14, 15]);
}

#[test]
fn plan_fusion_accepts_scanner_shapes_only() {
    let columns = [
        ColumnMeta {
            kind: ColumnKind::Number,
            physical: PhysicalType::Int64,
        },
        ColumnMeta {
            kind: ColumnKind::Number,
            physical: PhysicalType::Double,
        },
        ColumnMeta {
            kind: ColumnKind::Text,
            physical: PhysicalType::ByteArray,
        },
    ];
    let specs = [
        Predicate::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: Literal::Int(0),
        },
        Predicate::Compare {
            column: 1,
            op: CmpOp::Gt,
            value: Literal::float(0.0),
        },
        Predicate::Like {
            column: 2,
            pattern: "%x%".into(),
            negated: false,
        },
        Predicate::In {
            column: 0,
            values: vec![Literal::Int(1)],
            negated: false,
        },
    ];
    let plan = wcol_parquet::plan_fusion(&specs, &columns);
    assert_eq!(plan.accepted.len(), 3);
    assert_eq!(plan.residual, vec![1]);
}

#[test]
fn column_usage_is_independent_materialize_and_filter() {
    assert_eq!(ColumnRole::from_usage(false, true), ColumnRole::FilterMask);
    assert_eq!(ColumnRole::from_usage(true, true), ColumnRole::Both);
    assert_eq!(ColumnRole::from_usage(true, false), ColumnRole::Materialize);
    assert_eq!(
        ColumnRole::from_usage(false, false),
        ColumnRole::Materialize
    );
}

#[test]
fn dict_ids_lookup_acceptance() {
    let accept = [0u8, 1, 0, 1];
    let ids = [0u32, 1, 3, 2];
    let mut mask = Selection::all(4);
    predicate::and_dict_ids(&mut mask, 0, &ids, &accept);
    assert_eq!(kept(&mask), vec![1, 2]);
}
