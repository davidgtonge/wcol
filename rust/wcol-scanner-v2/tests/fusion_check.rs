//! Independent INT32 fusion oracle: known values, not fused-vs-materialize on one decoder.

use wcol_predicate::integer::IntPred;
use wcol_predicate::mask::{count, for_each_set, retain};
use wcol_predicate::{CmpOp, ColumnKind, ColumnMeta, PredicateSpec, ScalarSpec};
use wcol_scanner_v2::decode::plain;
use wcol_scanner_v2::encoding::{Encoding, Physical};
use wcol_scanner_v2::predicate;
use wcol_scanner_v2::selection::Selection;
use wcol_scanner_v2::state::{ColumnPlan, ColumnRole, PageKernel};

/// The plan of a column of `physical` type (its Thrift code), kept or not, filtered by `specs`.
fn plan(physical: i32, materialize: bool, specs: &[PredicateSpec]) -> ColumnPlan {
    let meta = ColumnMeta {
        kind: match physical {
            6 | 7 => ColumnKind::Text,
            _ => ColumnKind::Number,
        },
        physical,
    };
    let preds = wcol_predicate::compile(specs, &[meta])
        .expect("compiles")
        .into_iter()
        .map(|filter| filter.pred)
        .collect();
    ColumnPlan { materialize, preds }
}

fn int(op: CmpOp, value: i64) -> PredicateSpec {
    PredicateSpec::Compare {
        column: 0,
        op,
        value: ScalarSpec::Int(value),
    }
}

fn plain_bytes(values: &[i32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

#[test]
fn fused_gt_matches_known_values() {
    let values: Vec<i32> = (0..70).collect();
    let target = 30i64;
    let expected: Vec<usize> = values
        .iter()
        .enumerate()
        .filter(|(_, v)| i64::from(**v) > target)
        .map(|(i, _)| i)
        .collect();

    let bytes = plain_bytes(&values);
    let mut at = 0;
    let mut mask = Selection::all(values.len());
    plain::i32_required(&bytes, &mut at, bytes.len(), values.len(), |row, v| {
        predicate::retain_gt_dense(&mut mask, row, v, target);
    })
    .unwrap();
    let mut got = Vec::new();
    for_each_set(&mask.words, |row| got.push(row));
    assert_eq!(got, expected);
    assert_eq!(count(&mask.words), expected.len() as u64);
}

#[test]
fn fused_eq_clears_nulls() {
    let present = [1u8, 0, 1, 1, 0];
    let dense = [7i32, 7, 8];
    let bytes = plain_bytes(&dense);
    let mut at = 0;
    let mut mask = Selection::all(present.len());
    plain::i32_optional(&bytes, &mut at, bytes.len(), &present, |row, v| {
        predicate::retain_eq(&mut mask, row, v, 7);
    })
    .unwrap();
    let mut got = Vec::new();
    for_each_set(&mask.words, |row| got.push(row));
    assert_eq!(got, vec![0, 2]);
}

#[test]
fn page_kernel_selects_eq_and_gt_for_plain_int32() {
    let select = |optional, plan: &ColumnPlan| {
        PageKernel::select(Physical::Int32, Encoding::Plain, optional, plan)
    };
    assert!(matches!(
        select(false, &plan(1, false, &[int(CmpOp::Eq, 7)])),
        PageKernel::PlainInt32Eq { target: 7, .. }
    ));
    assert!(matches!(
        select(true, &plan(1, true, &[int(CmpOp::Gt, 7)])),
        PageKernel::PlainInt32Gt {
            target: 7,
            materialize: true,
            ..
        }
    ));
    // `>= 8` is `> 7`, and two predicates that merge into one value are that value.
    assert!(matches!(
        select(false, &plan(1, false, &[int(CmpOp::Ge, 8)])),
        PageKernel::PlainInt32Gt { target: 7, .. }
    ));
    assert!(matches!(
        select(
            false,
            &plan(1, false, &[int(CmpOp::Ge, 7), int(CmpOp::Le, 7)])
        ),
        PageKernel::PlainInt32Eq { target: 7, .. }
    ));
}

/// A PLAIN kernel evaluates one comparison: a column whose predicate it cannot evaluate whole is
/// read into values and evaluated there, never fused in part.
#[test]
fn a_predicate_no_plain_kernel_evaluates_whole_is_read_and_evaluated() {
    for specs in [
        vec![int(CmpOp::Gt, 5), int(CmpOp::Lt, 10)],
        vec![int(CmpOp::Gt, 5), int(CmpOp::Ne, 8)],
        vec![int(CmpOp::Lt, 10)],
        vec![int(CmpOp::Ne, 8)],
    ] {
        for (physical, code) in [(Physical::Int32, 1), (Physical::Int64, 2)] {
            let kernel =
                PageKernel::select(physical, Encoding::Plain, false, &plan(code, false, &specs));
            assert_eq!(kernel, PageKernel::Materialize, "{specs:?} {physical:?}");
            assert!(kernel.materialize());
        }
    }
}

#[test]
fn batch_sizes_32_128_4096_eq() {
    for n in [32usize, 128, 4096] {
        let values: Vec<i32> = (0..n as i32).collect();
        let bytes = plain_bytes(&values);
        let mut at = 0;
        let mut mask = Selection::all(n);
        plain::i32_required(&bytes, &mut at, bytes.len(), n, |row, v| {
            predicate::retain_eq_dense(&mut mask, row, v, 16);
        })
        .unwrap();
        let mut got = Vec::new();
        for_each_set(&mask.words, |row| got.push(row));
        if n > 16 {
            assert_eq!(got, vec![16]);
        } else {
            assert!(got.is_empty());
        }
    }
}

#[test]
fn every_int_pred_variant_on_materialized_i64() {
    use wcol_predicate::integer::IntPred;
    use wcol_predicate::mask::{full_mask, retain};

    let values: Vec<i64> = (0..64).map(i64::from).collect();
    let present = vec![1u8; 64];
    let cases: Vec<(IntPred, Vec<usize>)> = vec![
        (IntPred::Range { lo: 10, hi: 10 }, vec![10]),
        (IntPred::NotEq(0), (1..64).collect()),
        (IntPred::AnyValid, (0..64).collect()),
        (IntPred::Never, vec![]),
        (IntPred::InSmall(vec![2, 5]), vec![2, 5]),
    ];
    for (pred, expected) in cases {
        let mut mask = full_mask(64);
        retain(&mut mask, |row| present[row] != 0 && pred.test(values[row]));
        let mut got = Vec::new();
        for_each_set(&mask, |row| got.push(row));
        assert_eq!(got, expected, "{pred:?}");
    }
}

#[test]
fn fused_int64_gt_matches_known_values() {
    let values: Vec<i64> = (0..70).collect();
    let target = 30i64;
    let expected: Vec<usize> = values
        .iter()
        .enumerate()
        .filter(|(_, v)| **v > target)
        .map(|(i, _)| i)
        .collect();
    let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    let mut at = 0;
    let mut mask = Selection::all(values.len());
    plain::i64_required(&bytes, &mut at, bytes.len(), values.len(), |row, v| {
        predicate::retain_gt_i64_dense(&mut mask, row, v, target);
    })
    .unwrap();
    let mut got = Vec::new();
    for_each_set(&mask.words, |row| got.push(row));
    assert_eq!(got, expected);
}

#[test]
fn i32_blocks_cover_all_values() {
    let values: Vec<i32> = (0..70).collect();
    let bytes = plain_bytes(&values);
    let mut got = Vec::new();
    for block in [32usize, 64, 128, 256] {
        let mut at = 0;
        got.clear();
        plain::i32_blocks(&bytes, &mut at, bytes.len(), values.len(), block, |chunk| {
            got.extend_from_slice(chunk);
        })
        .unwrap();
        assert_eq!(got, values, "block {block}");
    }
}

#[test]
fn resume_plain_i32_across_partial_pages() {
    let values: Vec<i32> = (0..100).collect();
    let bytes = plain_bytes(&values);
    let mut at = 0;
    let mut mask = Selection::all(values.len());
    let mut row_base = 0;
    for slice in [32usize, 16, 52] {
        plain::i32_required(&bytes, &mut at, bytes.len(), slice, |row, v| {
            predicate::retain_eq_dense(&mut mask, row_base + row, v, 40);
        })
        .unwrap();
        row_base += slice;
    }
    let mut got = Vec::new();
    for_each_set(&mask.words, |row| got.push(row));
    assert_eq!(got, vec![40]);
}

#[test]
fn generic_consumer_matches_manual_fuse() {
    let values: Vec<i32> = (0..4096).collect();
    let bytes = plain_bytes(&values);
    let target = 1000i64;
    let mut composed = Selection::all(values.len());
    let mut at = 0;
    let mut row = 0usize;
    plain::i32_blocks(&bytes, &mut at, bytes.len(), values.len(), 32, |chunk| {
        predicate::and_gt_i32(&mut composed, row, chunk, target);
        row += chunk.len();
    })
    .unwrap();
    let mut manual = wcol_predicate::mask::full_mask(values.len());
    let mut word = 0usize;
    let mut local = [0i32; 32];
    let mut n = 0usize;
    for chunk in bytes.chunks_exact(4) {
        let mut le = [0u8; 4];
        le.copy_from_slice(chunk);
        local[n] = i32::from_le_bytes(le);
        n += 1;
        if n == 32 {
            wcol_predicate::mask::and_values(&mut manual[word..], 0, &local, |v| {
                i64::from(v) > target
            });
            word += 1;
            n = 0;
        }
    }
    assert_eq!(composed.words, manual);
}

#[test]
fn a_dictionary_page_is_fused_and_other_encodings_are_read() {
    let filter = plan(1, false, &[int(CmpOp::Gt, 5), int(CmpOp::Lt, 10)]);
    for encoding in [
        Encoding::Dictionary,
        Encoding::Rle,
        Encoding::DeltaBinaryPacked,
    ] {
        let kernel = PageKernel::select(Physical::Int32, encoding, false, &filter);
        match encoding {
            Encoding::Dictionary => assert!(
                matches!(kernel, PageKernel::DictFilter { .. }),
                "{encoding:?}"
            ),
            _ => assert_eq!(kernel, PageKernel::Materialize, "{encoding:?}"),
        }
    }
}

#[test]
fn fallback_covers_rows_of_an_unfused_page() {
    let values: Vec<i32> = (0..64).collect();
    let target = 10i64;
    let mut mask = Selection::all(values.len());
    let mut row = 0usize;
    let bytes = plain_bytes(&values[..32]);
    let mut at = 0;
    plain::i32_blocks(&bytes, &mut at, bytes.len(), 32, 32, |chunk| {
        predicate::and_gt_i32(&mut mask, row, chunk, target);
        row += chunk.len();
    })
    .unwrap();
    assert_eq!(row, 32);
    let pred = IntPred::Range {
        lo: target + 1,
        hi: i64::MAX,
    };
    retain(&mut mask.words, |r| pred.test(i64::from(values[r])));
    let expected: Vec<usize> = (11..64).collect();
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, expected);
}

#[test]
fn filtermask_fused_pages_do_not_keep_values() {
    let filter = plan(1, false, &[int(CmpOp::Eq, 7)]);
    let fused = PageKernel::select(Physical::Int32, Encoding::Plain, false, &filter);
    assert!(!fused.materialize());
    let unfused = PageKernel::select(Physical::Int32, Encoding::DeltaBinaryPacked, false, &filter);
    assert_eq!(unfused, PageKernel::Materialize);
    assert!(unfused.materialize());
}

#[test]
fn page_local_eval_does_not_need_fused_rows() {
    // PLAIN fused rows 0..32 (no stored values) + unsupported rows 32..64 evaluated
    // against only that page's materialized values.
    let values: Vec<i32> = (0..64).collect();
    let target = 10i64;
    let mut mask = Selection::all(values.len());
    let mut row = 0usize;
    let bytes = plain_bytes(&values[..32]);
    let mut at = 0;
    plain::i32_blocks(&bytes, &mut at, bytes.len(), 32, 32, |chunk| {
        predicate::and_gt_i32(&mut mask, row, chunk, target);
        row += chunk.len();
    })
    .unwrap();
    let rest: Vec<i64> = values[32..].iter().map(|v| i64::from(*v)).collect();
    let present = vec![1u8; rest.len()];
    let pred = wcol_predicate::CompiledPredicate::Int {
        pred: IntPred::Range {
            lo: target + 1,
            hi: i64::MAX,
        },
        negated: false,
    };
    predicate::and_preds_i64(&mut mask, 32, &rest, &present, &[pred]);
    let expected: Vec<usize> = (11..64).collect();
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, expected);
}

#[test]
fn page_local_nulls_fail_the_predicate() {
    let values = [7i64, 7, 8, 7];
    let present = [1u8, 0, 1, 1];
    let mut mask = Selection::all(4);
    let pred = wcol_predicate::CompiledPredicate::Int {
        pred: IntPred::Range { lo: 7, hi: 7 },
        negated: false,
    };
    predicate::and_preds_i64(&mut mask, 0, &values, &present, &[pred]);
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, vec![0, 3]);
}

#[test]
fn page_local_resumes_across_a_batch_cut() {
    let values: Vec<i32> = (0..40).collect();
    let target = 10i64;
    let mut mask = Selection::all(values.len());
    let bytes = plain_bytes(&values);
    let mut at = 0;
    // First fill: 20 fused rows, then resume the same page for 12 more, then 8 unfused.
    plain::i32_blocks(&bytes, &mut at, bytes.len(), 20, 32, |chunk| {
        predicate::and_gt_i32(&mut mask, 0, chunk, target);
    })
    .unwrap();
    plain::i32_blocks(&bytes, &mut at, bytes.len(), 12, 32, |chunk| {
        predicate::and_gt_i32(&mut mask, 20, chunk, target);
    })
    .unwrap();
    let rest: Vec<i64> = values[32..].iter().map(|v| i64::from(*v)).collect();
    let present = vec![1u8; rest.len()];
    let pred = wcol_predicate::CompiledPredicate::Int {
        pred: IntPred::Range {
            lo: target + 1,
            hi: i64::MAX,
        },
        negated: false,
    };
    predicate::and_preds_i64(&mut mask, 32, &rest, &present, &[pred]);
    let expected: Vec<usize> = (11..40).collect();
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, expected);
}

#[test]
fn two_predicates_on_one_column_both_apply() {
    let values: Vec<i64> = (0..16).collect();
    let present = vec![1u8; 16];
    let mut mask = Selection::all(16);
    let preds = [
        wcol_predicate::CompiledPredicate::Int {
            pred: IntPred::NotEq(3),
            negated: false,
        },
        wcol_predicate::CompiledPredicate::Int {
            pred: IntPred::Range { lo: 2, hi: 10 },
            negated: false,
        },
    ];
    predicate::and_preds_i64(&mut mask, 0, &values, &present, &preds);
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, vec![2, 4, 5, 6, 7, 8, 9, 10]);
}

#[test]
fn page_kernel_selects_plain_int64() {
    let eq = [int(CmpOp::Eq, 7)];
    assert!(matches!(
        PageKernel::select(
            Physical::Int64,
            Encoding::Plain,
            false,
            &plan(2, false, &eq)
        ),
        PageKernel::PlainInt64Eq { target: 7, .. }
    ));
    assert!(matches!(
        PageKernel::select(
            Physical::Int32,
            Encoding::Dictionary,
            false,
            &plan(1, false, &eq)
        ),
        PageKernel::DictFilter { .. }
    ));
}

#[test]
fn page_kernel_selects_plain_bytes_like() {
    let like = [PredicateSpec::Like {
        column: 0,
        pattern: "%google%".into(),
        negated: false,
    }];
    assert!(matches!(
        PageKernel::select(
            Physical::ByteArray,
            Encoding::Plain,
            false,
            &plan(6, false, &like)
        ),
        PageKernel::PlainBytes {
            materialize: false,
            ..
        }
    ));
    assert_eq!(
        PageKernel::select(
            Physical::ByteArray,
            Encoding::Plain,
            false,
            &plan(6, true, &like)
        ),
        PageKernel::Materialize
    );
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
    wcol_scanner_v2::decode::plain::byte_arrays(&bytes, &mut at, bytes.len(), values.len(), |s| {
        predicate::and_dict_run(&mut mask, row, 1, s == b"aa");
        row += 1;
    })
    .unwrap();
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, vec![0, 2]);
}

#[test]
fn i32_plain_blocks_match_typed_blocks() {
    let values: Vec<i32> = (0..70).collect();
    let bytes = plain_bytes(&values);
    let mut typed = Vec::new();
    let mut at = 0;
    plain::i32_blocks(&bytes, &mut at, bytes.len(), values.len(), 32, |chunk| {
        typed.extend_from_slice(chunk);
    })
    .unwrap();
    let mut from_bytes = Vec::new();
    let mut at = 0;
    plain::i32_plain_blocks(&bytes, &mut at, bytes.len(), values.len(), |chunk| {
        for b in chunk.chunks_exact(4) {
            let mut le = [0u8; 4];
            le.copy_from_slice(b);
            from_bytes.push(i32::from_le_bytes(le));
        }
    })
    .unwrap();
    assert_eq!(typed, values);
    assert_eq!(from_bytes, values);
}

#[test]
fn dict_rle_run_updates_mask_range() {
    let mut mask = Selection::all(16);
    predicate::and_dict_run(&mut mask, 4, 6, false);
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, vec![0, 1, 2, 3, 10, 11, 12, 13, 14, 15]);
}

#[test]
fn plan_fusion_accepts_scanner_shapes_only() {
    let columns = [
        ColumnMeta {
            kind: ColumnKind::Number,
            physical: 2,
        },
        ColumnMeta {
            kind: ColumnKind::Number,
            physical: 5,
        },
        ColumnMeta {
            kind: ColumnKind::Text,
            physical: 6,
        },
    ];
    let specs = [
        PredicateSpec::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: ScalarSpec::Int(0),
        },
        PredicateSpec::Compare {
            column: 1,
            op: CmpOp::Gt,
            value: ScalarSpec::Number(0.0),
        },
        PredicateSpec::Like {
            column: 2,
            pattern: "%x%".into(),
            negated: false,
        },
        PredicateSpec::In {
            column: 0,
            values: vec![ScalarSpec::Int(1)],
            negated: false,
        },
    ];
    let plan = wcol_scanner_v2::plan_fusion(&specs, &columns);
    assert_eq!(plan.accepted.len(), 2);
    assert_eq!(plan.residual, vec![1, 3]);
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
    let mut got = Vec::new();
    for_each_set(&mask.words, |r| got.push(r));
    assert_eq!(got, vec![1, 2]);
}
