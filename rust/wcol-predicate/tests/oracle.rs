//! Independent batch-oracle tests for every compiled predicate variant.
//! These do not share a decoder with a fused path.

use wcol_predicate::batch::ColView;
use wcol_predicate::float::FloatPred;
use wcol_predicate::integer::IntPred;
use wcol_predicate::mask::{count, for_each_set, full_mask};
use wcol_predicate::spec::{CmpOp, ColumnKind, ColumnMeta, PredicateSpec, ScalarSpec};
use wcol_predicate::text::TextPred;
use wcol_predicate::{compile, evaluate_conjunction, scratch_for};

fn int_meta() -> ColumnMeta {
    ColumnMeta {
        kind: ColumnKind::Number,
        physical: 2,
    }
}

fn apply(filters: &[wcol_predicate::Filter], cols: &wcol_predicate::Cols<'_>, mask: &mut [u32]) {
    let mut scratch = scratch_for(filters);
    evaluate_conjunction(filters, &mut scratch, cols, mask).unwrap();
}

fn float_meta() -> ColumnMeta {
    ColumnMeta {
        kind: ColumnKind::Number,
        physical: 5,
    }
}

fn text_meta() -> ColumnMeta {
    ColumnMeta {
        kind: ColumnKind::Text,
        physical: 6,
    }
}

fn selected(mask: &[u32]) -> Vec<usize> {
    let mut rows = Vec::new();
    for_each_set(mask, |row| rows.push(row));
    rows
}

fn eval_int(spec: PredicateSpec, values: &[i64]) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let filters = compile(&[spec], &[int_meta()]).expect("compiles");
    let view = ColView::I64 {
        values,
        nulls: &present,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(values.len());
    apply(&filters, &cols, &mut mask);
    selected(&mask)
}

fn eval_float(spec: PredicateSpec, values: &[f64]) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let filters = compile(&[spec], &[float_meta()]).expect("compiles");
    let view = ColView::F64 {
        values,
        nulls: &present,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(values.len());
    apply(&filters, &cols, &mut mask);
    selected(&mask)
}

fn eval_text(spec: PredicateSpec, values: &[&str]) -> Vec<usize> {
    let present = vec![1u8; values.len()];
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for v in values {
        bytes.extend_from_slice(v.as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let filters = compile(&[spec], &[text_meta()]).expect("compiles");
    let view = ColView::Utf8 {
        lengths: None,
        offsets: &offsets,
        bytes: &bytes,
        nulls: &present,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(values.len());
    apply(&filters, &cols, &mut mask);
    selected(&mask)
}

#[test]
fn every_int_compare_and_in_shape() {
    let values: Vec<i64> = (0..16).collect();
    let spec = |op, v| PredicateSpec::Compare {
        column: 0,
        op,
        value: ScalarSpec::Int(v),
    };
    assert_eq!(eval_int(spec(CmpOp::Eq, 3), &values), vec![3]);
    assert_eq!(
        eval_int(spec(CmpOp::Ne, 0), &values),
        (1..16).collect::<Vec<_>>()
    );
    assert_eq!(eval_int(spec(CmpOp::Lt, 3), &values), vec![0, 1, 2]);
    assert_eq!(eval_int(spec(CmpOp::Le, 3), &values), vec![0, 1, 2, 3]);
    assert_eq!(eval_int(spec(CmpOp::Gt, 13), &values), vec![14, 15]);
    assert_eq!(eval_int(spec(CmpOp::Ge, 14), &values), vec![14, 15]);

    let small = PredicateSpec::In {
        column: 0,
        values: vec![ScalarSpec::Int(1), ScalarSpec::Int(4)],
        negated: false,
    };
    assert_eq!(eval_int(small, &values), vec![1, 4]);

    let many: Vec<ScalarSpec> = (0..12).map(ScalarSpec::Int).collect();
    let set = PredicateSpec::In {
        column: 0,
        values: many,
        negated: false,
    };
    assert_eq!(eval_int(set, &values), (0..12).collect::<Vec<_>>());

    let empty = PredicateSpec::In {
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
    let spec = PredicateSpec::Compare {
        column: 0,
        op: CmpOp::Gt,
        value: ScalarSpec::Int(0),
    };
    let filters = compile(&[spec], &[int_meta()]).unwrap();
    let view = ColView::I64 {
        values: &values,
        nulls: &present,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(3);
    apply(&filters, &cols, &mut mask);
    assert_eq!(selected(&mask), vec![0, 2]);
}

#[test]
fn every_float_compare_and_in_shape() {
    let values = [f64::NEG_INFINITY, -1.0, 0.0, 1.0, f64::INFINITY];
    let spec = |op, v| PredicateSpec::Compare {
        column: 0,
        op,
        value: ScalarSpec::Number(v),
    };
    assert_eq!(eval_float(spec(CmpOp::Eq, 0.0), &values), vec![2]);
    assert_eq!(eval_float(spec(CmpOp::Gt, 0.0), &values), vec![3, 4]);
    assert_eq!(eval_float(spec(CmpOp::Lt, 0.0), &values), vec![0, 1]);
    let inn = PredicateSpec::In {
        column: 0,
        values: vec![ScalarSpec::Number(-1.0), ScalarSpec::Number(1.0)],
        negated: false,
    };
    assert_eq!(eval_float(inn, &values), vec![1, 3]);
}

#[test]
fn every_text_compare_in_and_like_shape() {
    let values: &[&str] = &["", "aa", "ab", "ba", "abc", "zzz"];
    let spec = |op, t: &str| PredicateSpec::Compare {
        column: 0,
        op,
        value: ScalarSpec::Text(t.into()),
    };
    assert_eq!(eval_text(spec(CmpOp::Eq, "ab"), values), vec![2]);
    assert_eq!(eval_text(spec(CmpOp::Eq, ""), values), vec![0]);
    assert_eq!(eval_text(spec(CmpOp::Ne, ""), values), vec![1, 2, 3, 4, 5]);

    let inn = PredicateSpec::In {
        column: 0,
        values: vec![
            ScalarSpec::Text("aa".into()),
            ScalarSpec::Text("abc".into()),
        ],
        negated: false,
    };
    assert_eq!(eval_text(inn, values), vec![1, 4]);

    let like = |pattern: &str| PredicateSpec::Like {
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

#[test]
fn compiled_int_pred_variants_cover_the_enum() {
    assert!(matches!(
        wcol_predicate::integer::int_pred(CmpOp::Eq, 1),
        IntPred::Range { lo: 1, hi: 1 }
    ));
    assert!(matches!(
        wcol_predicate::integer::int_pred(CmpOp::Ne, 1),
        IntPred::NotEq(1)
    ));
    assert!(matches!(
        wcol_predicate::integer::compile_in(&[]),
        IntPred::Never
    ));
    assert!(matches!(
        wcol_predicate::integer::compile_in(&[ScalarSpec::Int(1)]),
        IntPred::InSmall(_)
    ));
    let many: Vec<ScalarSpec> = (0..12).map(ScalarSpec::Int).collect();
    assert!(matches!(
        wcol_predicate::integer::compile_in(&many),
        IntPred::InSet(_)
    ));
}

#[test]
fn compiled_float_pred_variants_cover_the_enum() {
    let eq = wcol_predicate::float::compile_compare(CmpOp::Eq, &ScalarSpec::Number(1.0)).unwrap();
    assert!(matches!(eq, FloatPred::Range { .. }));
    let ne = wcol_predicate::float::compile_compare(CmpOp::Ne, &ScalarSpec::Number(1.0)).unwrap();
    assert!(matches!(ne, FloatPred::NotEq(_)));
    assert!(matches!(
        wcol_predicate::float::compile_in(&[]),
        FloatPred::Never
    ));
    assert!(matches!(
        wcol_predicate::float::compile_in(&[ScalarSpec::Number(1.0)]),
        FloatPred::In(_)
    ));
}

#[test]
fn compiled_text_pred_variants_cover_the_enum() {
    use wcol_predicate::text::{compile_like, compile_text_compare, compile_text_in};
    assert!(matches!(
        compile_text_compare(CmpOp::Eq, "x").unwrap(),
        TextPred::Eq(_)
    ));
    assert!(matches!(
        compile_text_compare(CmpOp::Ne, "x").unwrap(),
        TextPred::Ne(_)
    ));
    assert!(matches!(
        compile_text_compare(CmpOp::Eq, "").unwrap(),
        TextPred::Empty(true)
    ));
    assert!(matches!(compile_text_in(&[]), TextPred::Never));
    assert!(matches!(compile_text_in(&["a"]), TextPred::InSmall(_)));
    let many: Vec<&str> = (0..12).map(|_| "x").collect();
    // After dedup this is one value.
    assert!(matches!(compile_text_in(&many), TextPred::InSmall(_)));
    let distinct: Vec<String> = (0..12).map(|i| format!("v{i}")).collect();
    let refs: Vec<&str> = distinct.iter().map(|s| s.as_str()).collect();
    assert!(matches!(compile_text_in(&refs), TextPred::InSet(_)));
    assert!(matches!(compile_like("%", false), TextPred::Like { .. }));
}

#[test]
fn conjunction_uses_keep_row_null_semantics() {
    let values = [10i64, 20, 30];
    let present = [1u8, 0, 1];
    let specs = [
        PredicateSpec::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: ScalarSpec::Int(0),
        },
        PredicateSpec::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: ScalarSpec::Int(25),
        },
    ];
    let filters = compile(&specs, &[int_meta()]).unwrap();
    let view = ColView::I64 {
        values: &values,
        nulls: &present,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(3);
    apply(&filters, &cols, &mut mask);
    assert_eq!(selected(&mask), vec![0]);
    assert_eq!(count(&mask), 1);
}

#[test]
fn same_column_integer_ranges_merge() {
    let specs = [
        PredicateSpec::Compare {
            column: 0,
            op: CmpOp::Gt,
            value: ScalarSpec::Int(20),
        },
        PredicateSpec::Compare {
            column: 0,
            op: CmpOp::Lt,
            value: ScalarSpec::Int(60),
        },
    ];
    let filters = compile(&specs, &[int_meta()]).unwrap();
    assert_eq!(filters.len(), 1);
    match &filters[0].pred {
        wcol_predicate::CompiledPredicate::Int {
            pred: IntPred::Range { lo: 21, hi: 59 },
            negated: false,
        } => {}
        other => panic!("{other:?}"),
    }
}

#[test]
fn integer_in_accepts_exact_i64_near_max() {
    let near_max = 9_223_372_036_854_773_760.0;
    let spec = PredicateSpec::In {
        column: 0,
        values: vec![ScalarSpec::Number(near_max)],
        negated: false,
    };
    let values = [near_max as i64, 0];
    assert_eq!(eval_int(spec, &values), vec![0]);
}

#[test]
fn numeric_dictionary_skips_null_ids() {
    use std::sync::Arc;
    let spec = PredicateSpec::Compare {
        column: 0,
        op: CmpOp::Eq,
        value: ScalarSpec::Int(7),
    };
    let filters = compile(&[spec], &[int_meta()]).unwrap();
    let entries = Arc::new(vec![7i64, 8]);
    let ids = [0u32, 99, 1];
    let nulls = [1u8, 0, 1];
    let view = ColView::Dict {
        ids: &ids,
        nulls: &nulls,
        entries: &entries,
    };
    let cols = vec![Some(view)];
    let mut mask = full_mask(3);
    apply(&filters, &cols, &mut mask);
    assert_eq!(selected(&mask), vec![0]);
}
