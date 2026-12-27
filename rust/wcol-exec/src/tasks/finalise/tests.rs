use super::*;
use crate::program::error::tests::assert_refuses_damage;
use crate::program::types::{AddMultiple, AggKind, Apply, GroupValue, Operand, ValueOp};
use crate::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use wcol_data::catalog::{ColumnKind, Logical, PhysicalType};

fn column(name: &str, kind: ColumnKind, physical: PhysicalType) -> CatalogColumn {
    CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }
}

fn agg(kind: AggKind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

/// A finaliser with every kind of step, and a sink.
fn program() -> FinaliseProgram {
    use crate::program::types::{KeyOrder, SortKey, SortTarget};
    use crate::tasks::finalise::coordinator::{
        CoordinatorStep, ExportColumn, ExportFormat, FinaliseSink,
    };
    FinaliseProgram {
        producer_count: 4,
        input: FinaliseInput::Merge(MergeInput {
            groups: groups(),
            spill_target: SpillTarget::Bytes(16 << 20),
            partition: 3,
            having: None,
        }),
        tail: TailProgram {
            steps: vec![
                CoordinatorStep::Keep(7),
                CoordinatorStep::IntegerSums(vec![1, 4]),
                CoordinatorStep::Sort(vec![SortKey {
                    target: SortTarget::Aggregate(1),
                    order: KeyOrder::DESCENDING,
                }]),
                CoordinatorStep::Limit {
                    skip: 2,
                    fetch: Some(10),
                },
                CoordinatorStep::Project(vec![0, 2]),
                CoordinatorStep::RowsById {
                    row_id: 3,
                    ids: vec![-1, 7, 1 << 40],
                    beside: vec![1, 2, 3],
                },
            ],
            sink: FinaliseSink::Parquet {
                format: ExportFormat::plain(4096),
                columns: vec![
                    ExportColumn {
                        name: "URL".into(),
                        optional: true,
                        physical: PhysicalType::ByteArray,
                        type_length: 0,
                        logical: Logical::None,
                        field_id: None,
                    },
                    ExportColumn {
                        name: "EventDate".into(),
                        optional: false,
                        physical: PhysicalType::Int32,
                        type_length: 0,
                        logical: Logical::Date,
                        field_id: None,
                    },
                ],
            },
        },
    }
}

fn groups() -> Groups {
    Groups {
        catalog: vec![
            column("URL", ColumnKind::Text, PhysicalType::ByteArray),
            column("UserID", ColumnKind::Number, PhysicalType::Int64),
        ],
        group_by: vec![0],
        aggregates: vec![
            agg(AggKind::CountStar, None),
            agg(AggKind::Count, Some(1)),
            agg(AggKind::Sum, Some(1)),
        ],
        computed: vec![
            GroupValue::AddMultiple(AddMultiple {
                base: 2,
                times: 1,
                factor: -3,
            }),
            GroupValue::KeyPlus { key: 0, delta: -2 },
            GroupValue::Apply(Apply {
                op: ValueOp::Div,
                left: Operand::Aggregate(2),
                right: Operand::Computed(0),
            }),
            GroupValue::Apply(Apply {
                op: ValueOp::Compare(wcol_predicate::CmpOp::GtEq),
                left: Operand::Int(-7),
                right: Operand::Float(1.5f64.to_bits()),
            }),
        ],
    }
}

#[test]
fn a_finaliser_program_round_trips() {
    let program = program();
    let bytes = encode_finalise_program(&program);
    assert_eq!(bytes[5], OP_FINALISE);
    let decoded = decode_finalise_program(&bytes).unwrap();
    assert_eq!(format!("{decoded:?}"), format!("{program:?}"));
    let stream = FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream(Groups {
            group_by: Vec::new(),
            // A computed key reads a key: with none, only the computed sum.
            computed: groups().computed[..1].to_vec(),
            ..groups()
        }),
        tail: TailProgram::default(),
    };
    let decoded = decode_finalise_program(&encode_finalise_program(&stream)).unwrap();
    assert_eq!(format!("{decoded:?}"), format!("{stream:?}"));
}

/// Every operation's tag decodes to it, and the tags run from 0 with no gap, as they are on
/// the wire.
#[test]
fn every_operation_of_a_value_round_trips() {
    let ops: Vec<ValueOp> = (0..=u8::MAX).map_while(tag_op).collect();
    assert_eq!(ops.len(), 17);
    assert!((17..=u8::MAX).all(|tag| tag_op(tag).is_none()));
    for (tag, op) in ops.into_iter().enumerate() {
        assert_eq!(usize::from(op_tag(op)), tag);
        let apply = computing(GroupValue::Apply(Apply {
            op,
            left: Operand::Key(0),
            right: Operand::Int(2),
        }));
        let decoded = decode_finalise_program(&encode_finalise_program(&apply)).unwrap();
        assert_eq!(decoded.input, apply.input);
    }
}

/// A finaliser of one stream of [`groups`] that computes `value` of each alone.
fn computing(value: GroupValue) -> FinaliseProgram {
    FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Stream(Groups {
            computed: vec![value],
            ..groups()
        }),
        ..program()
    }
}

/// The wire has a place for groups in every finaliser; one of rows that fills any of it is
/// refused, for the task would drop what it says.
#[test]
fn a_row_finaliser_round_trips_and_has_no_groups() {
    let rows = FinaliseProgram {
        producer_count: 1,
        input: FinaliseInput::Rows,
        ..program()
    };
    let decoded = decode_finalise_program(&encode_finalise_program(&rows)).unwrap();
    assert_eq!(format!("{decoded:?}"), format!("{rows:?}"));
    let Groups {
        catalog,
        group_by,
        aggregates,
        ..
    } = groups();
    let none = Groups::default;
    let fields = [
        Groups { catalog, ..none() },
        Groups { group_by, ..none() },
        Groups {
            aggregates,
            ..none()
        },
        Groups {
            computed: vec![GroupValue::Constant(1)],
            ..none()
        },
    ];
    for groups in fields {
        // A stream's bytes, its input's tag after the header and the count of its producers.
        let mut bytes = encode_finalise_program(&FinaliseProgram {
            input: FinaliseInput::Stream(groups),
            ..rows.clone()
        });
        assert!(decode_finalise_program(&bytes).is_ok());
        let tag = plan_header(OP_FINALISE).len() + 4;
        assert_eq!(std::mem::replace(&mut bytes[tag], ROWS), STREAM);
        let err = decode_finalise_program(&bytes).unwrap_err();
        assert!(err.to_string().contains("no groups"), "{err}");
    }
}

#[test]
fn a_streaming_finaliser_reads_one_producer() {
    let stream = FinaliseProgram {
        input: FinaliseInput::Stream(groups()),
        ..program()
    };
    let err = decode_finalise_program(&encode_finalise_program(&stream)).unwrap_err();
    assert!(err.to_string().contains("one producer"), "{err}");
}

#[test]
fn a_damaged_finaliser_program_is_refused() {
    let bytes = encode_finalise_program(&program());
    assert_refuses_damage("finaliser program", &bytes, |bytes| {
        Ok(decode_finalise_program(bytes)?)
    });
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode_finalise_program(&trailing).is_err());
    let none = encode_finalise_program(&FinaliseProgram {
        producer_count: 0,
        ..program()
    });
    assert!(decode_finalise_program(&none).is_err());
    let past = [
        GroupValue::AddMultiple(AddMultiple {
            base: 3,
            times: 1,
            factor: 1,
        }),
        GroupValue::KeyPlus { key: 1, delta: 1 },
        // A value reads only those computed before it, and rounds to a whole number of places.
        GroupValue::Apply(Apply {
            op: ValueOp::Add,
            left: Operand::Computed(0),
            right: Operand::Int(1),
        }),
        GroupValue::Apply(Apply {
            op: ValueOp::Round,
            left: Operand::Aggregate(0),
            right: Operand::Float(1f64.to_bits()),
        }),
    ];
    for computed in past {
        let past = encode_finalise_program(&computing(computed));
        let err = decode_finalise_program(&past).unwrap_err();
        assert!(err.to_string().contains("reads no aggregate"), "{err}");
    }
}

#[test]
fn another_program_is_not_a_finaliser() {
    let reducer = crate::tasks::reduce::encode_program(&HashReducerProgram {
        producer_count: 4,
        catalog: groups().catalog,
        group_by: vec![0],
        aggregates: vec![agg(AggKind::CountStar, None)],
        skip: 0,
        fetch: None,
        cut: wcol_aggregate::Cut::None,
        ties: Vec::new(),
        spill: (crate::tasks::reduce::program::SpillTarget::HostShare, 0),
        emit_aggregates: None,
        having: None,
    });
    let err = decode_finalise_program(&reducer).unwrap_err();
    assert!(err.to_string().contains("not a finaliser"), "{err}");
}

#[test]
fn bytes_past_the_aggregates_their_length_claims_are_refused() {
    let groups = groups();
    let schema_inputs = |aggregates: &[AggExpr]| {
        let mut out = Vec::new();
        encode_schema_inputs(&mut out, &groups.catalog, &groups.group_by, aggregates);
        out
    };
    let inputs = schema_inputs(&groups.aggregates);
    let mut bytes = encode_finalise_program(&program());
    let at = (bytes.windows(inputs.len()))
        .position(|bytes| *bytes == inputs)
        .unwrap();
    // The schema inputs end in the aggregates: a byte length, then a count and each aggregate.
    let len = at + schema_inputs(&[]).len() - 8;
    let longer = u32::from_le_bytes(bytes[len..len + 4].try_into().unwrap()) + 1;
    bytes[len..len + 4].copy_from_slice(&longer.to_le_bytes());
    bytes.insert(at + inputs.len(), 0);
    let err = decode_finalise_program(&bytes).unwrap_err();
    assert!(
        err.to_string().contains("trailing bytes in aggregates"),
        "{err}"
    );
}
