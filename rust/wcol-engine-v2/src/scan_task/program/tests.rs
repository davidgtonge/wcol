use super::*;
use wcol_engine::for_v2::fixtures::{catalog, two_row_groups};
use wcol_engine::for_v2::program::plan_operator;
use wcol_engine::for_v2::program::{AggKind, CmpOp, Compare, KMeansConfig, Literal, SortTarget};
use wcol_engine::for_v2::scan::fragment_footer;

const SIZED: ScanV2 = ScanV2 {
    page_bytes: 1 << 20,
    dictionary_bytes: 2 << 20,
    string_bytes: 3 << 20,
    window: 4,
    read_bytes: 5 << 20,
    gap_bytes: 6 << 10,
};

fn sized(steps: Vec<FragmentStep>) -> NodeFragment {
    NodeFragment {
        steps,
        scan: Scan::V2(SIZED),
        source: 7,
        ..two_row_groups()
    }
}

fn filter(column: u32, value: i64) -> FragmentStep {
    FragmentStep::Filter(vec![Predicate::Compare(Compare {
        column,
        op: CmpOp::Gt,
        value: Literal::Int(value),
    })])
}

fn count_by(column: u32) -> FragmentStep {
    FragmentStep::PartialAggregate {
        group_by: vec![column],
        aggregates: vec![AggExpr {
            kind: AggKind::CountStar,
            column: None,
            offset: 0,
        }],
    }
}

fn partials(partitions: u32) -> FragmentStep {
    FragmentStep::HashPartition {
        input: PartitionInput::Partials { keys: vec![(0, 2)] },
        partitions,
        hash_version: 1,
    }
}

fn key(column: u32) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        descending: true,
        nulls_first: false,
    }
}

fn ranges(partitions: u32, splits: usize) -> FragmentStep {
    FragmentStep::RangePartition {
        keys: vec![key(0)],
        partitions,
        splits: (0..splits).map(|i| vec![Scalar::Int(i as i64)]).collect(),
    }
}

fn parquet(partition_columns: Vec<u32>) -> FragmentStep {
    FragmentStep::Parquet {
        target_row_group_rows: 1000,
        partition_columns,
    }
}

fn translate(steps: Vec<FragmentStep>) -> Result<ScanProgram, ScanProgramError> {
    scan_program(512, &catalog(), &sized(steps), 4 << 20)
}

fn output(steps: Vec<FragmentStep>) -> ScanOutput {
    translate(steps).unwrap().output
}

fn round_trip(program: &ScanProgram) -> ScanProgram {
    let bytes = encode_scan_program(program);
    let (op, mut cur) = plan_operator(&bytes).unwrap();
    assert_eq!(op, OP_SCAN_V2);
    decode_scan_program(&mut cur).unwrap()
}

#[test]
fn a_scan_reads_what_its_fragment_reads() {
    let mut fragment = sized(Vec::new());
    fragment.row_id = Some(3);
    fragment.claim_units = vec![ClaimUnit {
        id: 1,
        row_groups: vec![3, 5],
    }];
    let program = scan_program(512, &catalog(), &fragment, 0).unwrap();
    let source = &program.source;
    assert_eq!(
        (source.source, source.scan, source.row_id),
        (7, SIZED, Some(3))
    );
    assert_eq!(source.claim_units, fragment.claim_units);
    let footer = source.footer(&catalog()).unwrap();
    let expected = fragment_footer(&fragment, &catalog()).unwrap();
    assert_eq!(footer.footer, expected.footer);
    assert_eq!(
        (footer.columns, footer.row_groups, footer.row_id),
        (expected.columns, expected.row_groups, expected.row_id)
    );
}

#[test]
fn an_aggregate_combines_into_its_partitions_or_one() {
    let steps = vec![filter(0, 1), count_by(2), partials(8)];
    let ScanOutput::Combine(combines) = output(steps) else {
        panic!("not a combine");
    };
    assert_eq!(combines.len(), 1);
    assert_eq!(
        (combines[0].group_by.clone(), combines[0].partitions),
        (vec![2], 8)
    );
    assert_eq!(
        (combines[0].aggregates.len(), combines[0].table_bytes),
        (1, 4 << 20)
    );
    let ScanOutput::Combine(gather) = output(vec![count_by(2)]) else {
        panic!("not a combine");
    };
    assert_eq!(gather[0].partitions, 1);
}

#[test]
fn mixed_grouped_distinct_is_two_computations() {
    let mixed = FragmentStep::PartialAggregate {
        group_by: vec![0],
        aggregates: vec![
            AggExpr {
                kind: AggKind::CountStar,
                column: None,
                offset: 0,
            },
            AggExpr {
                kind: AggKind::CountDistinct,
                column: Some(2),
                offset: 0,
            },
        ],
    };
    let program = translate(vec![mixed, partials(4)]).unwrap();
    let ScanOutput::Combine(combines) = &program.output else {
        panic!("not a combine");
    };
    assert_eq!(combines.len(), 2);
    assert_eq!(combines[0].group_by, vec![0]);
    assert_eq!(combines[0].aggregates.len(), 1);
    assert_eq!(combines[0].aggregates[0].kind, AggKind::CountStar);
    assert_eq!(combines[1].aggregates.len(), 1);
    assert_eq!(combines[1].aggregates[0].kind, AggKind::CountDistinct);
    assert_eq!(combines[0].partitions, 4);
    assert_eq!(combines[1].partitions, 4);
    assert_eq!(combines[0].table_bytes, 2 << 20);
    assert_eq!(round_trip(&program), program);
}

#[test]
fn every_filter_applies() {
    let program = translate(vec![filter(0, 1), filter(1, 2)]).unwrap();
    let columns: Vec<u32> = program
        .filter
        .iter()
        .map(|predicate| match predicate {
            Predicate::Compare(compare) => compare.column,
            _ => panic!("not a compare"),
        })
        .collect();
    assert_eq!(columns, [0, 1]);
}

#[test]
fn rows_copy_the_projection_or_what_the_engine_sent() {
    let rows = |steps| match output(steps) {
        ScanOutput::Rows(rows) => rows,
        ScanOutput::Combine(_) => panic!("not rows"),
    };
    assert_eq!(
        rows(vec![FragmentStep::Project(vec![2, 0])]).columns,
        [2, 0]
    );
    // The coordinator got every lent column: the chunks', ascending, then the row id.
    let mut fragment = sized(Vec::new());
    fragment.row_id = Some(3);
    let ScanOutput::Rows(lent) = scan_program(512, &catalog(), &fragment, 0).unwrap().output else {
        panic!("not rows");
    };
    assert_eq!(
        (lent.columns, lent.send),
        (vec![0, 2, 3], RowSend::Coordinator)
    );
    // The engine's Parquet sink wrote the first group's columns, in its order.
    let written = rows(vec![parquet(vec![1])]);
    assert_eq!(written.columns, [2, 2, 0]);
    assert_eq!(
        written.send,
        RowSend::Parquet {
            row_group_rows: 1000,
            partition_columns: vec![1]
        }
    );
}

#[test]
fn top_k_and_ranges_carry_over() {
    let ScanOutput::Rows(top) = output(vec![FragmentStep::TopK {
        keys: vec![key(0)],
        n: 10,
    }]) else {
        panic!("not rows");
    };
    assert_eq!(
        top.top_k,
        Some(TopK {
            keys: vec![key(0)],
            n: 10
        })
    );
    let ScanOutput::Rows(ranged) = output(vec![ranges(3, 2)]) else {
        panic!("not rows");
    };
    assert_eq!(
        ranged.send,
        RowSend::Ranges {
            keys: vec![key(0)],
            splits: vec![vec![Scalar::Int(0)], vec![Scalar::Int(1)]],
        }
    );
}

#[test]
fn fragments_the_v2_host_does_not_run_are_refused() {
    let resident = FragmentStep::Resident(KMeansConfig {
        clusters: 2,
        dimensions: 2,
        max_iterations: 1,
        tolerance: 0.0,
    });
    let hashed = FragmentStep::HashPartition {
        input: PartitionInput::Rows { keys: vec![0] },
        partitions: 2,
        hash_version: 1,
    };
    let cases = [
        (vec![resident], ScanProgramError::Resident),
        (vec![hashed], ScanProgramError::HashedRows),
        (
            vec![partials(2)],
            ScanProgramError::PartitionWithoutAggregate,
        ),
        (
            vec![count_by(2), FragmentStep::Project(vec![2])],
            ScanProgramError::AggregateWithRowStep,
        ),
        (
            vec![count_by(2), ranges(2, 1)],
            ScanProgramError::AggregateWithRowStep,
        ),
        (
            vec![parquet(Vec::new()), ranges(2, 1)],
            ScanProgramError::TwoDestinations,
        ),
        (vec![count_by(2), count_by(0)], ScanProgramError::Repeated),
        (vec![ranges(3, 1)], ScanProgramError::RangeSplits),
    ];
    for (steps, error) in cases {
        assert_eq!(translate(steps).err(), Some(error));
    }
    let engine = NodeFragment {
        scan: Scan::Engine,
        ..sized(Vec::new())
    };
    assert_eq!(
        scan_program(512, &catalog(), &engine, 0).err(),
        Some(ScanProgramError::NotSized)
    );
}

#[test]
fn every_output_round_trips() {
    let mut fragment = sized(vec![filter(0, 1), count_by(2), partials(8)]);
    fragment.row_id = Some(3);
    fragment.claim_units = vec![ClaimUnit {
        id: 9,
        row_groups: vec![5, 3],
    }];
    let combine = scan_program(512, &catalog(), &fragment, 4 << 20).unwrap();
    let programs = [
        combine,
        translate(vec![FragmentStep::TopK {
            keys: vec![key(0)],
            n: 10,
        }])
        .unwrap(),
        translate(vec![filter(1, 3), ranges(3, 2)]).unwrap(),
        translate(vec![FragmentStep::Project(vec![2, 0]), parquet(vec![1])]).unwrap(),
        resident(),
    ];
    for program in &programs {
        assert_eq!(&round_trip(program), program);
    }
}

/// A model's scan: its projected rows kept for the k-means, as the planner sets it.
fn resident() -> ScanProgram {
    let mut program = translate(vec![FragmentStep::Project(vec![2, 0])]).unwrap();
    let ScanOutput::Rows(rows) = &mut program.output else {
        panic!("not rows");
    };
    rows.send = RowSend::Resident(KMeansConfig {
        clusters: 3,
        dimensions: 2,
        max_iterations: 7,
        tolerance: 1e-5,
    });
    program
}

#[test]
fn a_damaged_program_is_refused() {
    let program = translate(vec![FragmentStep::TopK {
        keys: vec![key(0)],
        n: 10,
    }])
    .unwrap();
    let bytes = encode_scan_program(&program);
    let decode = |bytes: &[u8]| {
        let (_, mut cur) = plan_operator(bytes).unwrap();
        decode_scan_program(&mut cur)
    };
    assert!(decode(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode(&trailing).is_err());
    // The body's first byte is its version, after the catalog and the body's length.
    let body = bytes.len() - encode_body_len(&program);
    let mut version = bytes.clone();
    version[body] = SCAN_WIRE_VERSION + 1;
    assert!(decode(&version).is_err());
    // A byte past the output, inside the body's length.
    let mut padded = bytes[..body - 4].to_vec();
    padded.extend_from_slice(&(encode_body_len(&program) as u32 + 1).to_le_bytes());
    padded.extend_from_slice(&bytes[body..]);
    padded.push(0);
    assert!(decode(&padded).is_err());
    let mut zero = translate(vec![count_by(2)]).unwrap();
    let ScanOutput::Combine(combines) = &mut zero.output else {
        panic!("not a combine");
    };
    combines[0].partitions = 0;
    assert!(decode(&encode_scan_program(&zero)).is_err());
}

/// The length of `program`'s body: what follows its catalog and the body's length.
fn encode_body_len(program: &ScanProgram) -> usize {
    let bytes = encode_scan_program(program);
    let (_, mut cur) = plan_operator(&bytes).unwrap();
    cur.u32().unwrap();
    cur.catalog().unwrap();
    cur.u32().unwrap() as usize
}
