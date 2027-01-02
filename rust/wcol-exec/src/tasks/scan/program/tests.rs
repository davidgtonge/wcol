use super::*;
use crate::program::compute::MathFn;
use crate::program::error::tests::{assert_refuses_damage, assert_refuses_version};
use crate::program::stream_program::OP_SCAN;
use crate::program::stream_program::{decode_catalog, plan_operator};
use crate::program::types::{AggKind, KeyOrder, Rank, SortTarget, WindowFunction};
use crate::tasks::scan::program::scanner::fixtures::{catalog, two_row_groups};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_parquet::footer::PageRanges;
use wcol_predicate::{Bits, CmpOp, Literal};

const SIZED: ScannerSettings = ScannerSettings {
    page_bytes: 1 << 20,
    dictionary_bytes: 2 << 20,
    string_bytes: 3 << 20,
    window: 4,
    reads: 4,
    read_bytes: 5 << 20,
    gap_bytes: 6 << 10,
};

fn source() -> ScanSource {
    ScanSource {
        input: ScanInput::Parquet(RowGroups {
            groups: two_row_groups(),
            scan: SIZED,
        }),
        claim_units: vec![ClaimUnit {
            id: 9,
            members: vec![5, 3],
        }],
    }
}

fn program(filter: Vec<Predicate>, output: ScanOutput) -> ScanProgram {
    ScanProgram {
        batch_rows: 512,
        catalog: catalog(),
        source: source(),
        computed: vec![
            Computed {
                id: 3,
                expr: ColumnExpr::RowId,
            },
            Computed {
                id: 4,
                expr: ColumnExpr::Math {
                    column: 2,
                    f: MathFn::Floor,
                },
            },
        ],
        filter,
        output,
    }
}

fn gt(column: u32, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op: CmpOp::Gt,
        value: Literal::Int(value),
    }
}

fn count_by(column: u32, partitions: u32) -> ScanOutput {
    ScanOutput::Combine(vec![Combine {
        group_by: vec![column],
        aggregates: vec![AggExpr::CountStar],
        partitions,
        route: Route::Key,
        table_bytes: 4 << 20,
        smallest: None,
    }])
}

fn key(column: u32) -> SortKey {
    SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder::DESCENDING,
    }
}

fn rows(columns: Vec<u32>, keep: Keep, send: RowSend) -> ScanOutput {
    ScanOutput::Rows(Rows {
        columns,
        keep,
        send,
    })
}

fn int64(column: u32) -> ExportColumn {
    ExportColumn {
        name: format!("c{column}"),
        optional: column == 0,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    }
}

fn round_trip(program: &ScanProgram) -> ScanProgram {
    let bytes = encode_scan_program(program);
    let (op, mut cur) = plan_operator(&bytes).unwrap();
    assert_eq!(op, OP_SCAN);
    decode_scan_program(&mut cur).unwrap()
}

#[test]
fn a_scan_lends_its_chunks_columns_then_those_it_computes() {
    let program = program(Vec::new(), ScanOutput::Combine(Vec::new()));
    assert_eq!(
        lent_columns(program.source.input.columns(), &program.computed),
        [0, 2, 3, 4]
    );
    let footer = program.footer().unwrap();
    let at = |row_group| crate::tasks::scan::program::scanner::RowGroupAt {
        source: 7,
        row_group,
    };
    assert_eq!(
        (footer.columns, footer.row_groups, footer.row_id),
        (vec![0, 2], vec![at(5), at(3)], Some(3))
    );
}

#[test]
fn mixed_grouped_distinct_is_two_computations() {
    let distinct = AggExpr::of(AggKind::CountDistinct, 2);
    let parts = scan_computations(&[0], &[AggExpr::CountStar, distinct]);
    assert_eq!(
        parts,
        vec![
            (vec![0], vec![AggExpr::CountStar]),
            (vec![0], vec![distinct])
        ]
    );
    // Ungrouped, or all distinct, it stays one.
    assert_eq!(
        scan_computations(&[], &[AggExpr::CountStar, distinct]).len(),
        1
    );
    assert_eq!(scan_computations(&[0], &[distinct]).len(), 1);
}

#[test]
fn distincts_of_several_columns_are_a_computation_each_after_the_rest() {
    let distinct = |column| AggExpr::of(AggKind::CountDistinct, column);
    let count = AggExpr::of(AggKind::Count, 2);
    // Two of column 2 count it once; a COUNT of it is among the rest.
    let aggs = [
        distinct(2),
        AggExpr::CountStar,
        distinct(5),
        count,
        distinct(2),
    ];
    for group_by in [vec![], vec![0]] {
        assert_eq!(
            scan_computations(&group_by, &aggs),
            vec![
                (group_by.clone(), vec![AggExpr::CountStar, count]),
                (group_by.clone(), vec![distinct(2), distinct(2)]),
                (group_by.clone(), vec![distinct(5)]),
            ]
        );
    }
    assert_eq!(
        scan_computations(&[], &[distinct(2), distinct(5)]),
        vec![(vec![], vec![distinct(2)]), (vec![], vec![distinct(5)])]
    );
}

#[test]
fn every_output_round_trips() {
    let two = ScanOutput::Combine(
        scan_computations(
            &[0],
            &[AggExpr::CountStar, AggExpr::of(AggKind::CountDistinct, 2)],
        )
        .into_iter()
        .map(|(group_by, aggregates)| Combine {
            group_by,
            aggregates,
            partitions: 4,
            route: Route::Group,
            table_bytes: 2 << 20,
            smallest: None,
        })
        .collect(),
    );
    let top = TopK {
        keys: vec![key(0)],
        n: 10,
    };
    let first = Window {
        column: 9,
        function: WindowFunction::Rank {
            rank: Rank::Rank,
            at_most: Some(3),
        },
        partition: vec![2],
        order: vec![key(0)],
    };
    let ranges = RowSend::Ranges {
        keys: vec![key(0)],
        splits: vec![vec![Literal::Int(0)], vec![Literal::Int(1)]],
    };
    let parquet = RowSend::Parquet {
        format: ExportFormat::plain(1000),
        columns: [2, 0].map(int64).to_vec(),
        partition_columns: vec![1],
    };
    let or = Predicate::Or(vec![vec![gt(0, 1)], vec![gt(2, 3), gt(0, 4)]]);
    let set = |negated| Predicate::In {
        column: 2,
        values: vec![Literal::Ints(
            Bits::of([-5, 90, 3].into_iter(), 16).unwrap(),
        )],
        negated,
    };
    let programs = [
        program(vec![gt(0, 1)], count_by(2, 8)),
        program(
            vec![set(false), Predicate::Or(vec![vec![set(true)]])],
            count_by(2, 8),
        ),
        program(vec![gt(2, 0), or], count_by(0, 2)),
        program(Vec::new(), two),
        program(
            Vec::new(),
            rows(vec![0, 2, 3], Keep::Top(top), RowSend::Coordinator),
        ),
        program(
            Vec::new(),
            rows(vec![0, 2, 3], Keep::Any(10), RowSend::Coordinator),
        ),
        program(
            Vec::new(),
            rows(vec![0, 2, 3], Keep::First(first), RowSend::Coordinator),
        ),
        program(vec![gt(1, 3)], rows(vec![0, 2, 3], Keep::All, ranges)),
        program(Vec::new(), rows(vec![2, 0], Keep::All, parquet)),
        program(
            Vec::new(),
            rows(
                vec![0, 2],
                Keep::All,
                RowSend::Hash {
                    keys: vec![2, 0],
                    partitions: 8,
                    tells: None,
                },
            ),
        ),
    ];
    let bits = NativeHost::HERE.map(|host| BitsOf {
        least: -7,
        span: 90,
        most: 12,
        host,
    });
    let of_bits = |of| {
        program(
            Vec::new(),
            rows(vec![2], Keep::Bits(of), RowSend::Coordinator),
        )
    };
    for program in programs.into_iter().chain(bits.map(of_bits)) {
        let program = &program;
        assert_eq!(&round_trip(program), program);
        let bytes = encode_scan_program(program);
        let decode = |bytes: &[u8]| Ok(decode_scan_program(&mut plan_operator(bytes)?.1)?);
        assert_refuses_damage("scan program", &bytes, decode);
        assert_refuses_version("scan program", &bytes, decode);
    }
}

/// A scan of a table in memory, by the parts of it that it may claim.
#[cfg(feature = "native")]
#[test]
fn a_scan_of_a_table_in_memory_round_trips() {
    let mut program = program(vec![gt(0, 1)], count_by(2, 8));
    let part = |chunk, start| held::Part {
        chunk,
        start,
        rows: 300,
    };
    program.source.input = ScanInput::Held(held::HeldInput {
        source: 3,
        columns: vec![0, 2],
        parts: vec![part(0, 0), part(0, 300), part(1, 0)],
        text_bytes: 1 << 20,
        copied: 1,
    });
    assert_eq!(round_trip(&program), program);
    assert_refuses_damage("scan program", &encode_scan_program(&program), |bytes| {
        Ok(decode_scan_program(&mut plan_operator(bytes)?.1)?)
    });
}

/// A model's scan: its projected rows kept for the k-means, as the planner sets it.
#[cfg(feature = "kmeans")]
#[test]
fn a_model_scan_round_trips() {
    let model = RowSend::Resident(crate::kernels::kmeans::KMeansConfig {
        clusters: 3,
        dimensions: 2,
        max_iterations: 7,
        tolerance: 1e-5,
    });
    let program = program(Vec::new(), rows(vec![2, 0], Keep::All, model));
    assert_eq!(round_trip(&program), program);
}

/// Which chunks' page ranges to ignore crosses with the program; a byte that says neither is
/// refused, never taken for belief.
#[test]
fn whether_a_chunks_page_ranges_are_believed_crosses() {
    let with = |ranges| {
        let mut groups = two_row_groups();
        groups[1].chunks[0].page_ranges = ranges;
        let mut program = program(Vec::new(), count_by(2, 1));
        program.source.input = ScanInput::Parquet(RowGroups {
            groups,
            scan: SIZED,
        });
        program
    };
    let ignored = with(PageRanges::Ignored);
    assert_eq!(round_trip(&ignored), ignored);
    let mut bytes = encode_scan_program(&ignored);
    let believed = encode_scan_program(&with(PageRanges::Believed));
    let differ: Vec<usize> = (0..bytes.len())
        .filter(|&at| bytes[at] != believed[at])
        .collect();
    let [at] = differ[..] else {
        panic!("one byte says so, not {differ:?}");
    };
    bytes[at] = 2;
    let (_, mut body) = plan_operator(&bytes).unwrap();
    assert!(decode_scan_program(&mut body).is_err());
}

/// What its rows have of the columns its file lacks crosses with a group.
#[test]
fn a_groups_constants_round_trip() {
    let mut groups = two_row_groups();
    let constants = [
        (0, Some(b"Oslo"[..].into())),
        (2, Some([].into())),
        (3, None),
    ];
    groups[1].constants = constants.into();
    let mut program = program(Vec::new(), count_by(2, 1));
    program.source.input = ScanInput::Parquet(RowGroups {
        groups,
        scan: SIZED,
    });
    assert_eq!(round_trip(&program), program);
}

#[test]
fn a_damaged_program_is_refused() {
    let top = TopK {
        keys: vec![key(0)],
        n: 10,
    };
    let program = program(
        Vec::new(),
        rows(vec![0, 2], Keep::Top(top), RowSend::Coordinator),
    );
    let bytes = encode_scan_program(&program);
    let decode = |bytes: &[u8]| {
        let (_, mut cur) = plan_operator(bytes).unwrap();
        decode_scan_program(&mut cur)
    };
    assert!(decode(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(decode(&trailing).is_err());
    // A byte past the output, inside the body's length.
    let body = bytes.len() - encode_body_len(&program);
    let mut padded = bytes[..body - 4].to_vec();
    padded.extend_from_slice(&(encode_body_len(&program) as u32 + 1).to_le_bytes());
    padded.extend_from_slice(&bytes[body..]);
    padded.push(0);
    assert!(decode(&padded).is_err());
    let zero = ScanProgram {
        output: count_by(2, 0),
        ..program
    };
    assert!(decode(&encode_scan_program(&zero)).is_err());
}

/// The length of `program`'s body: what follows its catalog and the body's length.
fn encode_body_len(program: &ScanProgram) -> usize {
    let bytes = encode_scan_program(program);
    let (_, mut cur) = plan_operator(&bytes).unwrap();
    // Its version and its batch's rows.
    cur.u8().unwrap();
    cur.u32().unwrap();
    decode_catalog(&mut cur).unwrap();
    cur.bytes().unwrap().len()
}
