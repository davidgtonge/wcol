use wcol_aggregate::frame::{open, Origin};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_aggregate::{Cut, Invalid};
use wcol_data::catalog::PhysicalType;

use super::*;
use crate::program::types::{AggExpr, AggKind as Kind};
use crate::tasks::output::combine::testing::scan_stream;
use crate::tasks::reduce::program::SpillTarget;
use crate::testutil::{groups_of, wcs_frames};
use wcol_aggregate::stream::FrameKind;
use wcol_data::{OwnedColumn, OwnedWcolBatch};

const URL: u32 = 0;
const REGION: u32 = 1;
const USER: u32 = 2;
const PRICE: u32 = 3;
const ROWS: usize = 300;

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

/// ClickBench's column types: a text URL, an INT32 region, an INT64 user, and a DOUBLE.
fn catalog() -> Vec<CatalogColumn> {
    vec![
        column("URL", ColumnKind::Text, PhysicalType::ByteArray),
        column("RegionID", ColumnKind::Number, PhysicalType::Int32),
        column("UserID", ColumnKind::Number, PhysicalType::Int64),
        column("Price", ColumnKind::Number, PhysicalType::Double),
    ]
}

fn agg(kind: Kind, column: Option<u32>) -> AggExpr {
    AggExpr {
        kind,
        column,
        offset: 0,
    }
}

fn program(group_by: &[u32], aggregates: Vec<AggExpr>) -> HashReducerProgram {
    HashReducerProgram {
        producer_count: 3,
        catalog: catalog(),
        group_by: group_by.to_vec(),
        aggregates,
        skip: 0,
        fetch: None,
        cut: Cut::None,
        ties: Vec::new(),
        spill: (SpillTarget::Bytes(16 << 20), 0),
        emit_aggregates: None,
        having: None,
    }
}

/// The stream a scan sends a reducer for `program`, over rows with NULLs in every column.
fn scan_frames(program: &HashReducerProgram) -> Vec<u8> {
    let present = |row: usize, every: usize| u8::from(!row.is_multiple_of(every));
    let (mut offsets, mut bytes) = (vec![0u32], Vec::new());
    for row in 0..ROWS {
        bytes.extend_from_slice(format!("https://example.com/{}", row % 23).as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::utf8(
            URL,
            offsets,
            bytes,
            (0..ROWS).map(|r| present(r, 17)).collect(),
        ),
        OwnedColumn::i64(
            REGION,
            (0..ROWS).map(|r| (r % 7) as i64 - 3).collect(),
            (0..ROWS).map(|r| present(r, 13)).collect(),
        ),
        OwnedColumn::i64(
            USER,
            (0..ROWS).map(|r| (r % 5) as i64 * 1_000_000_007).collect(),
            (0..ROWS).map(|r| present(r, 11)).collect(),
        ),
        OwnedColumn::f64(
            PRICE,
            (0..ROWS).map(|r| (r % 9) as f64 / 4.0 - 1.0).collect(),
            (0..ROWS).map(|r| present(r, 19)).collect(),
        ),
    ])
    .unwrap();
    let (group_by, aggregates) = (&program.group_by, &program.aggregates);
    scan_stream(group_by, aggregates, &program.catalog, [batch]).1
}

#[test]
fn the_config_opens_a_scans_frames_for_every_clickbench_shape() {
    let shapes = [
        program(&[], vec![agg(Kind::CountStar, None)]),
        program(
            &[],
            vec![
                agg(Kind::Sum, Some(REGION)),
                agg(Kind::Count, Some(URL)),
                agg(Kind::Avg, Some(USER)),
            ],
        ),
        program(
            &[],
            vec![agg(Kind::Min, Some(USER)), agg(Kind::Max, Some(PRICE))],
        ),
        program(
            &[REGION],
            vec![
                agg(Kind::CountStar, None),
                agg(Kind::Sum, Some(PRICE)),
                agg(Kind::Avg, Some(USER)),
            ],
        ),
        program(&[URL], vec![agg(Kind::CountStar, None)]),
        program(&[USER, URL], vec![agg(Kind::CountStar, None)]),
        program(
            &[PRICE, REGION],
            vec![agg(Kind::Min, Some(REGION)), agg(Kind::Max, Some(PRICE))],
        ),
        // COUNT(DISTINCT): Q4; Q5 and S2, whose text the scans hash; Q8; Q9; Q13; and a text
        // value under a GROUP BY, which is not hashed.
        program(&[], vec![agg(Kind::CountDistinct, Some(USER))]),
        program(&[], vec![agg(Kind::CountDistinct, Some(URL))]),
        program(&[REGION], vec![agg(Kind::CountDistinct, Some(USER))]),
        program(
            &[REGION],
            vec![
                agg(Kind::Sum, Some(PRICE)),
                agg(Kind::CountStar, None),
                agg(Kind::Avg, Some(USER)),
                agg(Kind::CountDistinct, Some(USER)),
            ],
        ),
        program(&[URL], vec![agg(Kind::CountDistinct, Some(USER))]),
        program(&[REGION], vec![agg(Kind::CountDistinct, Some(URL))]),
        // approx_count_distinct: A2; A3; A4, here of an integer and a float column; and one
        // beside a COUNT(DISTINCT).
        program(&[REGION], vec![agg(Kind::ApproxDistinct, Some(USER))]),
        program(
            &[REGION],
            vec![
                agg(Kind::Sum, Some(PRICE)),
                agg(Kind::CountStar, None),
                agg(Kind::Avg, Some(USER)),
                agg(Kind::ApproxDistinct, Some(USER)),
            ],
        ),
        program(
            &[REGION],
            vec![
                agg(Kind::ApproxDistinct, Some(USER)),
                agg(Kind::ApproxDistinct, Some(PRICE)),
            ],
        ),
        program(
            &[REGION],
            vec![
                agg(Kind::CountDistinct, Some(URL)),
                agg(Kind::ApproxDistinct, Some(USER)),
            ],
        ),
        // A text MIN or MAX: Q21; Q22, beside a COUNT(DISTINCT); and one beside a sketch.
        program(
            &[REGION],
            vec![agg(Kind::Min, Some(URL)), agg(Kind::CountStar, None)],
        ),
        program(
            &[REGION],
            vec![
                agg(Kind::Min, Some(URL)),
                agg(Kind::Max, Some(URL)),
                agg(Kind::CountStar, None),
                agg(Kind::CountDistinct, Some(USER)),
            ],
        ),
        program(
            &[],
            vec![
                agg(Kind::Max, Some(URL)),
                agg(Kind::ApproxDistinct, Some(USER)),
            ],
        ),
    ];
    for program in &shapes {
        let config = config(program, 1, MAX_FRAME).unwrap();
        // Each frame a scan sends is one the reducer's schema opens, and together they hold
        // groups and every row the scan passed.
        let (mut passed, mut groups) = (0, 0);
        let stream = scan_frames(program);
        for (_, frame) in wcs_frames(&stream).filter(|(kind, _)| *kind == FrameKind::Partial) {
            let header = open(frame, &config.schema, Origin::Outside)
                .unwrap_or_else(|e| panic!("{e:?} for {program:?}"));
            passed += header.passed_rows;
            groups += groups_of(&config.schema, frame).len();
        }
        assert!(groups > 0, "{program:?}");
        assert_eq!(passed, ROWS as u64, "{program:?}");
    }
}

#[test]
fn a_count_distinct_counts_its_column_as_the_last_key_part_hashed_when_the_scans_hash_it() {
    let distinct = |group_by: &[u32], column| {
        let program = program(group_by, vec![agg(Kind::CountDistinct, Some(column))]);
        config(&program, 1, MAX_FRAME).unwrap().schema
    };
    // Q5 and S2: the scans key a global text distinct by 64-bit hashes.
    let hashed = distinct(&[], URL);
    assert!(hashed.pairs() && !hashed.grouped());
    assert_eq!((hashed.string_parts(), hashed.max_key_bytes()), (0, 12));
    // Grouped, the text is kept.
    let text = distinct(&[REGION], URL);
    assert!(text.pairs() && text.grouped());
    assert_eq!(text.string_parts(), 1);
    assert_eq!(text.output().max_key_bytes(), 12, "the region alone");
    assert_eq!(
        text.specs()[0].kind,
        wcol_aggregate::schema::COUNT_DISTINCT,
        "COUNT(DISTINCT)'s kind tag"
    );
}

/// The table is the largest that fits a [`TABLE_PART`] of the shared target, and blocks kept in
/// memory take the rest.
#[test]
fn the_table_is_the_largest_that_fits_its_part_of_the_shared_target_and_blocks_the_rest() {
    let count = || vec![agg(Kind::CountStar, None)];
    let sketches = || vec![agg(Kind::ApproxDistinct, Some(USER)); 2];
    let cases = [
        (&[REGION][..], 1, count()),
        (&[REGION], 4, count()),
        (&[USER, URL], 1, count()),
        (&[REGION], 1, sketches()),
    ];
    for (group_by, share, aggregates) in cases {
        let program = program(group_by, aggregates);
        let target = (16 << 20) / share as usize;
        let c = config(&program, share, MAX_FRAME).unwrap();
        let s = &c.schema;
        let table = |size| target_bytes(s, size).unwrap();
        let part = target / TABLE_PART as usize;
        let held = table(c.table());
        assert!(held <= part);
        let next_keys = key_bytes(s, c.groups + 1);
        // Each group plans `SKETCH_BYTES` a sketch.
        let next_sketches =
            ((c.groups + 1) * s.sketches() * SKETCH_BYTES).max(2 * s.max_sketch_bytes());
        let next = TableSize {
            groups: c.groups + 1,
            key_bytes: next_keys,
            sketch_bytes: next_sketches,
        };
        assert!(table(next) > part);
        assert_eq!(c.block_memory, (target - held).min(3 * held));
        assert!(c.key_bytes >= s.max_key_bytes() && c.sketch_bytes >= s.max_sketch_bytes());
        assert_eq!(c.sketch_bytes > 0, s.sketches() > 0);
        assert!(Reducer::new(c).is_ok());
    }
}

/// The most a host's share can be asks for as many groups as a table holds, fewer of a
/// COUNT(DISTINCT)'s pairs, and the reducer takes that config.
#[cfg(target_pointer_width = "64")]
#[test]
fn an_unsized_table_plans_no_more_groups_than_the_reducer_holds() {
    for (kind, most) in [
        (Kind::CountDistinct, i32::MAX as usize),
        (Kind::Sum, u32::MAX as usize - 1),
    ] {
        let mut program = program(&[REGION], vec![agg(kind, Some(USER))]);
        program.spill.0 = SpillTarget::HostShare;
        let config = config(&program, 1, MAX_FRAME).unwrap();
        assert_eq!(config.groups, most, "{kind:?}");
    }
}

/// A reducer sized to a share holds the most, no more than planned, whose table's growth past
/// the planned floor and blocks in memory fit the share, the old buffer of its table's move into
/// its largest size apart, which it reports; its target gives that reducer back, and its floor
/// is no more than the planned floor and the share. A share too small for the least target
/// leaves the reducer as planned.
#[test]
fn a_share_sizes_the_largest_table_whose_growth_fits_it_its_move_apart() {
    let count = || vec![agg(Kind::CountStar, None), agg(Kind::Sum, Some(PRICE))];
    let sketches = || vec![agg(Kind::ApproxDistinct, Some(USER)); 2];
    let cases = [
        (&[REGION, USER][..], count()),
        (&[USER, URL], count()),
        (&[REGION], sketches()),
    ];
    for (group_by, aggregates) in cases {
        let mut program = program(group_by, aggregates);
        let planned = config(&program, 1, MAX_FRAME).unwrap();
        let floor = Reducer::floor_bytes(&planned).unwrap() as u64;
        let moves = |c: &Config| Reducer::growth_bytes(c).unwrap() as u64;
        let most = |c: &Config| Reducer::bytes_for(c).unwrap() as u64 - moves(c);
        let with_groups = |c: &Config, groups: usize| Config {
            groups,
            start_groups: groups.min(START_GROUPS),
            key_bytes: key_bytes(&c.schema, groups),
            sketch_bytes: sketch_bytes(&c.schema, groups),
            ..c.clone()
        };
        for share in [0, 256 << 10, 1 << 20, 4 << 20] {
            let shared = share_target(&planned, share).unwrap();
            program.spill = (SpillTarget::Bytes(shared.target), 0);
            let sized = config(&program, 1, MAX_FRAME).unwrap();
            assert!(sized.groups <= planned.groups, "{group_by:?}, {share}");
            assert!(most(&sized) <= floor + share, "{group_by:?}, {share}");
            assert_eq!(shared.move_bytes, moves(&sized), "{group_by:?}, {share}");
            let floor_sized = Reducer::floor_bytes(&sized).unwrap() as u64;
            assert!(floor_sized <= floor + share, "{group_by:?}, {share}");
            // Blocks take the rest of the target, at most three tables' worth; the next table
            // and its blocks do not fit.
            let table_of = |c: &Config| target_bytes(&c.schema, c.table()).unwrap();
            let (table, rest) = (table_of(&sized), shared.target as usize - table_of(&sized));
            assert_eq!(
                sized.block_memory,
                rest.min(3 * table),
                "{group_by:?}, {share}"
            );
            let next = with_groups(&sized, sized.groups + 1);
            let next = Config {
                block_memory: 3 * table_of(&next),
                ..next
            };
            assert!(most(&next) > floor + share, "{group_by:?}, {share}");
        }
        // A share past the planned table's growth gives the planned table.
        let shared = share_target(&planned, u64::MAX).unwrap();
        program.spill = (SpillTarget::Bytes(shared.target), 0);
        let table = |c: &Config| (c.groups, c.key_bytes, c.sketch_bytes, c.block_memory);
        assert_eq!(
            table(&config(&program, 1, MAX_FRAME).unwrap()),
            table(&planned)
        );
    }
    // The least table: a share too small for it gets it, its growth past the share then
    // granted only from what the pool has free.
    let mut program = program(&[REGION], count());
    program.spill = (SpillTarget::Bytes(MIN_TARGET), 0);
    let least = config(&program, 1, MAX_FRAME).unwrap();
    let grows = Reducer::bytes_for(&least).unwrap() - Reducer::growth_bytes(&least).unwrap()
        > Reducer::floor_bytes(&least).unwrap();
    assert!(grows, "the least table grows past its floor");
    let shared = share_target(&least, 0).unwrap();
    assert_eq!(shared.target, MIN_TARGET);
    assert_eq!(
        shared.move_bytes,
        Reducer::growth_bytes(&least).unwrap() as u64
    );
}

/// A task's floor is the reducer's buffers with its table at its opening size, on R2 the 5 MiB
/// part buffer whether it spills or not, and its pool's slots: one per scan, as many as split
/// 4 MiB, and one output. Its table's growths are granted on top. A host whose runs take parts
/// of any size, a file's, holds no part buffer.
#[test]
fn a_tasks_bytes_are_v2s_the_part_buffer_on_r2_and_the_pools_slots() {
    let mut program = program(&[URL], vec![agg(Kind::CountStar, None)]);
    for (inputs, input_kib) in [(1, 64), (2, 64), (64, 64), (100, 32), (128, 32)] {
        program.producer_count = inputs as u32;
        let c = config(&program, 1, MAX_FRAME).unwrap();
        let slots = Slots::for_ports(inputs, 1);
        assert_eq!(
            slots,
            Slots {
                input: input_kib << 10,
                output: 128 << 10
            }
        );
        let reducer = Reducer::floor_bytes(&c).unwrap();
        assert!(reducer < Reducer::bytes_for(&c).unwrap());
        let pool = inputs * (input_kib << 10) + (128 << 10);
        let r2 = RunParts::Equal(5 << 20);
        assert_eq!(task_bytes(&c, slots, r2), Ok(reducer + (5 << 20) + pool));
        assert_eq!(task_bytes(&c, slots, RunParts::Any), Ok(reducer + pool));
    }
}

#[test]
fn a_tiny_target_gets_the_floor_which_holds_a_longest_key() {
    let mut program = program(&[USER], vec![agg(Kind::ApproxDistinct, Some(USER))]);
    program.spill = (SpillTarget::Bytes(1), 0);
    let c = config(&program, 8, MAX_FRAME).unwrap();
    assert!(c.groups >= 1);
    assert!(c.key_bytes >= c.schema.max_key_bytes());
    assert!(c.sketch_bytes >= c.schema.max_sketch_bytes());
    let table = target_bytes(&c.schema, c.table()).unwrap();
    assert!(table <= MIN_TARGET as usize);
}

/// A longest string key nearly fills a 64 KiB arena by itself, so a table sized only to the
/// target would hold one group of long keys and spill at each new one.
#[test]
fn a_tiny_target_with_string_keys_plans_the_string_floor_and_a_longest_key_on_top() {
    let mut program = program(&[REGION, URL], vec![agg(Kind::CountStar, None)]);
    program.spill = (SpillTarget::Bytes(1), 0);
    let c = config(&program, 8, MAX_FRAME).unwrap();
    let s = &c.schema;
    assert!(s.max_key_bytes() > (MIN_TARGET / 2) as usize);
    assert!(c.groups >= MIN_STRING_GROUPS, "{} groups", c.groups);
    let per_group = s.key_fixed() + STRING_KEY_BYTES;
    assert_eq!(c.key_bytes, c.groups * per_group + s.max_key_bytes());
    assert!(Reducer::new(c.clone()).is_ok());
    let combiner = combiner_config(s.clone(), MIN_TARGET as usize, 1, Route::Group, MAX_FRAME);
    assert_eq!(
        combiner.map(|c| c.groups),
        Err(Unsupported::Budget(least_combiner(s)))
    );
    let combiner = combiner_config(s.clone(), 1 << 20, 1, Route::Key, MAX_FRAME).unwrap();
    assert!(combiner.groups >= MIN_STRING_GROUPS);
    assert_eq!(combiner.key_bytes, key_bytes(s, combiner.groups));
}

#[test]
fn the_limit_and_sizes_come_from_the_program() {
    let mut program = program(&[REGION], vec![agg(Kind::CountStar, None)]);
    (program.skip, program.fetch, program.cut) = (5, Some(10), Cut::Rank(0));
    program.ties = vec![0];
    let c = config(&program, 1, MAX_FRAME).unwrap();
    assert_eq!(
        c.limit,
        Limit {
            skip: 5,
            fetch: Some(10),
            cut: Cut::Rank(0),
            ties: vec![0],
            having: None,
        }
    );
    assert_eq!(c.inputs, 3);
    assert_eq!(c.io_bytes, IO_BYTES);
}

#[test]
fn programs_the_reducer_cannot_run_are_rejected() {
    let reject = |program: HashReducerProgram| config(&program, 1, MAX_FRAME).unwrap_err();
    assert!(matches!(
        reject(program(
            &[REGION],
            vec![
                agg(Kind::CountDistinct, Some(USER)),
                agg(Kind::CountDistinct, Some(URL))
            ]
        )),
        Unsupported::Invalid(_)
    ));
    // Four sketches do not fit a frame, nor do four text values at their longest; three do.
    assert_eq!(
        reject(program(
            &[REGION],
            vec![agg(Kind::ApproxDistinct, Some(USER)); 4]
        )),
        Unsupported::Config(ConfigError::Invalid(Invalid::RowTooLarge))
    );
    let texts = |n| program(&[REGION], vec![agg(Kind::Min, Some(URL)); n]);
    assert_eq!(
        reject(texts(4)),
        Unsupported::Config(ConfigError::Invalid(Invalid::RowTooLarge))
    );
    assert!(config(&texts(3), 1, MAX_FRAME).is_ok());
    assert_eq!(
        reject(program(&[], vec![agg(Kind::Sum, Some(URL))])),
        Unsupported::NotANumber(URL)
    );
    // As the scans, which sketch only numbers.
    assert_eq!(
        reject(program(
            &[REGION],
            vec![agg(Kind::ApproxDistinct, Some(URL))]
        )),
        Unsupported::NotANumber(URL)
    );
    assert_eq!(
        reject(program(&[9], vec![agg(Kind::CountStar, None)])),
        Unsupported::NoSuchColumn(9)
    );
    assert_eq!(
        reject(program(&[], vec![agg(Kind::Max, Some(9))])),
        Unsupported::NoSuchColumn(9)
    );
    assert!(matches!(
        reject(program(&[], vec![agg(Kind::Sum, None)])),
        Unsupported::Invalid(_)
    ));
    assert!(matches!(
        reject(program(&[REGION; 33], vec![agg(Kind::CountStar, None)])),
        Unsupported::Config(ConfigError::Invalid(_))
    ));
    // A rank must name a COUNT.
    let mut rank_sum = program(&[REGION], vec![agg(Kind::Sum, Some(USER))]);
    (rank_sum.fetch, rank_sum.cut) = (Some(10), Cut::Rank(0));
    assert!(matches!(reject(rank_sum), Unsupported::Config(_)));
}

/// A combiner holds the most groups whose whole allocation fits its budget, planned per group
/// as the reducer's table is.
#[test]
fn a_combiner_is_the_largest_that_fits_its_budget() {
    let count = || vec![agg(Kind::CountStar, None)];
    let sketches = || vec![agg(Kind::ApproxDistinct, Some(USER)); 2];
    let cases = [
        (&[REGION][..], count(), 4 << 20, 8),
        (&[USER, URL], count(), 4 << 20, 64),
        (&[REGION], sketches(), 1 << 20, 1),
    ];
    for (group_by, aggregates, budget, partitions) in cases {
        let s = schema(group_by, &aggregates, &catalog()).unwrap();
        let c = combiner_config(s.clone(), budget, partitions, Route::Key, MAX_FRAME).unwrap();
        assert!(Combiner::bytes_for(&c).unwrap() <= budget);
        let mut more = c.clone();
        more.groups += 1;
        more.key_bytes = key_bytes(&s, more.groups);
        more.sketch_bytes =
            (more.groups * s.sketches() * SKETCH_BYTES).max(2 * s.max_sketch_bytes());
        assert!(Combiner::bytes_for(&more).unwrap() > budget);
        assert_eq!((c.partitions, c.route), (partitions, Route::Key));
        // A smaller frame leaves no less of the budget for groups: not always more, as the
        // table's index doubles at each power of two.
        let small = combiner_config(s.clone(), budget, partitions, Route::Key, 48 << 10).unwrap();
        assert_eq!(small.frame_bytes, 48 << 10);
        assert!(small.groups >= c.groups, "{} < {}", small.groups, c.groups);
        assert!(Combiner::new(c).is_ok());
    }
}

/// A combiner's least table: one group, or the string floor's groups and a longest key on top.
fn least_combiner(s: &Schema) -> usize {
    let c = combiner_config(s.clone(), usize::MAX >> 8, 1, Route::Group, MAX_FRAME).unwrap();
    let groups = match s.string_parts() {
        0 => 1,
        _ => MIN_STRING_GROUPS,
    };
    let least = CombinerConfig {
        groups,
        key_bytes: key_bytes(s, groups),
        sketch_bytes: s.max_sketch_bytes(),
        ..c
    };
    Combiner::bytes_for(&least).unwrap()
}

#[test]
fn a_combiner_budget_below_its_least_table_or_with_no_partitions_is_rejected() {
    let s = schema(&[URL], &[agg(Kind::CountStar, None)], &catalog()).unwrap();
    let least = least_combiner(&s);
    assert_eq!(
        combiner_config(s.clone(), least - 1, 1, Route::Group, MAX_FRAME).unwrap_err(),
        Unsupported::Budget(least)
    );
    assert!(combiner_config(s.clone(), least, 1, Route::Group, MAX_FRAME).is_ok());
    assert_eq!(
        combiner_config(s, 64 << 20, 0, Route::Group, MAX_FRAME).unwrap_err(),
        Unsupported::Config(ConfigError::Invalid(Invalid::Partitions))
    );
}

/// The reducer's schema is the one schema function's, from the program's plan data.
#[test]
fn a_reducer_and_a_scan_derive_the_same_schema() {
    let program = program(&[USER, URL], vec![agg(Kind::Sum, Some(PRICE))]);
    let s = schema(&program.group_by, &program.aggregates, &program.catalog).unwrap();
    assert_eq!(
        format!("{:?}", config(&program, 1, MAX_FRAME).unwrap().schema),
        format!("{s:?}")
    );
}

#[test]
fn folded_aggregates_give_the_schema_of_a_reducers_output() {
    let cases = [
        (vec![REGION], vec![agg(Kind::CountDistinct, Some(USER))]),
        (
            vec![REGION, URL],
            vec![
                agg(Kind::CountStar, None),
                agg(Kind::CountDistinct, Some(URL)),
                agg(Kind::Sum, Some(PRICE)),
            ],
        ),
        (vec![], vec![agg(Kind::CountDistinct, Some(URL))]),
        (
            vec![URL],
            vec![agg(Kind::Max, Some(PRICE)), agg(Kind::Count, Some(USER))],
        ),
    ];
    for (group_by, aggregates) in cases {
        let pairs = schema(&group_by, &aggregates, &catalog()).unwrap();
        let output = schema(&group_by, &folded(&aggregates), &catalog()).unwrap();
        assert_eq!(
            format!("{output:?}"),
            format!("{:?}", pairs.output()),
            "{group_by:?} {aggregates:?}"
        );
    }
}

#[test]
fn a_shared_isolate_divides_the_spill_budget() {
    assert_eq!(shared_spill_budget(16 << 20, 1), 16 << 20);
    assert_eq!(shared_spill_budget(16 << 20, 2), 8 << 20);
    assert_eq!(
        shared_spill_budget(16 << 20, 0),
        16 << 20,
        "no share is the whole isolate"
    );
}

#[test]
fn the_catalog_proves_int32_keys_four_bytes_and_required_columns_count_every_row() {
    let mut catalog = catalog();
    catalog[REGION as usize].max_def = 0;
    catalog[PRICE as usize].max_def = 0;
    let aggregates = [
        agg(Kind::CountStar, None),
        agg(Kind::Sum, Some(PRICE)),
        agg(Kind::Sum, Some(USER)),
        agg(Kind::Max, Some(REGION)),
    ];
    let proofs = |group_by: &[u32]| {
        schema(group_by, &aggregates, &catalog)
            .unwrap()
            .proofs()
            .clone()
    };
    let p = proofs(&[USER, REGION]);
    assert_eq!(p.key_widths, [8, 4], "INT64 and INT32");
    assert_eq!(
        p.nullable_keys, 0b01,
        "UserID may be NULL, RegionID never is"
    );
    let counted = [true, true, false, true];
    assert_eq!(p.counts_rows, counted, "SUM(UserID) may skip rows");
    let counts = [
        agg(Kind::CountDistinct, Some(REGION)),
        agg(Kind::CountStar, None),
        agg(Kind::Count, Some(PRICE)),
    ];
    let pairs = schema(&[USER], &counts, &catalog).unwrap();
    let counted = [false, true, false];
    assert_eq!(pairs.proofs().counts_rows, counted, "only COUNT(*)");
    assert_eq!(pairs.proofs().key_widths, [8, 4], "the value is a key part");
    assert_eq!(pairs.output().proofs().key_widths, [8], "the group's parts");
    assert_eq!(pairs.output().proofs().counts_rows, counted);
    // Statistics that count no NULL clear a key part's mask, which packing checks, but not a
    // COUNT's proof, which nothing would check.
    catalog[USER as usize].null_free = true;
    let p = schema(&[USER, REGION], &aggregates, &catalog)
        .unwrap()
        .proofs()
        .clone();
    assert_eq!(p.nullable_keys, 0, "neither key part may be NULL");
    assert_eq!(p.counts_rows, [true, true, false, true]);
}

#[test]
fn a_family_pads_each_aggregate_to_its_own_place_in_the_union() {
    // A folded COUNT(DISTINCT UserID) and a COUNT(UserID) are alike in the union's schema:
    // each family's is placed where its own aggregate is, not at the first alike.
    let distinct = agg(Kind::CountDistinct, Some(USER));
    let count = agg(Kind::Count, Some(USER));
    let union = vec![distinct, agg(Kind::CountStar, None), count, distinct];
    let place = |aggregates: Vec<AggExpr>| {
        let program = HashReducerProgram {
            emit_aggregates: Some(union.clone()),
            ..program(&[REGION], aggregates)
        };
        let emit = config(&program, 1, MAX_FRAME).unwrap().emit.unwrap();
        assert_eq!(emit.schema.specs()[0], emit.schema.specs()[2]);
        emit.at
    };
    assert_eq!(place(vec![agg(Kind::CountStar, None), count]), [1, 2]);
    assert_eq!(place(vec![distinct, distinct]), [0, 3]);
}
