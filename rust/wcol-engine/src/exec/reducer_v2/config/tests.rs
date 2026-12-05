use wcol_reducer_v2::pwcl::{self, Cursor};
use wcol_reducer_v2::Invalid;

use super::*;
use crate::exec::partial_state_to_wcs_bytes;
use crate::ops::query::batch::BatchQuery;
use crate::ops::query::SelectionMask;
use crate::program::types::{AggExpr, AggKind as Kind};
use crate::stream::OwnedWcolBatch;

const URL: u32 = 0;
const REGION: u32 = 1;
const USER: u32 = 2;
const PRICE: u32 = 3;
const ROWS: usize = 300;

fn column(name: &str, kind: ColumnKind, physical: i32) -> CatalogColumn {
    CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    }
}

/// ClickBench's column types: a text URL, an INT32 region, an INT64 user, and a DOUBLE.
fn catalog() -> Vec<CatalogColumn> {
    vec![
        column("URL", ColumnKind::Text, 6),
        column("RegionID", ColumnKind::Number, 1),
        column("UserID", ColumnKind::Number, 2),
        column("Price", ColumnKind::Number, 5),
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
        rank: None,
        group_budget: 0,
        spill: Some((16 << 20, 0)),
    }
}

/// The partials a scan's partial aggregate sends for `program`, over rows with NULLs in every
/// column.
fn engine_partials(program: &HashReducerProgram) -> Vec<u8> {
    let aggregates = to_ir::aggregates(&program.aggregates).unwrap();
    let mut query = BatchQuery::from_ir(
        &[],
        &program.group_by,
        &aggregates,
        None,
        0,
        false,
        &program.catalog,
    )
    .unwrap();
    let present = |row: usize, every: usize| u8::from(!row.is_multiple_of(every));
    let (mut offsets, mut bytes) = (vec![0u32], Vec::new());
    for row in 0..ROWS {
        bytes.extend_from_slice(format!("https://example.com/{}", row % 23).as_bytes());
        offsets.push(bytes.len() as u32);
    }
    let mut batch = OwnedWcolBatch::empty();
    batch.push_utf8_column(
        URL,
        offsets,
        bytes,
        (0..ROWS).map(|r| present(r, 17)).collect(),
    );
    batch.push_i64_column(
        REGION,
        (0..ROWS).map(|r| (r % 7) as i64 - 3).collect(),
        (0..ROWS).map(|r| present(r, 13)).collect(),
    );
    batch.push_i64_column(
        USER,
        (0..ROWS).map(|r| (r % 5) as i64 * 1_000_000_007).collect(),
        (0..ROWS).map(|r| present(r, 11)).collect(),
    );
    batch.push_f64_column(
        PRICE,
        (0..ROWS).map(|r| (r % 9) as f64 / 4.0 - 1.0).collect(),
        (0..ROWS).map(|r| present(r, 19)).collect(),
    );
    batch.set_row_count(ROWS).unwrap();
    let mut cols = Vec::new();
    let view = batch.view_with(&mut cols);
    query.consume(&view, &SelectionMask::all(ROWS)).unwrap();
    partial_state_to_wcs_bytes(&query.finish_partial_state()).unwrap()
}

#[test]
fn the_config_decodes_the_engines_partials_for_every_clickbench_shape() {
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
    ];
    for program in &shapes {
        let config = config(program, 1).unwrap();
        let payload = engine_partials(program);
        let mut cursor = Cursor::new(&config.schema).unwrap();
        let header = pwcl::open(&payload, &config.schema, &mut cursor)
            .unwrap_or_else(|e| panic!("{e:?} for {program:?}"));
        assert!(header.rows > 0, "{program:?}");
        assert_eq!(header.passed_rows, ROWS as u64, "{program:?}");
        // Values' types are checked only as rows decode.
        let n = header.rows;
        let mut key_offsets = vec![0; n + 1];
        let mut keys = vec![0; n * config.schema.max_key_bytes()];
        let mut out = vec![0; n * config.schema.row_words()];
        pwcl::decode_rows(
            &payload,
            &config.schema,
            &mut cursor,
            0..n,
            &mut key_offsets,
            &mut keys,
            &mut out,
        )
        .unwrap_or_else(|e| panic!("{e:?} for {program:?}"));
    }
}

#[test]
fn a_count_distinct_counts_its_column_as_the_last_key_part_hashed_when_the_scans_hash_it() {
    let distinct = |group_by: &[u32], column| {
        let program = program(group_by, vec![agg(Kind::CountDistinct, Some(column))]);
        config(&program, 1).unwrap().schema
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
        pwcl::COUNT_DISTINCT,
        "the engine's kind tag"
    );
}

#[test]
fn the_table_is_the_largest_that_fits_the_shared_target() {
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
        let c = config(&program, share).unwrap();
        let s = &c.schema;
        let table = |groups, keys, sketches| {
            table::bytes_for(groups, keys, sketches, s.row_words()).unwrap()
        };
        assert!(table(c.groups, c.key_bytes, c.sketch_bytes) <= target);
        let strings = if s.string_parts() > 0 {
            STRING_KEY_BYTES
        } else {
            0
        };
        let per_group = s.key_fixed() + strings;
        let next_keys = ((c.groups + 1) * per_group).max(s.max_key_bytes());
        // Each group plans 1 KiB a sketch.
        let next_sketches =
            ((c.groups + 1) * s.sketches() * SKETCH_BYTES).max(s.max_sketch_bytes());
        assert!(table(c.groups + 1, next_keys, next_sketches) > target);
        assert!(c.key_bytes >= s.max_key_bytes() && c.sketch_bytes >= s.max_sketch_bytes());
        assert_eq!(c.sketch_bytes > 0, s.sketches() > 0);
        assert!(Reducer::new(c).is_ok());
    }
}

#[test]
fn a_tiny_target_gets_the_engines_floor_which_holds_the_longest_keys() {
    let mut program = program(&[URL], vec![agg(Kind::CountStar, None)]);
    program.spill = Some((1, 0));
    let c = config(&program, 8).unwrap();
    assert!(c.groups > 1);
    assert_eq!(c.key_bytes, c.schema.max_key_bytes());
    let row_words = c.schema.row_words();
    let table = table::bytes_for(c.groups, c.key_bytes, c.sketch_bytes, row_words).unwrap();
    assert!(table <= MIN_TARGET as usize);
}

#[test]
fn the_limit_and_sizes_come_from_the_program() {
    let mut program = program(&[REGION], vec![agg(Kind::CountStar, None)]);
    (program.skip, program.fetch, program.rank) = (5, Some(10), Some(0));
    let c = config(&program, 1).unwrap();
    assert_eq!(
        c.limit,
        Limit {
            skip: 5,
            fetch: Some(10),
            rank: Some(0)
        }
    );
    assert_eq!(c.inputs, 3);
    assert_eq!(c.stream_bytes, MAX_FRAME);
    assert_eq!(c.io_bytes, IO_BYTES);
}

#[test]
fn programs_v2_cannot_run_are_rejected() {
    let reject = |program: HashReducerProgram| config(&program, 1).unwrap_err();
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
    // Four sketches do not fit a frame; the engine keeps them.
    assert_eq!(
        reject(program(
            &[REGION],
            vec![agg(Kind::ApproxDistinct, Some(USER)); 4]
        )),
        Unsupported::Config(ConfigError::Invalid(Invalid::RowTooLarge))
    );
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
    let mut spill_off = program(&[REGION], vec![agg(Kind::CountStar, None)]);
    spill_off.spill = None;
    assert_eq!(reject(spill_off), Unsupported::SpillOff);
    // A rank must name a COUNT.
    let mut rank_sum = program(&[REGION], vec![agg(Kind::Sum, Some(USER))]);
    (rank_sum.fetch, rank_sum.rank) = (Some(10), Some(0));
    assert!(matches!(reject(rank_sum), Unsupported::Config(_)));
}
