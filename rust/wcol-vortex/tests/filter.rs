//! A filtered scan lends the rows that the same filter keeps of all rows, and neither reads nor
//! decodes what it need not.

mod support;

use support::{batches, filtered, footer, Run};
use wcol_data::mask::{each_row, is_set};
use wcol_data::WcolColumn;
use wcol_predicate::{CmpOp, Literal, Predicate};
use wcol_vortex::{Batch, Counters, Filter};

fn fixture(name: &str) -> Vec<u8> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    std::fs::read(format!("{dir}/{name}.vortex")).expect("the fixture")
}

/// A row's values, as text: an integer, a float's bits, or text itself. `None` for NULL.
type Row = Vec<Option<String>>;

fn value(column: &WcolColumn<'_>, row: usize) -> Option<String> {
    (column.present()[row] != 0).then(|| match column {
        WcolColumn::I64 { values, .. } => values.get(row).to_string(),
        WcolColumn::F64 { values, .. } => values.get(row).to_string(),
        WcolColumn::Utf8 { .. } => String::from_utf8_lossy(column.text(row)).into_owned(),
        WcolColumn::DictId { .. } => unreachable!("the scanner lends no dictionary ids"),
    })
}

/// The rows a batch's selection leaves.
fn rows_of(batch: &Batch<'_>, rows: &mut Vec<Row>) {
    let columns: Vec<_> = batch.columns().collect();
    each_row(batch.rows, batch.selection, |row| {
        rows.push(columns.iter().map(|column| value(column, row)).collect());
    });
}

fn read(file: &[u8], columns: &[usize], run: &Run) -> (Vec<Row>, usize, Counters) {
    let mut rows = Vec::new();
    let (reads, counters) = filtered(
        file,
        columns,
        run,
        |_| None,
        |batch| rows_of(batch, &mut rows),
    )
    .expect("a scan");
    (rows, reads, counters)
}

fn by(predicates: Vec<Predicate>) -> Filter {
    Filter {
        predicates,
        tested_only: Vec::new(),
    }
}

fn compare(column: usize, op: CmpOp, value: Literal) -> Predicate {
    let column = column as u32;
    Predicate::Compare { column, op, value }
}

fn int(column: usize, op: CmpOp, value: i64) -> Predicate {
    compare(column, op, Literal::Int(value))
}

fn like(column: usize, pattern: &str, negated: bool) -> Predicate {
    Predicate::Like {
        column: column as u32,
        pattern: pattern.to_owned(),
        negated,
    }
}

fn is_null(column: usize, negated: bool) -> Predicate {
    let column = column as u32;
    Predicate::IsNull { column, negated }
}

/// A filter, and the same of a row read whole.
type Case = (Vec<Predicate>, Box<dyn Fn(&Row) -> bool>);

fn number(row: &Row, at: usize) -> Option<i64> {
    row[at].as_ref().map(|held| held.parse().expect("a number"))
}

fn text(row: &Row, at: usize) -> Option<&str> {
    row[at].as_deref()
}

/// The columns of `long`, in order.
const MINUTE: usize = 0;
const DAY: usize = 1;
const CODE: usize = 2;
const AMOUNT: usize = 3;
const PRICE: usize = 4;
const PAID: usize = 5;
const WORD: usize = 6;
const PAGE: usize = 7;
const LONG: [usize; 8] = [MINUTE, DAY, CODE, AMOUNT, PRICE, PAID, WORD, PAGE];

fn cases() -> Vec<Case> {
    fn case(predicates: Vec<Predicate>, keeps: impl Fn(&Row) -> bool + 'static) -> Case {
        (predicates, Box::new(keeps))
    }
    let float = |op, value| compare(PRICE, op, Literal::float(value));
    let word = |op, value: &str| compare(WORD, op, Literal::Text(value.to_owned()));
    vec![
        case(vec![], |_| true),
        case(vec![int(MINUTE, CmpOp::Eq, 2500)], |row| {
            number(row, MINUTE) == Some(2500)
        }),
        case(vec![int(CODE, CmpOp::NotEq, 7)], |row| {
            number(row, CODE).is_some_and(|code| code != 7)
        }),
        case(
            vec![
                int(CODE, CmpOp::Lt, 10),
                int(DAY, CmpOp::GtEq, 15_012),
                like(PAGE, "%99%", false),
            ],
            |row| {
                number(row, CODE).is_some_and(|code| code < 10)
                    && number(row, DAY) >= Some(15_012)
                    && text(row, PAGE).is_some_and(|page| page.contains("99"))
            },
        ),
        case(vec![like(PAGE, "%99%", true), is_null(WORD, true)], |row| {
            text(row, PAGE).is_some_and(|page| !page.contains("99")) && text(row, WORD).is_some()
        }),
        case(vec![is_null(PAID, false), word(CmpOp::Eq, "one")], |row| {
            row[PAID].is_none() && text(row, WORD) == Some("one")
        }),
        case(vec![float(CmpOp::Gt, 0.9), word(CmpOp::NotEq, "")], |row| {
            let price = row[PRICE].as_ref();
            price.is_some_and(|price| price.parse::<f64>().is_ok_and(|price| price > 0.9))
                && text(row, WORD).is_some_and(|word| !word.is_empty())
        }),
        case(vec![int(MINUTE, CmpOp::Lt, 0)], |_| false),
        // All pass.
        case(vec![int(MINUTE, CmpOp::GtEq, 0)], |_| true),
    ]
}

#[test]
fn the_rows_lent_are_those_of_all_that_pass() {
    let file = fixture("long");
    // Rows of which every case but one keeps some.
    let (at_once, cut) = (
        vec![120_001..160_000; 1],
        vec![120_001..150_007, 150_007..160_000],
    );
    let run = Run {
        rows: at_once.clone(),
        ..Run::default()
    };
    let (all, ..) = read(&file, &LONG, &run);
    for (predicates, keeps) in cases() {
        let wanted: Vec<&Row> = all.iter().filter(|row| keeps(row)).collect();
        for batch_rows in [8192, 1000] {
            for rows in [at_once.clone(), cut.clone()] {
                let run = Run {
                    batch_rows,
                    rows,
                    filter: by(predicates.clone()),
                    ..Run::default()
                };
                let (kept, ..) = read(&file, &LONG, &run);
                assert!(kept.iter().eq(wanted.iter().copied()), "{predicates:?}");
            }
        }
    }
}

/// Every encoding, its rows kept by another column's test: some here and there, and far apart.
#[test]
fn rows_of_every_encoding_are_decoded_alone() {
    for name in ["numbers", "strings", "fsst", "small"] {
        let file = fixture(name);
        let columns = footer(&file, 1 << 16).expect("a footer").columns.len();
        let all: Vec<usize> = (0..columns).collect();
        let (whole, ..) = read(&file, &all, &Run::default());
        for at in all.iter().copied() {
            // A value of the column itself that few rows have, and so a test of any type.
            let typed = &footer(&file, 1 << 16).expect("a footer").columns[at];
            let held = whole.iter().skip(700).find_map(|row| row[at].clone());
            let (Some(held), true) = (held, typed.name != "text_binary" && typed.name != "binary")
            else {
                continue;
            };
            let literal = match (held.parse::<i64>(), held.parse::<f64>()) {
                _ if matches!(typed.ty, wcol_vortex::Type::Utf8) => Literal::Text(held.clone()),
                (Ok(held), _) => Literal::Int(held),
                (_, Ok(held)) => Literal::float(held),
                _ => panic!("{held}: no value"),
            };
            let wanted = whole.iter().filter(|row| row[at].as_ref() == Some(&held));
            let run = Run {
                filter: by(vec![compare(at, CmpOp::Eq, literal)]),
                ..Run::default()
            };
            let (kept, ..) = read(&file, &all, &run);
            assert!(kept.iter().eq(wanted), "{name}: {} = {held}", typed.name);
        }
    }
}

/// `minute` ascends, so one chunk of its column holds the rows, if any.
#[test]
fn columns_are_read_and_decoded_only_where_a_row_passes() {
    let file = fixture("long");
    let filter = |minute| Run {
        filter: by(vec![int(MINUTE, CmpOp::Eq, minute)]),
        ..Run::default()
    };
    let (_, minutes, tested) = read(&file, &[MINUTE], &Run::default());

    let (rows, reads, counters) = read(&file, &LONG, &filter(-1));
    assert!(rows.is_empty());
    assert_eq!(reads, minutes, "no other column's segment is read");
    assert_eq!(counters.rows_decoded, tested.rows_decoded);
    assert_eq!(counters.batches, 0);

    let (rows, _, counters) = read(&file, &LONG, &filter(2500));
    assert_eq!(rows.len(), 60);
    // A block of 1,024 at most for each other column, in the one batch that has any.
    let others = (LONG.len() as u64 - 1) * 1024;
    assert!(counters.rows_decoded - tested.rows_decoded <= others);
    assert_eq!(counters.batches, 1);
}

/// The second test's column is decoded only where the first left a row, and a test of text is last.
#[test]
fn a_test_is_made_of_the_rows_that_those_before_it_left() {
    let file = fixture("long");
    let run = Run {
        filter: by(vec![like(PAGE, "%9%", false), int(MINUTE, CmpOp::Eq, 2500)]),
        ..Run::default()
    };
    let (.., counters) = read(&file, &LONG, &run);
    let (.., minutes) = read(&file, &[MINUTE], &Run::default());
    let others = (LONG.len() as u64 - 1) * 1024;
    assert!(counters.rows_decoded <= minutes.rows_decoded + others);
}

#[test]
fn a_column_read_for_its_predicates_alone_is_not_lent() {
    let file = fixture("long");
    let mut tested_only = vec![false; 8];
    tested_only[PAGE] = true;
    let run = Run {
        filter: Filter {
            predicates: vec![like(PAGE, "%99%", false)],
            tested_only,
        },
        ..Run::default()
    };
    let (kept, ..) = read(&file, &LONG, &run);
    assert!(!kept.is_empty() && kept.iter().all(|row| row.len() == 7));
}

/// A batch whose text does not fit is halved, from its first test on.
#[test]
fn a_filtered_batch_that_does_not_fit_is_halved() {
    let file = fixture("strings");
    let urls = [4, 6];
    let filter = by(vec![like(0, "%a%", false)]);
    let wide = Run {
        filter: filter.clone(),
        ..Run::default()
    };
    let narrow = Run {
        filter,
        text_bytes: 20_000,
        ..Run::default()
    };
    let (wanted, ..) = read(&file, &urls, &wide);
    let (kept, _, counters) = read(&file, &urls, &narrow);
    assert_eq!(kept, wanted);
    assert!(counters.batches > 2, "{counters:?}");
}

/// A bound, as a top-k gives: it may only rise, and replaces the one before.
#[test]
fn a_bound_drops_rows_from_the_next_batch_on() {
    let file = fixture("long");
    for (filter, column) in [
        (vec![], AMOUNT),
        (vec![int(AMOUNT, CmpOp::NotEq, 0)], AMOUNT),
        (vec![like(PAGE, "%9%", false)], MINUTE),
    ] {
        let unbounded = Run {
            filter: by(filter),
            ..Run::default()
        };
        let (all, ..) = read(&file, &LONG, &unbounded);
        let most = all.iter().filter_map(|row| number(row, column)).max();
        let (mut best, mut seen, mut lent) = (None, Vec::new(), 0);
        let of = |batch: &Batch<'_>| {
            let values = batch.column(column);
            let mut best = None;
            each_row(batch.rows, batch.selection, |row| {
                best = best.max(value(&values, row).map(|held| held.parse::<i64>().expect("one")));
            });
            best
        };
        let bound = |batch: &Batch<'_>| {
            best = best.max(of(batch));
            best.map(|best| int(column, CmpOp::Gt, best))
        };
        filtered(&file, &LONG, &unbounded, bound, |batch| {
            lent += batch.selection.map_or(batch.rows, |mask| {
                (0..batch.rows).filter(|&row| is_set(mask, row)).count()
            });
            seen.push(of(batch));
        })
        .expect("a scan");
        assert_eq!(seen.iter().copied().max(), Some(most));
        assert!(
            seen.windows(2).skip(1).all(|pair| pair[0] < pair[1]),
            "{seen:?}"
        );
        assert!(lent < all.len());
    }
}

#[test]
fn a_predicate_that_no_kernel_tests_is_an_error() {
    let file = fixture("long");
    let run = Run {
        filter: by(vec![Predicate::Or(vec![vec![int(MINUTE, CmpOp::Eq, 1)]])]),
        ..Run::default()
    };
    assert!(batches(&file, &LONG, &run, |_| {}).is_err());
}
