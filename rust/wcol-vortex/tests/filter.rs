//! A filtered scan lends the rows that the same filter keeps of all rows, and neither reads nor
//! decodes what it need not.

#[path = "support/make.rs"]
mod make;
mod support;

use std::collections::{HashMap, HashSet};

use support::{batches, columns, filtered, footer, Run};
use wcol_data::mask::{each_row, is_set};
use wcol_data::{DictEntries, WcolColumn};
use wcol_predicate::{CmpOp, Literal, Predicate};
use wcol_vortex::{Batch, Counters, Filter, Type};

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
        WcolColumn::Utf8 { .. } | WcolColumn::DictId { .. } => {
            String::from_utf8_lossy(column.text(row)).into_owned()
        }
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
        let typed = columns(&file);
        let all: Vec<usize> = (0..typed.len()).collect();
        let (whole, ..) = read(&file, &all, &Run::default());
        for at in all.iter().copied() {
            // A value of the column itself that few rows have, and so a test of any type.
            let typed = &typed[at];
            let held = whole.iter().skip(700).find_map(|row| row[at].clone());
            let (Some(held), true) = (held, typed.name != "text_binary" && typed.name != "binary")
            else {
                continue;
            };
            let literal = match (held.parse::<i64>(), held.parse::<f64>()) {
                _ if matches!(typed.ty, Type::Utf8) => Literal::Text(held.clone()),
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

#[test]
fn columns_are_read_and_decoded_only_where_a_row_passes() {
    let file = fixture("long");
    let filter = |predicate| Run {
        filter: by(vec![predicate]),
        ..Run::default()
    };
    let (_, pages, tested) = read(&file, &[PAGE], &Run::default());

    // A test that no zone map helps.
    let (rows, reads, counters) = read(&file, &LONG, &filter(like(PAGE, "%no page%", false)));
    assert!(rows.is_empty());
    assert_eq!(
        reads,
        pages + 1,
        "only its segments and its zone map are read"
    );
    assert_eq!(counters.rows_decoded, tested.rows_decoded);
    assert_eq!(counters.batches, 0);

    let (rows, _, counters) = read(&file, &LONG, &filter(int(MINUTE, CmpOp::Eq, 2500)));
    assert_eq!(rows.len(), 60);
    // A block of 1,024 at most for each other column, in the one batch that has any.
    let others = (LONG.len() as u64 - 1) * 1024;
    assert!(counters.rows_decoded <= 8192 + others);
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

/// The columns of `zones`, in order.
const ZONES: [&str; 10] = [
    "number", "big", "unsigned", "nulls", "flag", "float", "text", "long", "cut", "binary",
];

/// Filters of `zones`' columns, and the zones of 8,192 rows that they decode if its zone map says what
/// it can.
fn zone_cases() -> Vec<(Predicate, Vec<u64>)> {
    let at = |name| {
        ZONES
            .iter()
            .position(|&held| held == name)
            .expect("a column")
    };
    let (number, big, unsigned) = (at("number"), at("big"), at("unsigned"));
    let (nulls, flag, float) = (at("nulls"), at("flag"), at("float"));
    let (text, long, binary) = (at("text"), at("long"), at("binary"));
    let cut = "3 a text longer than the 64 bytes that a bound of it is cut to, and the same in each zone 5";
    let word = |column, op, value: &str| compare(column, op, Literal::Text(value.to_owned()));
    let list = |column: usize, values: &[i64], negated| Predicate::In {
        column: column as u32,
        values: values.iter().copied().map(Literal::Int).collect(),
        negated,
    };
    let all = || (0..6).collect();
    vec![
        (int(number, CmpOp::Eq, -1500), vec![1]),
        (int(number, CmpOp::Lt, -500), vec![0, 1]),
        (int(number, CmpOp::GtEq, 2507), vec![5]),
        (int(number, CmpOp::Gt, 2507), vec![]),
        (int(number, CmpOp::NotEq, 0), all()),
        (int(big, CmpOp::GtEq, 4 << 40), vec![4, 5]),
        (int(unsigned, CmpOp::Lt, (1 << 31) + 1000), vec![0]),
        (
            list(unsigned, &[(1 << 31) + 3, (1 << 31) + 3003], false),
            vec![0, 3],
        ),
        (list(unsigned, &[(1 << 31) + 3], true), all()),
        // A zone of no value has no bounds, so it is read.
        (int(nulls, CmpOp::Eq, 30), vec![2, 3]),
        (is_null(nulls, false), all()),
        (is_null(nulls, true), all()),
        (int(flag, CmpOp::Eq, 1), vec![3, 4, 5]),
        // NaN is above every number, and in no bound.
        (compare(float, CmpOp::Gt, Literal::float(5.5)), all()),
        (word(text, CmpOp::Eq, "21"), vec![2]),
        (word(text, CmpOp::Eq, "28"), vec![]),
        (word(text, CmpOp::NotEq, "21"), all()),
        (like(text, "3%", false), vec![3]),
        (like(text, "%3", false), all()),
        (like(text, "3%", true), all()),
        // Its zone map has an encoding that is not read.
        (like(long, "a text%35", false), all()),
        // Its bounds are cut, the greatest to a text above it.
        (word(at("cut"), CmpOp::Eq, cut), vec![3]),
        (like(at("cut"), "3 a text%", false), vec![3]),
        // The second zone's greatest is not known.
        (word(binary, CmpOp::Eq, "\u{3}\u{1}"), vec![1, 3]),
    ]
}

/// A zone that cannot hold a row that passes is not decoded, and no row is lost by it.
#[test]
fn zones_that_cannot_pass_are_not_decoded() {
    let file = fixture("zones");
    let rows = footer(&file, 1 << 16).expect("a footer").rows;
    for (predicate, zones) in zone_cases() {
        let column = predicate.column().expect("of one column") as usize;
        // With no room for a zone map the same rows come, all decoded.
        let (mut kept, mut decoded) = (Vec::new(), Vec::new());
        for memory_bytes in [256 << 20, 0] {
            let whole = footer(&file, 1 << 16).expect("a footer");
            let alone = whole.only(&[column]).expect("a column read");
            let text = ["text", "long", "cut", "binary"].contains(&ZONES[column]);
            let least = alone.least_bytes(1000, usize::MAX).expect("its bytes");
            let run = Run {
                batch_rows: 1000,
                memory_bytes: memory_bytes.max(least + if text { 130_000 } else { 9_000 }),
                filter: by(vec![{
                    let mut alone = predicate.clone();
                    alone.map_columns(&|_| 0);
                    alone
                }]),
                ..Run::default()
            };
            let (rows, _, counters) = read(&file, &[column], &run);
            kept.push(rows);
            decoded.push(counters.rows_decoded);
        }
        assert_eq!(kept[0], kept[1], "{predicate:?}");
        assert_eq!(decoded[1], rows, "{predicate:?}");
        let wanted = zones
            .iter()
            .map(|zone| 8192.min(rows - zone * 8192))
            .sum::<u64>();
        assert_eq!(decoded[0], wanted, "{predicate:?}");
    }
}

/// The bounds of dates, times and decimals are of the numbers they are stored as.
#[test]
fn zones_of_dates_times_and_decimals_are_passed_over() {
    let file = fixture("spans");
    let rows = footer(&file, 1 << 16).expect("a footer").rows;
    for (column, least, empty) in [
        ("day", 500, 0),
        ("time", 20_000_000_000, 0),
        ("at", 100_000_000_000_000, 0),
        // The second zone has no value, and so no bounds.
        ("whole", 100_000_000_000_000_000, 8192),
        ("price", 500, 0),
        ("amount", 100_000_000_000_000, 0),
    ] {
        let listed = columns(&file);
        let at = listed.iter().position(|of| of.name == column);
        let run = Run {
            filter: by(vec![int(0, CmpOp::GtEq, least)]),
            ..Run::default()
        };
        let (kept, _, counters) = read(&file, &[at.expect("a column")], &run);
        assert_eq!(kept.len() as u64, rows - 2 * 8192, "{column}");
        assert_eq!(counters.rows_decoded, rows - 2 * 8192 + empty, "{column}");
    }
}

/// Two zones of 1,024 rows `b`, whose least is the empty text. What the second's greatest holds is
/// empty too, and it is NULL: itself, as a struct, or the text within it.
#[test]
fn a_zone_whose_greatest_is_null_is_read() {
    const ROWS: usize = 1024;
    let bits = |buffer| make::node(make::BOOL, Vec::new(), Vec::new(), &[buffer]);
    let texts = |validity: Vec<make::Fb>, ends: u16, bytes: u16| {
        let ends = make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[ends]);
        let children = std::iter::once(ends).chain(validity).collect();
        // Ends of 32 bits.
        make::node(make::VARBIN, make::message(&[(1, 2)]), children, &[bytes])
    };
    let ends = |ends: &[u32]| -> Vec<u8> { ends.iter().flat_map(|n| n.to_le_bytes()).collect() };
    let first_only: &[u8] = &[1];
    for of_struct in [true, false] {
        // Its buffers: the ends and bytes of both greatest, both least's ends, and bits.
        let buffers = [
            &ends(&[0, 1, 1])[..],
            b"b",
            &ends(&[0, 0, 0]),
            b"",
            first_only,
        ];
        let (outer, inner) = match of_struct {
            true => (vec![bits(4)], Vec::new()),
            false => (Vec::new(), vec![bits(4)]),
        };
        let children = outer.into_iter().chain([texts(inner, 0, 1), bits(4)]);
        let most = make::node(make::FIELDS, Vec::new(), children.collect(), &[]);
        let table = vec![most, texts(Vec::new(), 2, 3)];
        let table = make::node(make::FIELDS, Vec::new(), table, &[]);
        let zones = make::segment(table, &buffers);

        let all: Vec<u32> = (0..=2 * ROWS as u32).collect();
        let rows = make::segment(texts(Vec::new(), 0, 1), &[&ends(&all), &[b'b'; 2 * ROWS]]);
        let mut metadata = vec![1];
        metadata.extend(make::message(&[(1, ROWS as u64)]));
        for name in ["vortex.bounded_max", "vortex.bounded_min"] {
            metadata.extend(make::string(2, &make::string(1, name.as_bytes())));
        }
        let children = make::Fb::Vector(vec![make::flat(2 * ROWS as u64, 0), make::flat(2, 1)]);
        let column = make::layout(make::ZONED, 2 * ROWS as u64, metadata, children);
        let file = make::File::of(make::utf8(), 2 * ROWS as u64, column, vec![rows, zones]).bytes();
        let count = |value: &str| {
            let run = Run {
                filter: by(vec![compare(0, CmpOp::Eq, Literal::Text(value.to_owned()))]),
                ..Run::default()
            };
            let (rows, _, counters) = read(&file, &[0], &run);
            (rows.len(), counters.rows_decoded as usize)
        };
        assert_eq!(
            count("b"),
            (2 * ROWS, 2 * ROWS),
            "of the struct: {of_struct}"
        );
        // The first zone's bounds are read, and the second's say nothing.
        assert_eq!(count("c"), (0, ROWS), "of the struct: {of_struct}");
    }
}

/// A damaged zone map ends in an error, or in rows of the file's, and never in a panic.
#[test]
fn a_damaged_zone_map_is_an_error_or_rows() {
    let mut file = fixture("zones");
    let columns = columns(&file);
    for (predicate, _) in zone_cases() {
        let column = predicate.column().expect("of one column") as usize;
        let run = Run {
            filter: by(vec![{
                let mut alone = predicate.clone();
                alone.map_columns(&|_| 0);
                alone
            }]),
            ..Run::default()
        };
        let (whole, ..) = read(&file, &[column], &run);
        let values: HashSet<&Row> = whole.iter().collect();
        let zones = columns[column].zones.expect("a zone map").segment;
        let (start, len) = (zones.offset as usize, zones.len as usize);
        for at in (start..start + len).step_by(23) {
            file[at] ^= 0xff;
            let mut rows = Vec::new();
            let read = batches(&file, &[column], &run, |batch| rows_of(batch, &mut rows));
            let held = rows.len() <= whole.len() && rows.iter().all(|row| values.contains(row));
            assert!(read.is_err() || held, "{predicate:?}, byte {at}");
            file[at] ^= 0xff;
        }
    }
}

/// A chunk of which no zone can pass is not read, and nor is any other column's there.
#[test]
fn chunks_that_cannot_pass_are_not_read() {
    let file = fixture("long");
    let run = |minute| Run {
        filter: by(vec![int(MINUTE, CmpOp::Eq, minute)]),
        ..Run::default()
    };
    let (rows, reads, counters) = read(&file, &LONG, &run(6000));
    assert_eq!(
        (rows.len(), reads, counters.rows_decoded),
        (0, 1, 0),
        "its zone map"
    );
    let (rows, _, counters) = read(&file, &[MINUTE], &run(2500));
    assert_eq!((rows.len(), counters.rows_decoded), (60, 8192));
}

/// The bound of a top-k passes over zones as a filter does.
#[test]
fn a_bound_passes_over_zones() {
    let file = fixture("zones");
    let run = Run::default();
    let bound = |_: &Batch<'_>| Some(int(0, CmpOp::Lt, -2500));
    let (reads, counters) = filtered(&file, &[0, 1, 2], &run, bound, |_| {}).expect("a scan");
    // The first batch, and a zone map.
    assert_eq!(counters.batches, 1, "{reads} reads");
    assert_eq!(counters.rows_decoded, 3 * 8192);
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

/// Rows that the file holds as places in a dictionary are lent so, and a dictionary keeps its scope
/// for as long as batches have it: whoever remembers what it found of an entry finds it again.
#[test]
fn dictionaries_are_lent_once() {
    let file = fixture("long");
    let run = Run {
        batch_rows: 1000,
        ..Run::default()
    };
    let (mut scopes, mut lent, mut of) = (HashMap::new(), 0, 0);
    batches(&file, &[WORD, PAGE], &run, |batch| {
        of += 2;
        for place in 0..2 {
            let WcolColumn::DictId { dictionary, .. } = batch.column(place) else {
                continue;
            };
            lent += 1;
            let entries = DictEntries::copy(dictionary.as_entries());
            let held = scopes
                .entry((place, batch.scope))
                .or_insert(entries.clone());
            assert!(*held == entries, "a scope has one dictionary");
        }
    })
    .expect("a scan");
    assert!(
        lent > 0 && scopes.len() * 8 < lent,
        "{} scopes of {lent} in {of}",
        scopes.len()
    );
}

/// A dictionary past the most that is lent gives the same rows as their values, filtered or not.
#[test]
fn a_large_dictionary_is_not_lent() {
    for name in ["long", "strings", "zones"] {
        let file = fixture(name);
        let columns = columns(&file);
        let text = |at: &usize| matches!(columns[*at].ty, Type::Utf8 | Type::Binary);
        for at in (0..columns.len()).filter(text) {
            for filter in [
                Filter::default(),
                by(vec![like(0, "%1%", true)]),
                by(vec![is_null(0, true), like(0, "%2%", false)]),
            ] {
                let of = |dictionary_bytes| {
                    let run = Run {
                        dictionary_bytes,
                        filter: filter.clone(),
                        ..Run::default()
                    };
                    let mut lent = 0;
                    let mut rows = Vec::new();
                    batches(&file, &[at], &run, |batch| {
                        lent += usize::from(matches!(batch.column(0), WcolColumn::DictId { .. }));
                        rows_of(batch, &mut rows);
                    })
                    .expect("a scan");
                    (rows, lent)
                };
                let (lent, values) = (of(1 << 30), of(0));
                assert_eq!(values.1, 0);
                assert!(lent.0 == values.0, "{name}, {}", columns[at].name);
            }
        }
    }
}

/// Rows `codes` of a dictionary `a`, NULL and `c`, as an array and as a layout.
fn coded(codes: &[u8]) -> [Vec<u8>; 2] {
    let ends: Vec<u8> = [0_u32, 1, 1, 2]
        .iter()
        .flat_map(|n| n.to_le_bytes())
        .collect();
    let values = |from: u16| {
        let ends = make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[from]);
        let valid = make::node(make::BOOL, Vec::new(), Vec::new(), &[from + 2]);
        make::node(
            make::VARBIN,
            make::message(&[(1, 2)]),
            vec![ends, valid],
            &[from + 1],
        )
    };
    let places = || make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[0]);
    let rows = codes.len() as u64;
    let array = make::node(
        make::DICT,
        make::message(&[(1, 3)]),
        vec![places(), values(1)],
        &[],
    );
    let array = make::segment(array, &[codes, &ends, b"ac", &[0b101]]);
    let of =
        |column, segments| make::File::of(make::nullable_utf8(), rows, column, segments).bytes();
    let children = make::Fb::Vector(vec![make::flat(3, 0), make::flat(rows, 1)]);
    let layout = make::layout(make::DICTIONARY, rows, Vec::new(), children);
    let segments = vec![
        make::segment(values(0), &[&ends, b"ac", &[0b101]]),
        make::segment(places(), &[codes]),
    ];
    [of(make::flat(rows, 0), vec![array]), of(layout, segments)]
}

/// A NULL of a dictionary's is a NULL row, which passes no test but that for NULL.
#[test]
fn a_rows_entry_may_be_null() {
    for file in coded(&[0, 1, 2, 1]) {
        let kept = |filter, dictionary_bytes| {
            let run = Run {
                filter: by(filter),
                dictionary_bytes,
                ..Run::default()
            };
            let (rows, ..) = read(&file, &[0], &run);
            rows.into_iter()
                .map(|mut row| row.remove(0))
                .collect::<Vec<_>>()
        };
        let (a, c) = (Some("a".to_owned()), Some("c".to_owned()));
        for most in [0, 1 << 20] {
            assert_eq!(kept(vec![], most), [a.clone(), None, c.clone(), None]);
            assert_eq!(kept(vec![like(0, "%a%", true)], most), vec![c.clone()]);
            assert_eq!(
                kept(vec![like(0, "%", false)], most),
                [a.clone(), c.clone()]
            );
            assert_eq!(kept(vec![is_null(0, false)], most), [None, None]);
        }
    }
}

#[test]
fn a_code_past_its_dictionary_is_an_error() {
    for file in coded(&[0, 2, 3]) {
        for dictionary_bytes in [0, 1 << 20] {
            let run = Run {
                dictionary_bytes,
                ..Run::default()
            };
            assert!(batches(&file, &[0], &run, |_| {}).is_err());
        }
    }
}

/// What a filter finds of each entry, a byte for each test and one for a bound, is counted.
#[test]
fn what_a_filter_finds_of_a_dictionary_is_counted() {
    let file = &coded(&[0, 2])[0];
    let segment = columns(file)[0].chunks[0].segment;
    let reads = |tests: usize, spare: usize| {
        let run = Run {
            batch_rows: 2,
            memory_bytes: segment.len as usize + 2 * 5 + spare,
            filter: by(vec![like(0, "%a%", false); tests]),
            ..Run::default()
        };
        batches(file, &[0], &run, |_| {}).is_ok()
    };
    // Three entries of an end and a presence each, and two bytes of text.
    let dictionary = 3 * 5 + 2;
    for tests in [0, 1, 2] {
        let least = dictionary + 3 * (tests + 1);
        assert!(
            reads(tests, least) && !reads(tests, least - 1),
            "{tests} tests"
        );
    }
}

/// One dictionary that two segments of places share keeps its scope from the one to the other.
#[test]
fn a_dictionary_of_many_segments_has_one_scope() {
    let ends: Vec<u8> = [0_u32, 1, 2].iter().flat_map(|n| n.to_le_bytes()).collect();
    let places = || make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[0]);
    let values = make::node(make::VARBIN, make::message(&[(1, 2)]), vec![places()], &[1]);
    let segments = vec![
        make::segment(values, &[&ends, b"ab"]),
        make::segment(places(), &[&[0, 1]]),
        make::segment(places(), &[&[1, 0]]),
    ];
    let chunks = make::Fb::Vector(vec![make::flat(2, 1), make::flat(2, 2)]);
    let places = make::layout(make::CHUNKED, 4, Vec::new(), chunks);
    let of = make::Fb::Vector(vec![make::flat(2, 0), places]);
    let column = make::layout(make::DICTIONARY, 4, Vec::new(), of);
    let file = make::File::of(make::utf8(), 4, column, segments).bytes();
    let mut scopes = Vec::new();
    batches(&file, &[0], &Run::default(), |batch| {
        scopes.push(batch.scope)
    })
    .expect("a scan");
    assert!(scopes.len() == 2 && scopes[0] == scopes[1], "{scopes:?}");
}

/// Dictionaries of as many entries one after another, of which a filter must remember nothing from
/// one to the next: a column of four rows for each of `texts`, two entries of a byte in turn.
fn dictionaries(texts: &[&[u8; 2]], layouts: bool) -> Vec<u8> {
    let ends: Vec<u8> = [0_u32, 1, 2].iter().flat_map(|n| n.to_le_bytes()).collect();
    let values = |from: u16| {
        let ends = make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[from]);
        make::node(
            make::VARBIN,
            make::message(&[(1, 2)]),
            vec![ends],
            &[from + 1],
        )
    };
    let places = || make::node(make::PRIMITIVE, Vec::new(), Vec::new(), &[0]);
    let (codes, mut segments, mut chunks) = ([0, 1, 0, 1], Vec::new(), Vec::new());
    for &text in texts {
        let first = segments.len() as u32;
        if layouts {
            segments.push(make::segment(values(0), &[&ends, text]));
            segments.push(make::segment(places(), &[&codes]));
            let of = make::Fb::Vector(vec![make::flat(2, first), make::flat(4, first + 1)]);
            chunks.push(make::layout(make::DICTIONARY, 4, Vec::new(), of));
        } else {
            let children = vec![places(), values(1)];
            let array = make::node(make::DICT, make::message(&[(1, 2)]), children, &[]);
            segments.push(make::segment(array, &[&codes, &ends, text]));
            chunks.push(make::flat(4, first));
        }
    }
    let rows = 4 * texts.len() as u64;
    let column = make::layout(make::CHUNKED, rows, Vec::new(), make::Fb::Vector(chunks));
    make::File::of(make::utf8(), rows, column, segments).bytes()
}

#[test]
fn what_is_found_of_one_dictionary_is_not_held_of_the_next() {
    for layouts in [false, true] {
        let file = dictionaries(&[b"ab", b"ba", b"cd", b"ac"], layouts);
        for rows in [vec![], vec![0..2, 2..7, 7..16, 0..16]] {
            let of = |filter| Run {
                rows: rows.clone(),
                filter,
                ..Run::default()
            };
            let (all, ..) = read(&file, &[0], &of(Filter::default()));
            let (kept, ..) = read(&file, &[0], &of(by(vec![like(0, "a", false)])));
            let a = all.iter().filter(|row| text(row, 0) == Some("a"));
            assert!(kept.iter().eq(a), "layouts: {layouts}, {kept:?}");

            // Whoever reads the batches remembers by their scope, too.
            let mut scopes = HashMap::new();
            batches(&file, &[0], &of(Filter::default()), |batch| {
                let WcolColumn::DictId { dictionary, .. } = batch.column(0) else {
                    panic!("no dictionary");
                };
                let entries = DictEntries::copy(dictionary.as_entries());
                let held = scopes.entry(batch.scope).or_insert(entries.clone());
                assert!(*held == entries, "two dictionaries of one scope");
            })
            .expect("a scan");
            assert!(scopes.len() >= 4);
        }
    }
}
