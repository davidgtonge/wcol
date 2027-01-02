//! Joins whose small side a filter cuts, over integer keys of every kind: the large side's scans may
//! drop the rows of keys that it lacks first, and the answer is still the join's.

#[path = "../common/temp.rs"]
mod temp;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use temp::TempPath;
use wcol::query::{Limits, Query, Table, Tables};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_host::run_native::{Executor, Threads};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

const BIG_ROWS: i64 = 400_000;
/// The keys from 0 that `big` draws from and `small` has: most of `small`'s are more than a list's.
const KEYS: i64 = 160_000;
const BATCH: usize = 8_192;
const THREADS: usize = 2;

/// `key` and a value of each row, which [`write`] gives a text too: whether the value is odd.
type Rows = Vec<(Option<i64>, i64)>;

fn write(path: &Path, rows: &Rows) {
    let column = |name: &str, optional, physical, logical| ParquetSinkColumn {
        name: name.into(),
        optional,
        physical,
        type_length: 0,
        logical,
        field_id: None,
    };
    let schema = vec![
        column("k", true, PhysicalType::Int64, Logical::None),
        column("v", false, PhysicalType::Int64, Logical::None),
        column("t", false, PhysicalType::ByteArray, Logical::String),
    ];
    let mut encode = ParquetEncode::open_typed(schema, ParquetEncodeConfig::default()).unwrap();
    let mut file = Vec::new();
    for rows in rows.chunks(BATCH) {
        let keys = rows.iter().map(|(key, _)| key.unwrap_or(0)).collect();
        let present = rows.iter().map(|(key, _)| u8::from(key.is_some()));
        let values = rows.iter().map(|(_, value)| *value).collect();
        let texts = rows
            .iter()
            .map(|(_, value)| ["even", "odd"][(value & 1) as usize]);
        let ends = [0].into_iter().chain(texts.clone().scan(0, |end, text| {
            *end += text.len() as u32;
            Some(*end)
        }));
        let columns = vec![
            OwnedColumn::i64(0, keys, present.collect()),
            OwnedColumn::i64(1, values, vec![1; rows.len()]),
            OwnedColumn::utf8(
                2,
                ends.collect(),
                texts.collect::<String>().into(),
                vec![1; rows.len()],
            ),
        ];
        encode
            .push_rows(&OwnedWcolBatch::of_columns(columns).unwrap())
            .unwrap();
        encode.take_output(&mut file);
    }
    encode.finish_file().unwrap();
    encode.take_output(&mut file);
    std::fs::write(path, file).unwrap();
}

/// The keys `least + i * step`, of `big`'s rows and `small`'s, and every 50th row's NULL. Each of
/// `small`'s keys comes once, or if `repeated` some come twice.
fn tables(least: i64, step: i64, repeated: bool) -> (Rows, Rows) {
    let key = |at: i64, i: i64| (at % 50 != 7).then(|| least + i * step);
    let big = (0..BIG_ROWS).map(|row| (key(row, row * 7_919 % KEYS), row % 1_000));
    let small = (0..KEYS).map(|row| (key(row, row), row % 10));
    let again = (0..if repeated { 100 } else { 0 }).map(|row| (key(row, row), row % 10));
    (big.collect(), small.chain(again).collect())
}

/// `SELECT COUNT(*), SUM(big.v)` over `big` joined as `sql` says to the rows of `small` whose `v` is
/// less than `less`: how the join takes the number of matches a row has.
struct Case {
    name: &'static str,
    from: &'static str,
    times: fn(key: Option<i64>, matches: u64, side: Side) -> u64,
}

/// What `small` is to the join.
#[derive(Clone, Copy)]
struct Side {
    is_empty: bool,
    has_null: bool,
}

const CASES: [Case; 8] = [
    Case {
        name: "INNER",
        from: "big JOIN small ON big.k = small.k WHERE small.v < {}",
        times: |_, matches, _| matches,
    },
    // Without a NULL key, and where none is repeated, a scan of `big` may look each row's up.
    Case {
        name: "INNER, of its keys",
        from: "big JOIN small ON big.k = small.k WHERE small.v < {} AND small.k IS NOT NULL",
        times: |_, matches, _| matches,
    },
    Case {
        name: "LEFT",
        from: "big LEFT JOIN (SELECT k FROM small WHERE v < {}) AS s ON big.k = s.k",
        times: |_, matches, _| matches.max(1),
    },
    Case {
        name: "SEMI",
        from: "big SEMI JOIN (SELECT k FROM small WHERE v < {}) AS s ON big.k = s.k",
        times: |_, matches, _| matches.min(1),
    },
    Case {
        name: "ANTI",
        from: "big ANTI JOIN (SELECT k FROM small WHERE v < {}) AS s ON big.k = s.k",
        times: |_, matches, _| u64::from(matches == 0),
    },
    Case {
        name: "EXISTS",
        from: "big WHERE EXISTS (SELECT 1 FROM small WHERE small.k = big.k AND small.v < {})",
        times: |_, matches, _| matches.min(1),
    },
    Case {
        name: "NOT EXISTS",
        from: "big WHERE NOT EXISTS (SELECT 1 FROM small WHERE small.k = big.k AND small.v < {})",
        times: |_, matches, _| u64::from(matches == 0),
    },
    Case {
        name: "NOT IN",
        from: "big WHERE big.k NOT IN (SELECT small.k FROM small WHERE small.v < {})",
        times: |key, matches, side| {
            let known = key.is_some() && !side.has_null;
            u64::from(side.is_empty || matches == 0 && known)
        },
    },
];

/// Of keys below 0 and above, at either end of 64 bits, near each other and far apart, of a small
/// side with and without repeated ones, and of filters that keep most, some and none of it; where
/// memory holds the keys it keeps as bits, and where it has no room for them.
#[test]
fn a_filtered_sides_keys_drop_no_row_that_a_join_keeps() {
    let keys = [
        (1, 1, false),
        (-KEYS / 2, 1, true),
        (i64::MIN, 3, false),
        (i64::MAX - (KEYS - 1) * 3, 3, true),
        (-KEYS * 200, 400, false),
        (i64::MIN, i64::MAX / KEYS, false),
    ];
    std::thread::scope(|scope| {
        for (at, (least, step, repeated)) in keys.into_iter().enumerate() {
            scope.spawn(move || answers_are_the_joins(at, least, step, repeated));
        }
    });
}

/// Every one of [`CASES`] over the files numbered `at`, of [`tables`] of `least`, `step` and
/// `repeated`.
fn answers_are_the_joins(at: usize, least: i64, step: i64, repeated: bool) {
    let (big, small) = tables(least, step, repeated);
    let [big_path, small_path] =
        ["big", "small"].map(|name| TempPath::new(&format!("joined-{at}-{name}.parquet")));
    write(&big_path, &big);
    write(&small_path, &small);
    let named = |name, path: &TempPath| Table::new(name, vec![path.to_path_buf()]);
    let tables = vec![named("big", &big_path), named("small", &small_path)];
    let tables = Arc::new(Tables::open(tables).unwrap());
    // The rows without a key have a 7.
    for less in [8, 5, 1, 0] {
        let mut matches = BTreeMap::<i64, u64>::new();
        let kept = || small.iter().filter(|(_, value)| *value < less);
        for key in kept().filter_map(|(key, _)| *key) {
            *matches.entry(key).or_default() += 1;
        }
        let side = Side {
            is_empty: kept().next().is_none(),
            has_null: kept().any(|(key, _)| key.is_none()),
        };
        for case in &CASES {
            let times = |key: Option<i64>| {
                let matches = key.and_then(|key| matches.get(&key));
                (case.times)(key, matches.copied().unwrap_or(0), side)
            };
            let (rows, sum) = (big.iter()).fold((0, 0), |(rows, sum), (key, value)| {
                (rows + times(*key), sum + times(*key) * *value as u64)
            });
            let from = case.from.replace("{}", &less.to_string());
            let sql = format!("SELECT COUNT(*), COALESCE(SUM(big.v), 0) FROM {from}");
            for memory in [1 << 30, 48 << 20] {
                let query = Query::new(
                    Arc::clone(&tables),
                    &*sql,
                    Limits::new(THREADS as u32, memory),
                );
                let ran = query.json(0, Executor::Threads(Threads::new(THREADS)));
                // No row is kept, which a query of its own can say sooner.
                if case.name == "NOT IN" && side.has_null {
                    assert!(ran.is_err(), "{sql}");
                    continue;
                }
                let ran = ran.unwrap_or_else(|error| panic!("{sql}: {error}"));
                let answer: serde_json::Value = serde_json::from_str(&ran.json).unwrap();
                let case = (case.name, least, step, less, memory);
                assert_eq!(answer["rows"], serde_json::json!([[rows, sum]]), "{case:?}");
            }
        }
    }
}

/// A side of which no row is kept has columns of its own types still, for the query to ask of them
/// what it would of any row's.
#[test]
fn a_side_of_no_rows_has_columns_of_their_own_types() {
    let (big, small) = tables(1, 1, false);
    let [big_path, small_path] =
        ["big", "small"].map(|name| TempPath::new(&format!("unkept-{name}.parquet")));
    write(&big_path, &big);
    write(&small_path, &small);
    let named = |name, path: &TempPath| Table::new(name, vec![path.to_path_buf()]);
    let tables = vec![named("big", &big_path), named("small", &small_path)];
    let tables = Arc::new(Tables::open(tables).unwrap());
    let sql = "SELECT COUNT(*), SUM(CASE WHEN small.t = 'even' THEN 1 ELSE 0 END), MAX(small.t) \
               FROM big JOIN small ON big.k = small.k WHERE small.v < 0";
    let query = Query::new(tables, sql, Limits::new(THREADS as u32, 1 << 30));
    let ran = query.json(0, Executor::Threads(Threads::new(THREADS)));
    let answer: serde_json::Value = serde_json::from_str(&ran.unwrap().json).unwrap();
    assert_eq!(answer["rows"], serde_json::json!([[0, null, null]]));
}

/// Each of `big`'s keys comes eight times, so a grouped join's rows are grouped by it first
/// (`plan/sql_parser/group_first.rs`): as many of `small`'s rows as have a key meet its group, and
/// the rows of no key, or of one that the other side lacks, none.
#[test]
fn groups_made_before_a_join_add_up_to_those_of_its_rows() {
    const BIG_KEYS: i64 = KEYS / 4;
    let value = |row: i64| (row * 31 % 2_001) - 1_000;
    let key = |row: i64, of: i64| (row % 50 != 7).then_some(row * 7_919 % of);
    let big: Rows = (0..BIG_ROWS)
        .map(|row| (key(row, BIG_KEYS), value(row)))
        .collect();
    // From the middle of `big`'s keys on, and some of them twice.
    let least = BIG_KEYS / 2;
    let small = (0..KEYS)
        .chain(0..1_000)
        .map(|row| (key(row, KEYS).map(|key| key + least), row % 10));
    let small: Rows = small.collect();
    let [big_path, small_path] =
        ["big", "small"].map(|name| TempPath::new(&format!("grouped-{name}.parquet")));
    write(&big_path, &big);
    write(&small_path, &small);
    let named = |name, path: &TempPath| Table::new(name, vec![path.to_path_buf()]);
    let tables = vec![named("big", &big_path), named("small", &small_path)];
    let tables = Arc::new(Tables::open(tables).unwrap());

    let mut of_key = BTreeMap::<i64, Vec<i64>>::new();
    for (key, value) in &big {
        of_key.entry(key.unwrap_or(-1)).or_default().push(*value);
    }
    for join in ["JOIN", "LEFT JOIN"] {
        let mut groups = BTreeMap::<i64, Vec<i64>>::new();
        for (key, group) in &small {
            let found = key.and_then(|key| of_key.get(&key));
            if found.is_some() || join == "LEFT JOIN" {
                let values = &mut groups.entry(*group).or_default();
                values.extend(found.into_iter().flatten());
            }
        }
        let rows = groups.iter().map(|(group, values)| {
            serde_json::json!([
                group,
                values.len(),
                values.iter().sum::<i64>(),
                values.iter().min(),
                values.iter().max(),
            ])
        });
        let expected = serde_json::Value::Array(rows.collect());
        let sql = format!(
            "SELECT small.v, COUNT(big.v), SUM(big.v), MIN(big.v), MAX(big.v) \
             FROM small {join} big ON small.k = big.k GROUP BY small.v ORDER BY small.v"
        );
        let answers = |sql: &str, expected: &serde_json::Value| {
            for memory in [1 << 30, 48 << 20] {
                let limits = Limits::new(THREADS as u32, memory);
                let query = Query::new(Arc::clone(&tables), sql, limits);
                let ran = query.json(0, Executor::Threads(Threads::new(THREADS)));
                let ran = ran.unwrap_or_else(|error| panic!("{sql}: {error}"));
                let answer: serde_json::Value = serde_json::from_str(&ran.json).unwrap();
                assert_eq!(answer["rows"], *expected, "{sql}, {memory} bytes");
            }
        };
        answers(&sql, &expected);

        // A part of all the rows, which the groups add up to (`plan/sql_parser/groups_once.rs`).
        let all: usize = groups.values().map(Vec::len).sum();
        let many = groups.iter().filter(|(_, values)| values.len() * 10 > all);
        let many = many.map(|(group, values)| serde_json::json!([group, values.len()]));
        let from = format!("FROM small {join} big ON small.k = big.k");
        let sql = format!(
            "SELECT small.v, COUNT(big.v) AS n {from} GROUP BY small.v \
             HAVING COUNT(big.v) * 10 > (SELECT COUNT(big.v) {from}) ORDER BY small.v"
        );
        answers(&sql, &many.collect());
    }
}
