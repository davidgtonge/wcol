//! Joins whose small side a filter cuts, over integer keys of every kind: the large side's scans may
//! drop the rows of keys that it lacks first, and the answer is still the join's.

#[path = "../common/temp.rs"]
mod temp;

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use temp::TempPath;
use wcol::export::Target;
use wcol::query::{Limits, Query, Table, Tables};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_host::run_native::{Executor, Order, Threads};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

const BIG_ROWS: i64 = 400_000;
/// The keys from 0 that `big` draws from and `small` has: most of `small`'s are more than a list's.
const KEYS: i64 = 160_000;
const BATCH: usize = 8_192;
const THREADS: usize = 2;

/// `key` and a value.
type Row = (Option<i64>, i64);
type Rows = Vec<Row>;

/// `rows` as a file, of each value `v` too `t`, whether it is odd, `f`, a tenth of it as `tenths`,
/// `i`, it as an INT32, and `n`, it as a text, or one that is no number where the key is below 0.
fn write(path: &Path, rows: &Rows, tenths: PhysicalType) {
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
        column("f", false, tenths, Logical::None),
        column("i", false, PhysicalType::Int32, Logical::None),
        column("n", false, PhysicalType::ByteArray, Logical::String),
    ];
    let mut encode = ParquetEncode::open_typed(schema, ParquetEncodeConfig::default()).unwrap();
    let mut file = Vec::new();
    for rows in rows.chunks(BATCH) {
        let keys = rows.iter().map(|(key, _)| key.unwrap_or(0)).collect();
        let present = rows.iter().map(|(key, _)| u8::from(key.is_some()));
        let values = rows.iter().map(|(_, value)| *value).collect();
        let text = |id, of: &dyn Fn(&Row) -> String| {
            let (mut ends, mut bytes) = (vec![0], String::new());
            for row in rows {
                bytes += &of(row);
                ends.push(bytes.len() as u32);
            }
            OwnedColumn::utf8(id, ends, bytes.into(), vec![1; rows.len()])
        };
        let tenth = rows
            .iter()
            .map(|(_, value)| f64::from(*value as f32 / 10.0));
        let columns = vec![
            OwnedColumn::i64(0, keys, present.collect()),
            OwnedColumn::i64(1, values, vec![1; rows.len()]),
            text(2, &|(_, value)| {
                ["even", "odd"][(value & 1) as usize].into()
            }),
            OwnedColumn::f64(3, tenth.collect(), vec![1; rows.len()]),
            OwnedColumn::i64(
                4,
                rows.iter().map(|(_, value)| *value).collect(),
                vec![1; rows.len()],
            ),
            text(5, &|(key, value)| match key.is_some_and(|key| key < 0) {
                true => "none".into(),
                false => value.to_string(),
            }),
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

/// Files of a big table's rows and a small one's, whose tenths are FLOATs, and the two as a query's.
fn files(name: &str, (big, small): &(Rows, Rows)) -> ([TempPath; 2], Arc<Tables>) {
    let paths = ["big", "small"].map(|table| TempPath::new(&format!("{name}-{table}.parquet")));
    write(&paths[0], big, PhysicalType::Double);
    write(&paths[1], small, PhysicalType::Float);
    let named = |at: usize, table| Table::new(table, vec![paths[at].to_path_buf()]);
    let tables = Tables::open(vec![named(0, "big"), named(1, "small")]).unwrap();
    (paths, Arc::new(tables))
}

/// The rows of `sql`'s answer, in `memory`.
fn answer(tables: &Arc<Tables>, sql: &str, memory: u64) -> serde_json::Value {
    let limits = Limits::new(THREADS as u32, memory);
    let query = Query::new(Arc::clone(tables), sql, limits);
    let ran = query.json(0, Executor::Threads(Threads::new(THREADS)));
    let ran = ran.unwrap_or_else(|error| panic!("{sql}: {error}"));
    serde_json::from_str::<serde_json::Value>(&ran.json).unwrap()["rows"].take()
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

const CASES: [Case; 10] = [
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
    // Of no row, as only reading them tells: no key is in that, one that is NULL too.
    Case {
        name: "NOT IN, of none",
        from: "big WHERE big.k NOT IN (SELECT small.k FROM small WHERE small.v < {} AND v + 1 < 1)",
        times: |_, _, _| 1,
    },
    Case {
        name: "IN, of none, known",
        from: "big WHERE (big.k IN (SELECT k FROM small WHERE v < {} AND v + 1 < 1)) IS NOT NULL",
        times: |_, _, _| 1,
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
    let rows = tables(least, step, repeated);
    let (_paths, tables) = files(&format!("joined-{at}"), &rows);
    let (big, small) = rows;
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

/// What a query asks of a side of its join that is looked up, or grouped first, is as its file types
/// it, and fails on no row that the join drops: as it asks the same of the values those are made of.
#[test]
fn what_is_asked_of_a_joined_side_is_asked_of_its_rows() {
    // Each of the big table's keys comes ten times, and one key of each table is in no other.
    let key = |row: i64, of: i64| Some(row * 7_919 % of * 2);
    let big = (0..BIG_ROWS).map(|row| (key(row, KEYS / 4), row % 1_000));
    let small = (0..KEYS).map(|row| (key(row, KEYS), row % 10));
    let rows = (
        big.chain([(Some(-5), 1)]).collect(),
        small.chain([(Some(-7), 1)]).collect(),
    );
    let (_paths, tables) = files("asked", &rows);
    let all = "COUNT(*), SUM(big.v) FROM big JOIN small ON big.k = small.k WHERE small.v < 9";
    let by_group = "FROM small JOIN big ON small.k = big.k GROUP BY small.v ORDER BY small.v";
    for (asked, same) in [
        // 0.3 is the FLOAT nearest it, beside a FLOAT.
        (
            format!("{all} AND (small.f = 0.3 OR big.v = 1)"),
            format!("{all} AND (small.v = 3 OR big.v = 1)"),
        ),
        (
            format!("SUM(CASE WHEN small.f > 0.1 THEN 1 ELSE 0 END), {all}"),
            format!("SUM(CASE WHEN small.v > 1 THEN 1 ELSE 0 END), {all}"),
        ),
        // The key that no other table has is of a row whose text is no number.
        (
            format!("{all} AND CAST(small.n AS BIGINT) < 5"),
            format!("{all} AND small.v < 5"),
        ),
        (
            format!("small.v, SUM(CAST(big.n AS BIGINT)) {by_group}"),
            format!("small.v, SUM(big.v) {by_group}"),
        ),
        (
            "small.v, COUNT(*) AS found FROM big JOIN small ON big.k = small.k GROUP BY small.v \
             HAVING found > 1 ORDER BY found + 1, small.v"
                .into(),
            "small.v, COUNT(*) AS found FROM big JOIN small ON big.k = small.k GROUP BY small.v \
             HAVING COUNT(*) > 1 ORDER BY COUNT(*) + 1, small.v"
                .into(),
        ),
    ] {
        let [asked, same] = [asked, same].map(|sql| format!("SELECT {sql}"));
        for memory in [1 << 30, 48 << 20] {
            let [asked_of, same_of] = [&asked, &same].map(|sql| answer(&tables, sql, memory));
            assert_eq!(asked_of, same_of, "{asked}, {memory} bytes");
        }
    }
}

/// A big table and a small one whose keys, `step` apart, are few enough for a set of them to be worth
/// a step: a row in 50 of each has none.
fn of_few_keys(step: i64) -> (Rows, Rows) {
    let keys = KEYS / 8;
    let key = |row: i64| (row % 50 != 7).then_some(row % keys * step);
    let big = (0..BIG_ROWS).map(|row| (key(row), row % 1_000));
    let small = (0..keys).map(|row| (key(row), row % 10));
    (big.collect(), small.collect())
}

/// A side with rows of no key gives every key it has, or its join does without them: of keys near
/// each other, which its scans may give as bits, and of keys too far apart for that.
#[test]
fn a_side_with_null_keys_gives_all_its_keys_or_none() {
    for step in [3, 10_000] {
        let rows = of_few_keys(step);
        let (_paths, tables) = files(&format!("null-keys-{step}"), &rows);
        let (big, small) = &rows;
        // Each key of the big table is the small one's whose value is its last digit.
        let joined = big.iter().filter_map(|(key, _)| *key);
        let joined = joined.filter(|key| key / step % 10 < 9).count();
        let late = big.iter().filter(|(_, v)| *v >= 500);
        let keys: HashSet<_> = late.map(|(key, _)| *key).collect();
        let found = small
            .iter()
            .filter(|(key, v)| *v < 8 && key.is_some() && keys.contains(key));
        for (sql, expected) in [
            (
                "SELECT COUNT(*) FROM big JOIN small ON big.k = small.k WHERE small.v < 9",
                joined,
            ),
            (
                "SELECT COUNT(*) FROM small WHERE small.v < 8 AND EXISTS \
                 (SELECT 1 FROM big WHERE big.k = small.k AND big.v >= 500)",
                found.count(),
            ),
        ] {
            for memory in [1 << 30, 256 << 20] {
                let found = answer(&tables, sql, memory);
                let expected = serde_json::json!([[expected]]);
                assert_eq!(found, expected, "{sql}, keys {step} apart, {memory} bytes");
            }
        }
    }
}

/// A table of a subquery is its own, where a derived table or one that a LEFT JOIN pads has its name
/// in the query around it.
#[test]
fn a_subquerys_table_is_not_its_readers_of_the_same_name() {
    let (_paths, tables) = files("one-name", &of_few_keys(2));
    let rows = "FROM big AS twin, big WHERE twin.k = big.k AND twin.k = small.k \
                AND big.k = small.k AND big.v BETWEEN 500 AND 899";
    for from in [
        "(SELECT k, v % 7 AS v FROM big) AS named JOIN small ON named.k = small.k",
        "big AS read LEFT JOIN small AS named ON named.k = read.k JOIN small ON small.k = read.k",
    ] {
        for asked in [
            format!("EXISTS (SELECT 1 {rows})"),
            format!("NOT EXISTS (SELECT 1 {rows})"),
            format!("small.v * 100 < (SELECT AVG(big.v) {rows})"),
        ] {
            let sql = format!(
                "SELECT COUNT(*) FROM {from} WHERE named.v = 3 AND small.v < 5 AND {asked}"
            );
            let [same, apart] = ["big", "other"].map(|name| {
                let named = sql.replace("named", name);
                answer(&tables, &named, 256 << 20)
            });
            assert_ne!(apart[0][0], 0, "{sql}");
            assert_eq!(same, apart, "{sql}");
        }
    }
}

/// What a query writes of a side that is looked up has the types that its own file has.
#[test]
fn a_looked_up_column_keeps_its_type() {
    let (_paths, tables) = files("typed", &tables(1, 2, false));
    let sql = "SELECT big.v, small.f, small.i, small.t, small.v AS w \
               FROM big JOIN small ON big.k = small.k WHERE small.v < 5 AND small.k IS NOT NULL";
    let (limits, threads) = (Limits::new(THREADS as u32, 1 << 30), Threads::new(THREADS));
    let written = TempPath::new("typed-written.parquet");
    let target = Target::File(written.to_path_buf());
    let exported = Query::new(Arc::clone(&tables), sql, limits).export(
        target,
        None,
        threads,
        &AtomicBool::new(false),
    );
    assert!(exported.unwrap().written.rows > 0);
    let written = Tables::open(vec![Table::new("t", vec![written.to_path_buf()])]).unwrap();
    // Planned alone, neither has a step that looks anything up.
    let columns = |tables, sql: &str| {
        let planned = Query::new(tables, sql, limits).planned(threads);
        planned.unwrap().columns().unwrap().to_vec()
    };
    assert_eq!(
        columns(Arc::new(written), "SELECT * FROM t"),
        columns(tables, sql)
    );
}

/// A side of which no row is kept has columns of its own types still, for the query to ask of them
/// what it would of any row's.
#[test]
fn a_side_of_no_rows_has_columns_of_their_own_types() {
    let (_paths, tables) = files("unkept", &tables(1, 1, false));
    let sql = "SELECT COUNT(*), SUM(CASE WHEN small.t = 'even' THEN 1 ELSE 0 END), MAX(small.t) \
               FROM big JOIN small ON big.k = small.k WHERE small.v < 0";
    let found = answer(&tables, sql, 1 << 30);
    assert_eq!(found, serde_json::json!([[0, null, null]]));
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
    let rows = (big, small.collect());
    let (_paths, tables) = files("grouped", &rows);
    let (big, small) = rows;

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
                let found = answer(&tables, sql, memory);
                assert_eq!(found, *expected, "{sql}, {memory} bytes");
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

    // No row passes the ON's test of the left side alone, so each is padded, and finds no group.
    let sql = "SELECT small.v, COUNT(big.v) FROM small JOIN small AS twin ON small.k = twin.k \
               LEFT JOIN big ON small.k = big.k AND small.k = twin.v \
               GROUP BY small.v ORDER BY small.v";
    let none: Vec<_> = (0..10).map(|group| [group, 0]).collect();
    assert_eq!(answer(&tables, sql, 1 << 30), serde_json::json!(none));
}

/// How a join takes a row that matches none of the other side's.
struct Kept {
    from: &'static str,
    /// Of `big`, and of the rows of `small` that its filter keeps.
    unmatched: [bool; 2],
    /// Whether a row of `big` comes once for each match, or once if it has any, or has none.
    pairs: Pairs,
    /// Whether the scans of `big` may leave out the rows that match none.
    drops: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Pairs {
    Each,
    Any,
    None,
}

const KEPT: [Kept; 6] = [
    Kept {
        from: "big JOIN {} ON big.k = s.k",
        unmatched: [false, false],
        pairs: Pairs::Each,
        drops: true,
    },
    Kept {
        from: "{} LEFT JOIN big ON big.k = s.k",
        unmatched: [false, true],
        pairs: Pairs::Each,
        drops: true,
    },
    Kept {
        from: "big LEFT JOIN {} ON big.k = s.k",
        unmatched: [true, false],
        pairs: Pairs::Each,
        drops: false,
    },
    Kept {
        from: "big FULL JOIN {} ON big.k = s.k",
        unmatched: [true, true],
        pairs: Pairs::Each,
        drops: false,
    },
    Kept {
        // What holds of every pair, so that it is no set of keys alone.
        from: "big SEMI JOIN {} ON big.k = s.k AND big.v > s.v - 100",
        unmatched: [false, false],
        pairs: Pairs::Any,
        drops: true,
    },
    Kept {
        from: "big ANTI JOIN {} ON big.k = s.k AND big.v > s.v - 100",
        unmatched: [true, false],
        pairs: Pairs::None,
        drops: false,
    },
];

impl Kept {
    /// How many rows it has of `big` and `small`, and the sum of each side's values in them.
    fn rows(&self, big: &[Row], small: &[Row]) -> [i64; 3] {
        let mut of_key = BTreeMap::<i64, [i64; 2]>::new();
        for (key, value) in small {
            if let Some(key) = key {
                let [count, sum] = of_key.entry(*key).or_default();
                (*count, *sum) = (*count + 1, *sum + value);
            }
        }
        let mut all = [0; 3];
        let mut add = |rows, big, small| all = [all[0] + rows, all[1] + big, all[2] + small];
        for (key, value) in big {
            let found = key.and_then(|key| of_key.get(&key).copied());
            let [times, sum] = match (found, self.pairs) {
                (Some(found), Pairs::Each) => found,
                (Some(_), Pairs::Any) => [1, 0],
                (Some(_), Pairs::None) => [0, 0],
                (None, _) => [i64::from(self.unmatched[0]), 0],
            };
            add(times, times * value, sum);
        }
        let keys: HashSet<_> = big.iter().filter_map(|(key, _)| *key).collect();
        for (key, value) in small {
            if self.unmatched[1] && !key.is_some_and(|key| keys.contains(&key)) {
                add(1, 0, *value);
            }
        }
        all
    }
}

/// A join's large side reads only the rows of keys that its small side sent
/// (`execution_graph/sent_keys.rs`), where the join keeps no others: of a small side that sends a few
/// keys, each of them, one that is NULL or comes twice, and none. Whatever order the tasks run in, and
/// however little memory there is, the answer is the join's.
#[test]
fn a_join_reads_only_the_keys_its_small_side_sent_where_it_drops_the_others() {
    let (big, mut small) = tables(-KEYS / 2, 1, true);
    // Keys that `big` lacks, on either side of its own.
    small.extend([(Some(-KEYS), 2), (Some(KEYS), 2), (None, 2)]);
    let rows = (big, small);
    let (_paths, tables) = files("sent", &rows);
    let (big, small) = rows;

    // Each is taken to keep a third or fewer, though the second keeps every row.
    type Keeps = fn(&Row) -> bool;
    let filters: [(&str, Keeps); 3] = [
        ("v < 3", |(_, v)| *v < 3),
        ("t >= 'a'", |_| true),
        ("t LIKE 'x%'", |_| false),
    ];
    let hosts = [
        (1 << 30, Executor::Threads(Threads::new(THREADS))),
        (48 << 20, Executor::Single(Order::Tiers)),
        (48 << 20, Executor::Single(Order::Seeded(1))),
    ];
    for (filter, keeps) in filters {
        let kept: Rows = small.iter().filter(|row| keeps(row)).copied().collect();
        // What the joins that drop rows of `big` were sent, and those that keep them all.
        let mut sent = [Vec::new(), Vec::new()];
        for kind in &KEPT {
            // A SEMI or ANTI JOIN has no column of its right side's.
            let (columns, of_small) = match kind.pairs {
                Pairs::Each => (3, ", COALESCE(SUM(s.v), 0) AS s"),
                Pairs::Any | Pairs::None => (2, ""),
            };
            let side = format!("(SELECT k, v FROM small WHERE {filter}) AS s");
            let sql = format!(
                "SELECT COUNT(*) AS c, COALESCE(SUM(big.v), 0) AS b{of_small} FROM {}",
                kind.from.replace("{}", &side)
            );
            let expected = serde_json::json!([kind.rows(&big, &kept)[..columns]]);
            for (memory, executor) in hosts {
                let limits = Limits::new(THREADS as u32, memory);
                let ran = Query::new(Arc::clone(&tables), &*sql, limits).json(0, executor);
                let ran = ran.unwrap_or_else(|error| panic!("{sql}: {error}"));
                let found: serde_json::Value = serde_json::from_str(&ran.json).unwrap();
                assert_eq!(
                    found["rows"], expected,
                    "{sql}, {memory} bytes, {executor:?}"
                );
                // No set of the small side's keys was found first, by a step of its own.
                let graph = ran.graphs.last().unwrap();
                assert!(!kind.drops || ran.graphs.len() == 1, "{sql}");
                let joins = graph.kinds.iter().zip(&graph.run.tasks);
                let joins = joins.filter(|(kind, _)| **kind == "join");
                let bytes: u64 = joins.map(|(_, task)| task.input_bytes).sum();
                sent[usize::from(!kind.drops)].push(bytes);
            }
        }
        let [most, all] = [sent[0].iter().max(), sent[1].iter().min()].map(Option::unwrap);
        assert!(
            filter == "t >= 'a'" || most * 2 < *all,
            "{filter}: {most} of {all}"
        );
    }
}

/// What a LIMIT keeps of a join's groups, which a step may find by their ids before any name beside
/// those is read: of ids with one row each and, which no footer says, of some with two, alike or not;
/// of groups that tie, past an OFFSET, and where the order puts NULLs first.
#[test]
fn a_limit_keeps_the_same_groups_whether_or_not_ids_repeat() {
    const IDS: i64 = 210_000;
    const SOLD: i64 = 60_000;
    type Group = (i64, String, i64, Option<i64>);
    let small = |repeated: i64| {
        let ids = (0..IDS).map(|id| (Some(id), id % 10));
        let again = (0..repeated).map(|id| (Some(id), id % 10 + id % 2 * 10));
        // So that there are more integers between the ends than rows.
        ids.chain(again).chain([(Some(2 * IDS), 1), (None, 1)])
    };
    let big = || (0..BIG_ROWS).map(|row| ((row % 50 != 7).then_some(row * 7_919 % SOLD), row % 4));
    let mut sold = BTreeMap::<i64, (i64, Option<i64>)>::new();
    for (id, value) in big().filter_map(|(id, value)| Some((id?, value))) {
        let (sum, most) = sold.entry(id).or_default();
        *sum += value;
        *most = (*most).max((value > 2).then_some(value));
    }
    for repeated in [0, 1, 40] {
        let rows = (big().collect(), small(repeated).collect());
        let (_paths, tables) = files(&format!("top-{repeated}"), &rows);
        let mut groups: Vec<Group> = (rows.1.iter())
            .filter_map(|&(id, value)| {
                let (sum, most) = *sold.get(&id?)?;
                Some((id?, value.to_string(), sum, most))
            })
            .collect();
        groups.sort();
        // Two rows of an id that are alike are of one group, which has its orders twice.
        groups.dedup_by(|(id, name, sum, _), group| {
            let is_same = (*id, &*name) == (group.0, &group.1);
            group.2 += if is_same { *sum } else { 0 };
            is_same
        });
        let mut check = |order: &str, [limit, offset]: [usize; 2], rank: fn(&_) -> [i64; 2]| {
            groups.sort();
            groups.sort_by_key(rank);
            let sql = format!(
                "SELECT small.k, small.n, SUM(big.v) AS s, \
                 MAX(CASE WHEN big.v > 2 THEN big.v END) AS m \
                 FROM small JOIN big ON small.k = big.k GROUP BY small.k, small.n \
                 ORDER BY {order} LIMIT {limit} OFFSET {offset}"
            );
            let kept = serde_json::json!(groups[offset..offset + limit]);
            for memory in [1 << 30, 64 << 20] {
                let found = answer(&tables, &sql, memory);
                assert_eq!(found, kept, "{repeated}, {sql}, {memory}");
            }
        };
        check("s DESC", [20, 3], |(_, _, sum, _): &Group| [-sum, 0]);
        check("s + 1, small.k DESC", [5, 1_000], |(id, _, sum, _)| {
            [*sum, -id]
        });
        check("m DESC NULLS FIRST, 1", [9, 0], |(.., most)| {
            [-most.unwrap_or(9), 0]
        });
    }
}
