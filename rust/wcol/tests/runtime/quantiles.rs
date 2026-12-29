//! MEDIAN, QUANTILE_CONT and QUANTILE_DISC against a slow reference: random queries over
//! `tests/fixtures/ties/duckdb_ties.parquet` (6 144 rows in three row groups, `limit_ties.rs`
//! says of what), each answered again from the rows it reads, sorted. And over the hits subset
//! in little memory, where the groups they count and the rows of their windows spill.

#[path = "../common/jobs.rs"]
mod jobs;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;

use jobs::{executors, fixture_path, hits_subset_path};
use serde_json::Value;
use wcol::native_job::{footer, json_job, plan, run_job, NativeTable, Runner};
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_host::run_native::{Executor, Order, Source, Threads};
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::TableFile;

/// An answer's rows, the bytes its tasks spilled, and those of its largest graph's floors.
struct Ran {
    rows: Vec<Vec<Value>>,
    spilled: u64,
    floors: u64,
}

/// `sql` over the table `t` that `file` is, on `executor` within `budget`.
fn run(
    file: &File,
    sql: &str,
    hints: PlannerHints,
    budget: Option<u64>,
    executor: Executor,
) -> WcolResult<Ran> {
    let request = PlanRequest {
        max_nodes: 3,
        batch_rows: 32_768,
        job: json_job(&[NativeTable::one("t")], sql, 100_000, hints),
        files: vec![TableFile::Parquet(footer(file).unwrap())],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let sources = [Source::File(file)];
    let on = Runner {
        memory: budget.unwrap_or(u64::MAX),
        ..Runner::new(&sources, executor)
    };
    let ran = run_job(&on, &request, &plan(&request)?)?;
    let json: Value = serde_json::from_str(&ran.json).unwrap();
    let runs = || ran.graphs.iter().map(|graph| &graph.run);
    Ok(Ran {
        rows: serde_json::from_value(json["rows"].clone()).unwrap(),
        spilled: runs().map(|run| run.spilled_bytes).sum(),
        floors: runs()
            .map(|run| run.memory.floors + run.memory.host)
            .max()
            .unwrap(),
    })
}

/// A xorshift generator: deterministic, so a failing case runs the same again.
struct Rng(u64);

impl Rng {
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        of[(self.0 % of.len() as u64) as usize]
    }
}

/// A cell's number: an integer no JSON number holds is text.
fn number(cell: &Value) -> Option<f64> {
    cell.as_f64().or_else(|| cell.as_str()?.parse().ok())
}

/// The values of `side` of a group's rows that `keep` keeps, in order, NULLs left out.
fn sorted(rows: &[Vec<Value>], side: usize, keep: impl Fn(&[Value]) -> bool) -> Vec<f64> {
    let kept = rows.iter().filter(|row| keep(row));
    let mut values: Vec<_> = kept.filter_map(|row| number(&row[side])).collect();
    values.sort_by(f64::total_cmp);
    values
}

/// The QUANTILE_DISC of `sorted` at `thousandths`: the first with as many at or before it.
fn discrete(sorted: &[f64], thousandths: usize) -> Option<f64> {
    let enough = |at: &usize| (at + 1) * 1000 >= thousandths * sorted.len();
    (0..sorted.len()).find(enough).map(|at| sorted[at])
}

/// The QUANTILE_CONT of `sorted` at `fraction`: as far between two as its place is.
fn continuous(sorted: &[f64], fraction: f64) -> Option<f64> {
    let place = sorted.len().checked_sub(1)? as f64 * fraction;
    let [low, high] = [place.floor(), place.ceil()].map(|at| sorted[at as usize]);
    Some(low + (high - low) * (place - place.floor()))
}

fn close(got: &Value, want: Option<f64>) -> bool {
    match (number(got), want) {
        (None, None) => got.is_null(),
        (Some(got), Some(want)) => (got - want).abs() <= 1e-12 * want.abs().max(1.0),
        _ => false,
    }
}

/// DuckDB has infinity of the DOUBLE and NaN of the FLOAT, whose values are the same. The feature
/// matrix, whose every answer is DuckDB's, asks for the DOUBLE's.
#[test]
fn a_quantile_between_two_infinities_is_infinity() {
    let file = File::open(fixture_path("features/floats.parquet")).unwrap();
    let sql = "SELECT QUANTILE_CONT(f, 0.9), QUANTILE_CONT(d, 0.9) FROM t WHERE g = 3";
    for executor in executors() {
        let ran = run(&file, sql, PlannerHints::native(None), None, executor).unwrap();
        assert_eq!(ran.rows, [["Infinity", "Infinity"]]);
    }
}

#[test]
fn random_quantiles_are_their_sorted_reference_resident_and_spilled() {
    let file = File::open(fixture_path("ties/duckdb_ties.parquet")).unwrap();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let executors: Vec<Executor> = executors().collect();
    // Two reducers whose group target is the least, so that each spills.
    let small = PlannerHints {
        hash_reducers: Some(2),
        target_group_bytes: Some(2048),
        ..PlannerHints::native(None)
    };
    let mut spills = 0;
    for case in 0..60 {
        let values = [
            "e",
            // Its sums pass 64 bits.
            "e * 90000000000000",
            "n",
            "x",
            "k",
            "x % 5",
            "CAST(e AS DOUBLE) / 8",
            "n * k",
        ];
        let (a, b) = (rng.pick(&values), rng.pick(&values));
        let key = rng.pick(&["n", "g", "v", "k", "e % 7", "x % 300"]);
        let kept = rng.pick(&["n > -100", "n > 0", "e % 5 = 1", "e < 0"]);
        let when = rng.pick(&["e >= 0", "x % 3 = 0", "n IS NOT NULL"]);
        let thousandths = rng.pick(&[0, 1, 100, 250, 290, 500, 750, 999, 1000]);
        let fraction = thousandths as f64 / 1000.0;
        let written = format!("{}.{:03}", thousandths / 1000, thousandths % 1000);
        let quantiles = format!(
            "COUNT(*), QUANTILE_DISC({a}, {written}), \
             QUANTILE_CONT({a}, {written}) FILTER (WHERE {when}), MEDIAN({b}), SUM({b}), \
             COUNT({b}), AVG({a}), COUNT(DISTINCT {a}) FROM t WHERE {kept}"
        );
        for (key, grouped) in [(key, true), ("0", false)] {
            let read =
                format!("SELECT {key}, {a}, {b}, CASE WHEN {when} THEN 1 END FROM t WHERE {kept}");
            let whole = PlannerHints::native(None);
            let read = run(&file, &read, whole, None, Order::Tiers.into()).unwrap();
            let mut groups: BTreeMap<String, Vec<Vec<Value>>> = BTreeMap::new();
            for row in read.rows {
                groups.entry(row[0].to_string()).or_default().push(row);
            }
            let sql = match grouped {
                true => format!("SELECT {key}, {quantiles} GROUP BY {key}"),
                false => format!("SELECT COUNT(*) * 0, {quantiles}"),
            };
            if !grouped {
                groups.entry("0".into()).or_default();
            }
            for hints in [whole, small] {
                let executor = rng.pick(&executors);
                let case = format!("case {case}, {executor:?}: {sql}");
                let ran = run(&file, &sql, hints, None, executor)
                    .unwrap_or_else(|why| panic!("{case}: {why:?}"));
                spills += u32::from(ran.spilled > 0);
                assert_eq!(ran.rows.len(), groups.len(), "{case}");
                for row in ran.rows {
                    let rows = &groups[&row[0].to_string()];
                    let (all, other) = (sorted(rows, 1, |_| true), sorted(rows, 2, |_| true));
                    let when = sorted(rows, 1, |row| !row[3].is_null());
                    let sum = |of: &[f64]| (!of.is_empty()).then(|| of.iter().sum::<f64>());
                    let distinct: BTreeSet<_> = all.iter().map(|value| value.to_bits()).collect();
                    let want = [
                        Some(rows.len() as f64),
                        discrete(&all, thousandths),
                        continuous(&when, fraction),
                        continuous(&other, 0.5),
                        sum(&other),
                        Some(other.len() as f64),
                        sum(&all).map(|sum| sum / all.len() as f64),
                        Some(distinct.len() as f64),
                    ];
                    for (at, want) in want.into_iter().enumerate() {
                        let got = &row[at + 1];
                        assert!(
                            close(got, want),
                            "{got} for {want:?}, {at} of {}, {case}",
                            row[0]
                        );
                    }
                }
            }
        }
    }
    assert!(spills > 20, "{spills} runs spilled");
}

/// A quantile between two values takes numbers, and is refused any other value in a sentence that
/// has both and what the value is. One that is one of the values takes any.
#[test]
fn a_quantile_between_values_that_are_no_numbers_says_what_they_are() {
    let ask = |file: &str, quantile: &str| {
        let file = File::open(fixture_path(file)).unwrap();
        let sql = format!("SELECT {quantile} FROM t");
        let hints = PlannerHints::native(None);
        run(&file, &sql, hints, None, Order::Tiers.into())
    };
    let (ties, types) = ("ties/duckdb_ties.parquet", "features/types.parquet");
    for (file, quantile, says) in [
        (ties, "MEDIAN(s)", "median(s) needs numbers, and s is text"),
        (
            ties,
            "QUANTILE_CONT(s, 0.25)",
            "quantile_cont(s, 0.25) needs numbers, and s is text",
        ),
        (
            ties,
            "MAX(n) + MEDIAN(s) FILTER (WHERE n > 1)",
            "median(s) needs numbers, and s is text",
        ),
        (
            types,
            "MEDIAN(dt)",
            "median(dt) needs numbers, and dt is a DATE",
        ),
    ] {
        let Err(refused) = ask(file, quantile) else {
            panic!("{quantile} is answered");
        };
        assert_eq!(refused.class(), ErrorClass::Refused, "{quantile}");
        assert!(
            refused
                .to_string()
                .ends_with(&format!("unsupported sql: {says}")),
            "{quantile}: {refused}"
        );
    }
    assert_eq!(ask(ties, "QUANTILE_DISC(s, 0.5)").unwrap().rows.len(), 1);
}

/// Quantiles whose groups and windows do not fit spill them, and answer as with no limit. One
/// group's values are one partition of a window, whose distinct ones must fit: few do however
/// many rows hold them, and too many are refused.
#[test]
fn quantiles_spill_what_they_have_no_room_for() {
    /// What the tasks may ask for past the graph's floors, which the planner sizes to `BUDGET`.
    const ROOM: u64 = 4 << 20;
    const BUDGET: u64 = 192 << 20;
    let file = File::open(hits_subset_path()).unwrap();
    let on = |sql: &str, budget, executor| {
        run(&file, sql, PlannerHints::native(budget), budget, executor)
    };
    let one = Order::Tiers.into();
    let four = Executor::Threads(Threads::new(4));
    let by = |key: &str| {
        format!(
            "SELECT COUNT(*), SUM(m), MAX(q), SUM(c) FROM (SELECT {key}, MEDIAN(EventTime) AS m, \
             QUANTILE_DISC(WatchID, 0.9) AS q, COUNT(*) AS c FROM t GROUP BY {key}) x"
        )
    };
    for key in ["UserID", "RegionID, UserID"] {
        let sql = by(key);
        let whole = on(&sql, None, one).unwrap();
        for executor in [one, four] {
            let floors = on(&sql, Some(BUDGET), executor).unwrap().floors;
            let ran = on(&sql, Some(floors + ROOM), executor)
                .unwrap_or_else(|why| panic!("by {key} on {executor:?}: {why:?}"));
            assert_eq!(ran.rows, whole.rows, "by {key} on {executor:?}");
            // On threads the scans may end, and give back their memory, before the groups need it.
            if executor == one {
                assert!(ran.spilled > 0, "by {key} spilled nothing");
            }
        }
    }
    let of = |value: &str| format!("SELECT MEDIAN({value}), COUNT(*) FROM t");
    for (value, fits) in [("ResolutionWidth", true), ("WatchID", false)] {
        let sql = of(value);
        let floors = on(&sql, Some(BUDGET), one).unwrap().floors;
        match on(&sql, Some(floors + ROOM), one) {
            Ok(ran) => {
                assert!(fits, "the median of {value} fits");
                assert_eq!(ran.rows, on(&sql, None, one).unwrap().rows, "{value}");
            }
            Err(why) => {
                assert!(!fits, "the median of {value}: {why:?}");
                assert_eq!(why.class(), ErrorClass::Refused, "{why:?}");
            }
        }
    }
}
