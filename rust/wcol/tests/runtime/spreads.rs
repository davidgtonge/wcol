//! STDDEV, VARIANCE, COVAR and CORR against a slow reference: random queries over
//! `tests/fixtures/ties/duckdb_ties.parquet` (6 144 rows in three row groups, `limit_ties.rs`
//! says of what), each answered again from the rows it reads, which are integers, in exact
//! arithmetic. A query runs with its groups resident and spilled, on any of the executors, so its
//! states merge in many orders.

#[path = "../common/jobs.rs"]
mod jobs;

use std::collections::BTreeMap;

use jobs::{capped_json_body, executors, fixture_path, job, native_answer};
use serde_json::Value;
use wcol_host::run_native::{run_native, Executor, Order, Source};
use wcol_plan::plan::job_plan::{JobPlan, JsonGraph, Stage};

const TIES: &str = "ties/duckdb_ties.parquet";

/// Two reducers whose group target is the least, so that each spills.
const SPILLED: &str = r#","hashReducers":2,"groupSpill":true,"targetGroupBytes":2048"#;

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

/// The job for `sql` over `file` with `hints`, its answer never cut.
fn uncut(file: &[u8], sql: &str, nodes: u32, hints: &str) -> JobPlan {
    let body = capped_json_body(sql, 10_000);
    let open = body.strip_suffix('}').expect("a JSON object");
    job(&format!("{open}{hints}}}"), &[file], nodes)
}

fn rows(answer: &str) -> Vec<Vec<Value>> {
    let answer: Value = serde_json::from_str(answer).unwrap();
    serde_json::from_value(answer["rows"].clone()).unwrap()
}

/// A side's numbers: every one is `Some` where the row counts.
type Row = [Option<i128>; 2];

/// Of the pairs of a group: `n` squared times their covariance, each side's deviation, and how
/// far off a side's deviations may be: a few of the last bits of its mean, which is a double.
struct Exact {
    n: f64,
    products: f64,
    deviation: [f64; 2],
    off: [f64; 2],
}

impl Exact {
    fn of(pairs: &[[i128; 2]]) -> Self {
        let n = pairs.len() as i128;
        let sum = |of: &dyn Fn(&[i128; 2]) -> i128| pairs.iter().map(of).sum::<i128>();
        let products = |x: usize, y: usize| {
            (n * sum(&|p| p[x] * p[y]) - sum(&|p| p[x]) * sum(&|p| p[y])) as f64
        };
        let widest = |side: usize| pairs.iter().map(|p| p[side].unsigned_abs()).max();
        Self {
            n: n as f64,
            products: products(0, 1),
            deviation: [0, 1].map(|side| products(side, side).sqrt() / n as f64),
            off: [0, 1].map(|side| 64.0 * f64::EPSILON * widest(side).unwrap_or(0) as f64),
        }
    }

    /// Their covariance over `less` than their count, and how far off it may be.
    fn covariance(&self, less: f64) -> Option<(f64, f64)> {
        let ([x, y], [off_x, off_y]) = (self.deviation, self.off);
        let scale = self.n / (self.n - less);
        (self.n > less).then(|| {
            let off = x * off_y + y * off_x + off_x * off_y;
            (self.products / (self.n * (self.n - less)), off * scale)
        })
    }
}

/// Of the rows `(a, b)` of a group: STDDEV_SAMP(a), VAR_POP(a), COVAR_SAMP(a, b), COVAR_POP(a, b)
/// and CORR(a, b), each with how far off it may be. `None` is NULL.
fn reference(rows: &[Row]) -> [Option<(f64, f64)>; 5] {
    let alone: Vec<_> = rows.iter().filter_map(|row| Some([row[0]?; 2])).collect();
    let pairs: Vec<_> = (rows.iter())
        .filter_map(|row| Some([row[0]?, row[1]?]))
        .collect();
    let (alone, pairs) = (Exact::of(&alone), Exact::of(&pairs));
    let ([x, y], [off_x, off_y]) = (pairs.deviation, pairs.off);
    let root = |(variance, _): (f64, f64)| (variance.sqrt(), 2.0 * alone.off[0]);
    [
        alone.covariance(1.0).map(root),
        alone.covariance(0.0),
        pairs.covariance(1.0),
        pairs.covariance(0.0),
        (pairs.n > 0.0).then(|| {
            let correlation = pairs.products / pairs.n / pairs.n / (x * y);
            (correlation, 1e-14 + 2.0 * (off_x / x + off_y / y))
        }),
    ]
}

fn close(got: &Value, want: Option<(f64, f64)>) -> bool {
    match (got, want) {
        (Value::Null, None) => true,
        (Value::String(got), Some((want, _))) => got == "NaN" && want.is_nan(),
        (got, Some((want, off))) => {
            let off = off + 1e-14 * want.abs();
            (got.as_f64()).is_some_and(|got| (got - want).abs() <= off)
        }
        _ => false,
    }
}

/// The groups of the rows `sql` selects: a key, two numbers, and a 1 where the row counts.
fn groups(file: &[u8], sql: &str) -> BTreeMap<String, Vec<Row>> {
    let plan = uncut(file, sql, 1, "");
    let mut groups: BTreeMap<String, Vec<Row>> = BTreeMap::new();
    for row in rows(&native_answer(file, &plan, Order::Tiers)) {
        let counts = !row[3].is_null();
        let number = |at: usize| row[at].as_i64().filter(|_| counts).map(i128::from);
        let group = groups.entry(row[0].to_string()).or_default();
        group.push([number(1), number(2)]);
    }
    groups
}

#[test]
fn random_spreads_are_their_exact_reference_resident_and_spilled() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let executors: Vec<Executor> = executors().collect();
    let mut spills = 0;
    for case in 0..60 {
        let columns = ["e", "n", "x", "k"];
        let shift = rng.pick(&[0, 1_000, 1_000_000_000]);
        let a = format!("{} + {shift}", rng.pick(&columns));
        let b = format!("{} - {shift}", rng.pick(&columns));
        let key = rng.pick(&["n", "g", "v", "k", "e % 7", "x % 300"]);
        let kept = rng.pick(&["n > -100", "n > 0", "e % 5 = 1", "e < 0"]);
        let when = rng.pick(&["e >= 0", "x % 3 = 0", "n IS NOT NULL"]);
        let spreads = format!(
            "COUNT(*), STDDEV({a}) FILTER (WHERE {when}), VAR_POP({a}) FILTER (WHERE {when}), \
             COVAR_SAMP({a}, {b}) FILTER (WHERE {when}), COVAR_POP({a}, {b}) FILTER (WHERE {when}), \
             CORR({a}, {b}) FILTER (WHERE {when}) FROM t WHERE {kept}"
        );
        let counted = format!("{a}, {b}, CASE WHEN {when} THEN 1 END FROM t WHERE {kept}");
        let grouped = groups(&file, &format!("SELECT {key}, {counted}"));
        let all = groups(&file, &format!("SELECT 0, {counted}"));
        let one = BTreeMap::from([("0".into(), all.into_values().next().unwrap_or_default())]);
        for (sql, groups) in [
            (format!("SELECT {key}, {spreads} GROUP BY {key}"), &grouped),
            (format!("SELECT COUNT(*) * 0, {spreads}"), &one),
        ] {
            for hints in ["", SPILLED] {
                let (plan, executor) = (uncut(&file, &sql, 3, hints), rng.pick(&executors));
                let (answer, spilled) =
                    (native_answer(&file, &plan, executor), spilled(&file, &plan));
                assert!(hints == SPILLED || !spilled);
                spills += u32::from(spilled);
                let answer = rows(&answer);
                let case = format!("case {case}, {executor:?}: {sql}{hints}");
                assert_eq!(answer.len(), groups.len(), "{case}");
                for row in answer {
                    let group = &groups[&row[0].to_string()];
                    assert_eq!(row[1].as_u64(), Some(group.len() as u64), "{case}");
                    for (got, want) in row[2..].iter().zip(reference(group)) {
                        assert!(close(got, want), "{got} for {want:?} of {}, {case}", row[0]);
                    }
                }
            }
        }
    }
    assert!(spills > 10, "{spills} runs spilled");
}

/// Whether a reducer of `plan` spills, run on `file`.
fn spilled(file: &[u8], plan: &JobPlan) -> bool {
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan else {
        panic!("expected a json plan");
    };
    let (sources, order) = ([Source::Memory(file)], Order::Tiers);
    let run = run_native(exec, &sources, order, u64::MAX, |_| Vec::new());
    run.unwrap().spilled_bytes > 0
}
