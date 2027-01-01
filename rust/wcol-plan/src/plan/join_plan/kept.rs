//! The part of a table's rows a filter is taken to keep, to tell by which side of a join is the
//! smaller, and which set is too large to list. An estimate, never proof: nothing may be sized by it.

use std::collections::BTreeMap;

use crate::plan::physical_plan::IntRange;
use crate::plan::sql_parser::FILTER_KEEPS;
use wcol_parquet::Plan;
use wcol_predicate::{Bits, CmpOp, Literal, Predicate};

/// The part of `files`' rows a conjunction keeps, its columns taken to be independent of each other.
///
/// A column's integers are taken to be spread evenly over each row group's own range, not the
/// table's: a value far from the others, as a date of 9999 for none, then spoils the estimate of
/// its own row group alone.
pub(super) fn kept_part(filter: &[Predicate], files: &[(&str, &Plan)]) -> f64 {
    let tests = Tests::of(filter);
    let groups = files.iter().flat_map(|(_, file)| {
        let groups = file.chunks.chunk_by(|a, b| a.row_group == b.row_group);
        groups.map(|chunks| {
            let rows = file.row_groups.get(chunks[0].row_group as usize);
            let range = |column| chunks.iter().find(|chunk| chunk.leaf == column)?.int_range;
            (rows.map_or(0.0, |&rows| rows as f64), tests.part(range))
        })
    });
    let (rows, kept) = groups.fold((0.0, 0.0), |(all, kept), (rows, part)| {
        (all + rows, kept + rows * part)
    });
    match rows > 0.0 {
        true => kept / rows,
        false => tests.part(|_| None),
    }
}

/// [`kept_part`], where footers tell of all that `filter` tests, and none of it is a guess: each
/// is a run of integers with both its ends, or a list of them.
pub(in crate::plan) fn known_part(filter: &[Predicate], files: &[(&str, &Plan)]) -> Option<f64> {
    let mut tests = Tests::default();
    for predicate in filter {
        match (run(predicate), list(predicate)) {
            (Some(run), _) => tests.keep_run(run),
            (_, Some(list)) => tests.lists.push(list),
            _ => return None,
        }
    }
    let has_ends = |run: &IntRange| run.0 > i64::MIN && run.1 < i64::MAX;
    let listed = tests.lists.iter().map(|(column, _)| *column);
    let columns: Vec<_> = tests.runs.keys().copied().chain(listed).collect();
    let chunks = || files.iter().flat_map(|(_, file)| &file.chunks);
    let ranged = |column: &u32| {
        (chunks().filter(|chunk| chunk.leaf == *column)).all(|chunk| chunk.int_range.is_some())
    };
    let known = tests.runs.values().all(has_ends) && columns.iter().all(ranged);
    known.then(|| kept_part(filter, files))
}

/// The integers a predicate lists.
enum Listed {
    Ascending(Vec<i64>),
    Bits(Bits),
}

impl Listed {
    /// How many of them lie within `low..=high`.
    fn within(&self, (low, high): IntRange) -> usize {
        match self {
            Self::Ascending(values) => {
                let below = values.partition_point(|&value| value < low);
                values.partition_point(|&value| value <= high) - below
            }
            Self::Bits(bits) => bits.count_within(low, high),
        }
    }
}

/// What a conjunction tests, apart from any row group.
#[derive(Default)]
struct Tests {
    /// The run of integers its comparisons leave of each column.
    runs: BTreeMap<u32, IntRange>,
    /// Each column it lists integers of, and those.
    lists: Vec<(u32, Listed)>,
    /// Its other predicates that keep an unknown part.
    guessed: i32,
}

impl Tests {
    fn of(filter: &[Predicate]) -> Self {
        let mut tests = Self::default();
        for predicate in filter {
            if let Some(run) = run(predicate) {
                tests.keep_run(run);
            } else if let Some(list) = list(predicate) {
                tests.lists.push(list);
            } else if !leaves_out(predicate) {
                tests.guessed += 1;
            }
        }
        tests
    }

    fn keep_run(&mut self, (column, (low, high)): (u32, IntRange)) {
        let run = self.runs.entry(column).or_insert((i64::MIN, i64::MAX));
        *run = (run.0.max(low), run.1.min(high));
    }

    /// The part they keep of a row group whose columns' integers lie in `range`.
    fn part(&self, range: impl Fn(u32) -> Option<IntRange>) -> f64 {
        let runs =
            (self.runs.iter()).map(|(&column, &run)| range(column).map(|all| run_part(run, all)));
        let lists = self.lists.iter().map(|(column, values)| {
            range(*column).map(|all| (values.within(all) as f64 / width(all)).min(1.0))
        });
        let known = runs.chain(lists).map(|part| part.unwrap_or(FILTER_KEEPS));
        known.product::<f64>() * FILTER_KEEPS.powi(self.guessed)
    }
}

/// The part `run` keeps of a row group's integers, which lie in `all`.
///
/// A run without an end keeps the guess at least, if it keeps any: by an even spread it keeps next
/// to nothing where `all` reaches to a date of 9999, though that is one value of many rows.
fn run_part(run: IntRange, all: IntRange) -> f64 {
    let part = width((all.0.max(run.0), all.1.min(run.1))) / width(all);
    let endless = run.0 == i64::MIN || run.1 == i64::MAX;
    match endless && part > 0.0 {
        true => part.max(FILTER_KEEPS),
        false => part,
    }
}

/// The column a comparison keeps one run of integers of, and that run.
fn run(predicate: &Predicate) -> Option<(u32, IntRange)> {
    let Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    } = *predicate
    else {
        return None;
    };
    let run = match op {
        CmpOp::Eq => (value, value),
        CmpOp::Lt => (i64::MIN, value.saturating_sub(1)),
        CmpOp::LtEq => (i64::MIN, value),
        CmpOp::Gt => (value.saturating_add(1), i64::MAX),
        CmpOp::GtEq => (value, i64::MAX),
        CmpOp::NotEq => return None,
    };
    Some((column, run))
}

/// The column a predicate keeps listed integers of, and those.
fn list(predicate: &Predicate) -> Option<(u32, Listed)> {
    let Predicate::In {
        column,
        values,
        negated: false,
    } = predicate
    else {
        return None;
    };
    if let [Literal::Ints(bits)] = &values[..] {
        return Some((*column, Listed::Bits(bits.clone())));
    }
    let integer = |value: &Literal| match value {
        Literal::Int(value) => Some(*value),
        Literal::Float(_) | Literal::Text(_) | Literal::Ints(_) => None,
    };
    let mut values: Vec<i64> = values.iter().map(integer).collect::<Option<_>>()?;
    values.sort_unstable();
    Some((*column, Listed::Ascending(values)))
}

/// Whether a predicate only leaves some values out, and so is taken to keep every row.
fn leaves_out(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Compare { op, .. } => *op == CmpOp::NotEq,
        Predicate::In { negated, .. }
        | Predicate::Like { negated, .. }
        | Predicate::IsNull { negated, .. }
        | Predicate::Regex { negated, .. } => *negated,
        Predicate::Or(_) => false,
    }
}

/// How many integers a range holds: none where its end is before its start.
fn width((low, high): IntRange) -> f64 {
    (high as f64 - low as f64 + 1.0).max(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HUNDRED: IntRange = (1, 100);

    /// Over row groups of equal rows whose column 0 holds `ranges`; nothing is known of column 1's.
    fn part_of(filter: &[Predicate], ranges: &[IntRange]) -> f64 {
        let tests = Tests::of(filter);
        let part = |&range| tests.part(|column| (column == 0).then_some(range));
        ranges.iter().map(part).sum::<f64>() / ranges.len() as f64
    }

    fn part(filter: &[Predicate]) -> f64 {
        part_of(filter, &[HUNDRED])
    }

    fn compare(column: u32, op: CmpOp, value: i64) -> Predicate {
        Predicate::Compare {
            column,
            op,
            value: Literal::Int(value),
        }
    }

    fn listed(column: u32, values: i64, negated: bool) -> Predicate {
        Predicate::In {
            column,
            values: (1..=values).map(Literal::Int).collect(),
            negated,
        }
    }

    #[test]
    fn a_run_of_integers_keeps_its_part_of_the_range() {
        assert_eq!(part(&[]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::Eq, 7)]), 0.01);
        assert_eq!(part(&[compare(0, CmpOp::Gt, 0)]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::Gt, 100)]), 0.0);
        // Two bounds of one column are one run, not two filters.
        let run = [compare(0, CmpOp::GtEq, 41), compare(0, CmpOp::Lt, 51)];
        assert_eq!(part(&run), 0.1);
    }

    #[test]
    fn a_list_keeps_a_value_each_and_what_is_left_out_keeps_the_rest() {
        assert_eq!(part(&[listed(0, 20, false)]), 0.2);
        assert_eq!(part(&[listed(0, 200, false)]), 1.0);
        // Of a row group, only the values in its range count.
        assert_eq!(
            part_of(&[listed(0, 20, false)], &[HUNDRED, (101, 200)]),
            0.1
        );
        assert_eq!(part(&[listed(0, 20, true)]), 1.0);
        assert_eq!(part(&[compare(0, CmpOp::NotEq, 7)]), 1.0);
        let like = |negated| Predicate::Like {
            column: 1,
            pattern: "%a%".into(),
            negated,
        };
        assert_eq!(part(&[like(true)]), 1.0);
        assert_eq!(part(&[like(false)]), FILTER_KEEPS);
    }

    #[test]
    fn a_column_of_unknown_values_is_guessed() {
        assert_eq!(part(&[compare(1, CmpOp::Eq, 7)]), FILTER_KEEPS);
        assert_eq!(part(&[listed(1, 2, false)]), FILTER_KEEPS);
        let both = [compare(0, CmpOp::LtEq, 50), compare(1, CmpOp::Gt, 7)];
        assert_eq!(part(&both), 0.5 * FILTER_KEEPS);
    }

    #[test]
    fn a_run_without_an_end_keeps_the_guess_at_least() {
        let odd = [(1, 1_000_000)];
        assert_eq!(part_of(&[compare(0, CmpOp::Lt, 200)], &odd), FILTER_KEEPS);
        // That a row group holds none of them is proof.
        let apart = [HUNDRED, (201, 300)];
        assert_eq!(part_of(&[compare(0, CmpOp::Lt, 200)], &apart), 0.5);
    }

    /// A date of 9999 for none makes nearly all of its own row group's range empty, and no other's.
    #[test]
    fn an_odd_value_spoils_the_estimate_of_its_own_row_group_alone() {
        let mut ranges = [HUNDRED; 50];
        ranges[7].1 = 1_000_000;
        let every_row_but_it = [compare(0, CmpOp::LtEq, 200)];
        let part = part_of(&every_row_but_it, &ranges);
        assert!((0.98..1.0).contains(&part), "{part}");
    }

    #[test]
    fn a_row_group_counts_by_its_rows() {
        let tiny = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/features/tiny.parquet"
        );
        let mut file = wcol_parquet::open_plan(tiny.as_ref()).unwrap().1;
        let mut id = file.chunks.swap_remove(0);
        (id.leaf, id.row_group, id.int_range) = (0, 0, Some(HUNDRED));
        let mut later = id.clone();
        (later.row_group, later.int_range) = (1, Some((101, 200)));
        file.chunks = vec![id, later];
        file.row_groups = vec![30, 10];
        let filter = [compare(0, CmpOp::LtEq, 100)];
        assert_eq!(kept_part(&filter, &[("t", &file)]), 0.75);
        // A CSV file has no footer.
        assert_eq!(kept_part(&filter, &[]), FILTER_KEEPS);
    }

    #[test]
    fn no_part_is_known_where_any_of_it_is_a_guess() {
        let tiny = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/features/tiny.parquet"
        );
        let mut file = wcol_parquet::open_plan(tiny.as_ref()).unwrap().1;
        let mut ranged = file.chunks.swap_remove(0);
        (ranged.leaf, ranged.row_group, ranged.int_range) = (0, 0, Some(HUNDRED));
        let mut other = ranged.clone();
        (other.leaf, other.int_range) = (1, None);
        file.chunks = vec![ranged, other];
        file.row_groups = vec![30];
        let known = |filter: &[Predicate]| known_part(filter, &[("t", &file)]);
        let run = [compare(0, CmpOp::GtEq, 41), compare(0, CmpOp::Lt, 51)];
        assert_eq!(known(&run), Some(0.1));
        assert_eq!(known(&[listed(0, 2, false)]), Some(0.02));
        for guess in [
            compare(0, CmpOp::NotEq, 7),
            compare(1, CmpOp::Eq, 7),
            listed(0, 2, true),
        ] {
            assert_eq!(known(&[&run[..], &[guess]].concat()), None);
        }
        // Nothing tells how many rows are past an end it lacks.
        assert_eq!(known(&run[..1]), None);
    }
}
