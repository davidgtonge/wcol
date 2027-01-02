use super::update::widest;
use super::*;
use crate::agg::{self, merge_row, row_words, AggError, Input, IntRows, State, TextRows};
use crate::arena::Arena;
use crate::testutil::{runs_of, write_at, Rng, NO_GROUP};

impl Layout {
    /// `row`'s states at `widths`, in the first [`Layout::state_len`] bytes of `out`; false
    /// when a value does not fit its column's width. What [`Columns::gather`] writes of a
    /// group, a column at a time.
    pub(crate) fn put_state(&self, widths: &[u8], row: &[u64], out: &mut [u8]) -> bool {
        let mut at = 0;
        for ((&op, &w), &word) in self.ops.iter().zip(widths).zip(&self.feeds) {
            let w = usize::from(w);
            let into = &mut out[at..at + w];
            at += w;
            let value = match op {
                Op::Words(_) => {
                    for (into, word) in into.chunks_exact_mut(8).zip(&row[word..]) {
                        into.copy_from_slice(&word.to_le_bytes());
                    }
                    continue;
                }
                Op::Count => i128::from(row[word]),
                // A value column's word is its aggregate's count's: none counted, none seen.
                _ if row[word] == 0 => 0,
                _ => agg::int_at(&row[word..]),
            };
            if width_of(op, value).is_none_or(|need| need > w) {
                return false;
            }
            into.copy_from_slice(&value.to_le_bytes()[..w]);
        }
        true
    }

    /// The states `bytes` holds at `widths`, into `row` as a row holds them: one group's
    /// columns, each read as [`Layout::get_column`] reads a block's.
    pub(crate) fn get_state(&self, widths: &[u8], bytes: &[u8], row: &mut [u64]) {
        let mut at = 0;
        for (c, &w) in widths.iter().enumerate() {
            let w = usize::from(w);
            self.get_column(c, w, &bytes[at..at + w], row, row.len());
            at += w;
        }
    }
}

impl Columns {
    /// Test-only: columns of `layout` at their widest holding `rows`, rows of `rw` words, as
    /// they are: sketch slots point where the rows' do.
    pub(crate) fn of_rows(layout: &Layout, rows: &[u64], rw: usize) -> Self {
        let n = rows.len() / rw;
        let mut c = Columns::new(layout, n, Widths::Widest).expect("room");
        c.extend(n);
        for (a, &place) in layout.places.iter().enumerate() {
            for id in 0..n {
                let s = &rows[id * rw + layout.at[a]..];
                let (count, value) = match place {
                    Place::Words(w) => {
                        if let Store::Words(words) = &mut c.stores[w] {
                            let op = layout.ops[w];
                            words[op.at(id)].copy_from_slice(&s[..op.words()]);
                        }
                        continue;
                    }
                    Place::Count(count) => (count, None),
                    Place::Int { count, value } => (count, Some(value)),
                };
                let (counts, values) = widest(&mut c.stores, count, value).expect("widest");
                if layout.feeds_count(a) {
                    counts[id] = s[0];
                }
                if let (Some(values), true) = (values, s[0] != 0) {
                    values[id] = agg::int_at(s);
                }
            }
        }
        c
    }

    /// Test-only: every group's states as rows of `rw` words.
    pub(crate) fn rows(&self, rows: &mut [u64], rw: usize) {
        for (id, row) in rows.chunks_exact_mut(rw).enumerate() {
            self.row(id, row);
        }
    }
}

/// COUNT(*), SUM, MIN and MAX of an integer column, and SUM, MAX and codeviation of a float one.
const AGGS: [Agg; 7] = [
    Agg::Count,
    Agg::SumInt,
    Agg::MinInt,
    Agg::MaxInt,
    Agg::SumFloat,
    Agg::MaxFloat,
    Agg::Codeviation,
];

/// The integer column has no NULLs: COUNT(*) and its SUM, MIN and MAX count alike.
const SHARED: [bool; 7] = [true, true, true, true, false, false, false];

/// A partial row of `count` values of `v`, every state empty when `count` is 0.
fn partial(count: u64, v: i64) -> Vec<u64> {
    let mut row = vec![0; row_words(&AGGS)];
    let (n, v) = (count, if count == 0 { 0 } else { v });
    write_at(&AGGS, &mut row, 0, State::Count(n)).unwrap();
    let sum = i128::from(v) * i128::from(n);
    for (a, value) in [(1, sum), (2, v.into()), (3, v.into())] {
        write_at(&AGGS, &mut row, a, State::Int { count: n, value }).unwrap();
    }
    for (a, value) in [(4, v as f64 * n as f64), (5, v as f64)] {
        write_at(&AGGS, &mut row, a, State::Float { count: n, value }).unwrap();
    }
    if count > 0 {
        let mean = (v as f64).to_bits();
        let at = row.len() - Agg::Codeviation.words();
        row[at..].copy_from_slice(&[count, mean, mean, 0]);
    }
    row
}

/// A value of one of every width's range, of either sign.
fn value(rng: &mut Rng) -> i64 {
    let magnitude = match rng.below(5) {
        0 => rng.below(100),
        1 => rng.below(1 << 14),
        2 => rng.below(1 << 30),
        3 => rng.below(1 << 50),
        _ => i64::MAX as u64 - rng.below(1000),
    } as i64;
    match rng.below(2) {
        0 => magnitude,
        _ => -magnitude,
    }
}

/// Each group's row as merging `rows` in order into rows leaves it.
fn oracle(groups: usize, rows: &[(u32, Vec<u64>)]) -> Vec<Vec<u64>> {
    let mut expect = vec![vec![0; row_words(&AGGS)]; groups];
    let mut none = Arena::new(0).unwrap();
    for (g, row) in rows {
        merge_row(&AGGS, &mut expect[*g as usize], &mut none, row, &[]).unwrap();
    }
    expect
}

fn rows_of(c: &Columns, groups: usize) -> Vec<Vec<u64>> {
    let rw = c.row_words();
    let mut rows = vec![0; groups * rw];
    c.rows(&mut rows, rw);
    rows.chunks(rw).map(<[u64]>::to_vec).collect()
}

#[test]
fn widths_are_the_narrowest_that_hold_a_value() {
    let counts = [(255, 1), (256, 2), (65_536, 4), (1 << 32, 8)];
    for (v, width) in counts {
        assert_eq!(width_of(Op::Count, v), Some(width), "count {v}");
    }
    assert_eq!(width_of(Op::Count, i128::from(MAX_COUNT)), Some(8));
    assert_eq!(width_of(Op::Count, i128::from(MAX_COUNT) + 1), None);
    let values = [
        (127, 1),
        (-128, 1),
        (128, 2),
        (-129, 2),
        (1 << 31, 8),
        (i64::MIN.into(), 8),
        (i128::from(i64::MAX) + 1, 16),
        (i128::MIN, 16),
    ];
    for (v, width) in values {
        for op in [Op::Sum, Op::Min, Op::Max] {
            assert_eq!(width_of(op, v), Some(width), "{op:?} {v}");
        }
    }
}

#[test]
fn integer_aggregates_that_count_alike_share_one_count() {
    let unshared = Layout::new(&AGGS, &[]);
    // COUNT, then SUM, MIN and MAX each a count and a value, then the float states.
    assert_eq!(unshared.group_bytes(Widths::Narrowest), 7 + 2 * 16 + 32);
    assert_eq!(
        unshared.group_bytes(Widths::Widest),
        8 + 3 * 24 + 2 * 16 + 32
    );
    let shared = Layout::new(&AGGS, &SHARED);
    assert_eq!(shared.group_bytes(Widths::Narrowest), 4 + 2 * 16 + 32);
    assert_eq!(shared.group_bytes(Widths::Widest), 8 + 3 * 16 + 2 * 16 + 32);
    // One aggregate alone keeps its count.
    let one = Layout::new(&[Agg::SumInt, Agg::SumFloat], &[true, false]);
    assert_eq!(one.group_bytes(Widths::Narrowest), 2 + 16);
}

/// The row that makes a column widen applies once: each batch stops at the first row a column
/// cannot take, every column then holding exactly the rows before it, and resumes there once
/// that column is wider. Skewed groups, NULLs, and values of every width and sign.
#[test]
fn a_merge_stops_where_a_column_must_widen_and_resumes_there_once() {
    for (seed, counts_rows) in [(1, &[][..]), (2, &SHARED[..])] {
        let layout = Layout::new(&AGGS, counts_rows);
        let (groups, n, rw) = (40, 3000, row_words(&AGGS));
        let mut rng = Rng::new(seed);
        let rows: Vec<(u32, Vec<u64>)> = (0..n)
            .map(|_| {
                // Half the rows go to two groups.
                let g = match rng.below(2) {
                    0 => rng.below(2),
                    _ => rng.below(groups as u64),
                };
                (g as u32, partial(rng.below(4), value(&mut rng)))
            })
            .collect();
        let ids: Vec<u32> = rows.iter().map(|(g, _)| *g).collect();
        let words: Vec<u64> = rows.iter().flat_map(|(_, row)| row.clone()).collect();
        let mut c = Columns::new(&layout, groups, Widths::Narrowest).unwrap();
        c.extend(groups);
        let mut arena = Arena::new(0).unwrap();
        let (mut from, mut widened) = (0, 0);
        while from < n {
            let end = (from + 100).min(n);
            let batch = (&ids[from..end], &words[from * rw..end * rw]);
            match c.merge(batch.0, 0, batch.1, &mut arena, &[]).unwrap() {
                Merged::All => from = end,
                Merged::Stopped(k, Stop::Widen(w)) => {
                    let case = format!("seed {seed}, stopped at {}", from + k);
                    let prefix = oracle(groups, &rows[..from + k]);
                    assert_eq!(rows_of(&c, groups), prefix, "{case}");
                    assert!(c.widened_bytes(w) > c.group_bytes(), "{case}");
                    c.widen(w, groups).unwrap();
                    (from, widened) = (from + k, widened + 1);
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(rows_of(&c, groups), oracle(groups, &rows));
        // Counts reach two bytes, sums sixteen, MIN and MAX eight, each column straight to the
        // width it needs; the float states are two words, and the codeviation four.
        let counts = c.layout.ops.iter().filter(|&&op| op == Op::Count).count();
        assert_eq!(
            c.group_bytes(),
            2 * counts + 16 + 8 + 8 + 2 * 16 + 32,
            "seed {seed}"
        );
        assert!(widened >= counts + 3, "{widened} widenings");
        assert_eq!(c.allocated(), groups * c.group_bytes());
    }
}

/// Rows that start groups of their own set their counts and sums, and stop and resume where
/// adding them to empty states would. Each batch's leading rows start groups, as a table
/// inserts them; its other rows meet any group so far, those its own rows started too. At a
/// stop, the groups first met at or after it are dropped, as [`crate::table::upsert`] drops
/// them, and the batch resumes there.
#[test]
fn rows_that_start_their_groups_stop_and_resume_as_merging_into_empty_states() {
    let (room, rw, mut stops) = (400, row_words(&AGGS), [0, 0]);
    for seed in 0..40 {
        let layout = Layout::new(&AGGS, [&[][..], &SHARED[..]][seed as usize % 2]);
        let mut rng = Rng::new(seed);
        let mut c = Columns::new(&layout, room, Widths::Narrowest).unwrap();
        let mut arena = Arena::new(0).unwrap();
        let (mut applied, mut held) = (Vec::new(), 0);
        for _ in 0..8 {
            let (new, old) = (rng.below(30) as usize, rng.below(30) as usize);
            let mut ids: Vec<u32> = (held..held + new).map(|g| g as u32).collect();
            let met = (held + new).max(1) as u64;
            ids.extend((0..old).map(|_| rng.below(met) as u32));
            let batch: Vec<(u32, Vec<u64>)> = (ids.iter())
                .map(|&g| (g, partial(rng.below(4), value(&mut rng))))
                .collect();
            let words: Vec<u64> = batch.iter().flat_map(|(_, row)| row.clone()).collect();
            let mut from = 0;
            while from < ids.len() {
                let rest = &ids[from..];
                let fresh = rest.iter().zip(held as u32..).take_while(|(&a, b)| a == *b);
                let fresh = fresh.count();
                let met = rest.iter().map(|&g| g as usize + 1).max().unwrap_or(0);
                c.extend(held.max(met));
                match c.merge(rest, fresh, &words[from * rw..], &mut arena, &[]) {
                    Ok(Merged::All) => (from, held) = (ids.len(), held.max(met)),
                    Ok(Merged::Stopped(k, Stop::Widen(w))) => {
                        let kept = ids[..from + k].iter().map(|&g| g as usize + 1);
                        held = kept.fold(held, usize::max);
                        c.truncate(held);
                        let prefix = [&applied[..], &batch[..from + k]].concat();
                        assert_eq!(rows_of(&c, held), oracle(held, &prefix), "seed {seed}");
                        c.widen(w, room).unwrap();
                        stops[usize::from(k < fresh)] += 1;
                        from += k;
                    }
                    other => panic!("{other:?}"),
                }
            }
            applied.extend(batch);
        }
        assert_eq!(rows_of(&c, held), oracle(held, &applied), "seed {seed}");
    }
    // Stops among the rows that start groups, and among the others.
    assert!(stops.iter().all(|&n| n > 20), "{stops:?}");
}

/// A MIN or MAX column holds its width's identity for a state with no values: widened, the
/// state takes the new width's, so a later value is its first.
#[test]
fn a_widened_min_or_max_keeps_its_empty_states_empty() {
    let layout = Layout::new(&AGGS, &[]);
    let mut c = Columns::new(&layout, 2, Widths::Narrowest).unwrap();
    c.extend(2);
    let mut arena = Arena::new(0).unwrap();
    let mut merge = |c: &mut Columns, g: u32, v: i64| loop {
        match c.merge(&[g], 0, &partial(1, v), &mut arena, &[]).unwrap() {
            Merged::All => break,
            Merged::Stopped(0, Stop::Widen(w)) => c.widen(w, 2).unwrap(),
            other => panic!("{other:?}"),
        }
    };
    merge(&mut c, 0, 5);
    merge(&mut c, 0, 1000);
    merge(&mut c, 1, 500);
    let rows = [
        (0, partial(1, 5)),
        (0, partial(1, 1000)),
        (1, partial(1, 500)),
    ];
    assert_eq!(rows_of(&c, 2), oracle(2, &rows));
}

#[test]
fn an_overflowing_row_fails_the_merge_with_the_rows_before_it_applied() {
    let layout = Layout::new(&AGGS, &[]);
    let rw = row_words(&AGGS);
    let mut huge = partial(1, 0);
    agg::set_int(&mut huge[1..], i128::MAX);
    for widths in [Widths::Narrowest, Widths::Widest] {
        let mut c = Columns::new(&layout, 2, widths).unwrap();
        c.extend(2);
        let mut arena = Arena::new(0).unwrap();
        let mut merged = c.merge(&[0], 0, &huge, &mut arena, &[]);
        while let Ok(Merged::Stopped(0, Stop::Widen(w))) = merged {
            c.widen(w, 2).unwrap();
            merged = c.merge(&[0], 0, &huge, &mut arena, &[]);
        }
        assert_eq!(merged, Ok(Merged::All));
        // Group 1 takes a row, then group 0's sum passes `i128::MAX`.
        let rows = [partial(1, 7), partial(1, 1), partial(1, 9)].concat();
        let before = rows_of(&c, 2);
        assert_eq!(
            c.merge(&[1, 0, 1], 0, &rows, &mut arena, &[]),
            Err(AggError::Overflow)
        );
        let after = rows_of(&c, 2);
        assert_eq!(after[0], before[0], "{widths:?}");
        assert_eq!(
            after[1],
            oracle(2, &[(1, rows[..rw].to_vec())])[1],
            "{widths:?}"
        );
    }
    // A count past `MAX_COUNT` too.
    let mut c = Columns::new(&Layout::new(&[Agg::Count], &[]), 1, Widths::Widest).unwrap();
    c.extend(1);
    let mut arena = Arena::new(0).unwrap();
    assert_eq!(
        c.merge(&[0], 0, &[MAX_COUNT], &mut arena, &[]),
        Ok(Merged::All)
    );
    assert_eq!(
        c.merge(&[0], 0, &[1], &mut arena, &[]),
        Err(AggError::Overflow)
    );
    assert_eq!(first_count(&c), MAX_COUNT);
}

#[test]
fn aggregates_sharing_a_count_that_count_otherwise_are_unproven() {
    let layout = Layout::new(&AGGS, &SHARED);
    let mut c = Columns::new(&layout, 1, Widths::Widest).unwrap();
    c.extend(1);
    let mut arena = Arena::new(0).unwrap();
    let mut row = partial(3, 4);
    write_at(&AGGS, &mut row, 2, State::Int { count: 2, value: 4 }).unwrap();
    assert_eq!(
        c.merge(&[0], 0, &row, &mut arena, &[]),
        Err(AggError::Unproven)
    );
    assert_eq!(rows_of(&c, 1), oracle(1, &[]));
    // A NULL among the kept rows of a shared aggregate's input, not among the dropped ones.
    let values = [5i64, 6, 7];
    let int = |present| Input::Int {
        values: IntRows::I64(&values),
        present,
    };
    let inputs = |present| {
        [
            (Input::Rows, 0),
            (int(present), 0),
            (int(present), 0),
            (int(present), 0),
        ]
    };
    let ints = Layout::new(&AGGS[..4], &SHARED[..4]);
    let mut c = Columns::new(&ints, 1, Widths::Widest).unwrap();
    c.extend(1);
    let groups = runs_of(&[0, NO_GROUP, 0]);
    assert_eq!(c.update(groups.runs(), &inputs(&[1, 0, 1])), Ok(()));
    assert_eq!(first_count(&c), 2);
    assert_eq!(
        c.update(groups.runs(), &inputs(&[0, 1, 1])),
        Err(AggError::Unproven)
    );
}

/// A held state whose column is not one of words fails the update and the merge: passed over, its
/// rows would be lost from the answer.
#[test]
fn a_held_state_in_a_column_of_another_kind_is_a_mismatch() {
    let layout = Layout::new(&[Agg::MinText], &[false]);
    let mut c = Columns::new(&layout, 1, Widths::Widest).unwrap();
    c.extend(1);
    c.stores[0] = Store::Values(Values::new(Op::Count, 8, 1).unwrap());
    let mut arena = Arena::new(64).unwrap();
    let text = Input::Text {
        values: TextRows {
            starts: &[0],
            lengths: Some(&[1]),
            bytes: b"a",
        },
        present: &[1],
    };
    let mismatch = Err(AggError::Mismatch);
    let updated = c.update_held(&mut arena, runs_of(&[0]).runs(), &[(text, 0)], 1);
    assert_eq!(updated, mismatch);
    assert_eq!(
        c.merge(&[0], 0, &[0, 0], &mut arena, &[]).map(drop),
        mismatch.map(drop)
    );
}

/// Group 0's count in the state whose words start at word 0.
fn first_count(c: &Columns) -> u64 {
    let mut count = None;
    c.each_count(0, 1, |_, v| count = Some(v));
    count.expect("a group")
}

#[test]
fn a_record_holds_each_column_at_its_width_and_reads_back_as_its_row() {
    let mut rng = Rng::new(41);
    for (case, shared) in [[false; 7], SHARED].into_iter().enumerate() {
        let layout = Layout::new(&AGGS, &shared);
        for round in 0..40 {
            // Counts and values of every width, empty states among them.
            let rows: Vec<Vec<u64>> = (0..30)
                .map(|_| {
                    let count = rng.below(3) * (1 + rng.below(1 << (round % 40)));
                    partial(count, value(&mut rng) >> rng.below(64))
                })
                .collect();
            let fits = |widths: &[u8]| {
                let mut out = vec![0; Layout::state_len(widths)];
                rows.iter()
                    .all(|row| layout.put_state(widths, row, &mut out))
            };
            // Each column at the narrowest width holding every row, the others at their widest.
            let widest: Vec<u8> = layout
                .ops
                .iter()
                .map(|&op| *op.widths().last().unwrap())
                .collect();
            let mut widths = widest.clone();
            for (c, &op) in layout.ops.iter().enumerate() {
                let narrowest = op.widths().iter().find(|&&w| {
                    let mut at = widest.clone();
                    at[c] = w;
                    fits(&at)
                });
                widths[c] = *narrowest.expect("the widest holds every row");
            }
            let mut out = vec![0; Layout::state_len(&widths)];
            for row in &rows {
                assert!(layout.put_state(&widths, row, &mut out), "case {case}");
                let mut back = vec![u64::MAX; row.len()];
                layout.get_state(&widths, &out, &mut back);
                assert_eq!(&back, row, "case {case} round {round} at {widths:?}");
            }
            for (c, &op) in layout.ops.iter().enumerate() {
                if let Some(&narrower) = op.widths().iter().rev().find(|&&w| w < widths[c]) {
                    let mut at = widths.clone();
                    at[c] = narrower;
                    assert!(!fits(&at), "case {case}: column {c} fits {narrower} bytes");
                }
            }
        }
    }
}

/// Rows put a column at a time, as words or as a frame's bytes, are each group's row as merging
/// its partials leaves it, in the order the ids come, repeats and all.
#[test]
fn rows_put_a_column_at_a_time_are_each_groups_merged_row() {
    let mut rng = Rng::new(47);
    for shared in [[false; 7], SHARED] {
        let layout = Layout::new(&AGGS, &shared);
        let (groups, rw) = (30, row_words(&AGGS));
        let mut c = Columns::new(&layout, groups, Widths::Narrowest).unwrap();
        c.extend(groups);
        let mut arena = Arena::new(0).unwrap();
        // A third of the groups take values; the rest read out empty.
        let mut rows = Vec::new();
        for _ in 0..200 {
            let g = 3 * rng.below(groups as u64 / 3) as u32;
            let row = partial(1 + rng.below(9), value(&mut rng) >> rng.below(64));
            loop {
                match c.merge(&[g], 0, &row, &mut arena, &[]).unwrap() {
                    Merged::All => break,
                    Merged::Stopped(0, Stop::Widen(w)) => c.widen(w, groups).unwrap(),
                    other => panic!("{other:?}"),
                }
            }
            rows.push((g, row));
        }
        let merged = oracle(groups, &rows);
        let ids: Vec<u32> = (0..groups as u32)
            .rev()
            .step_by(2)
            .chain([7, 7, 0])
            .collect();
        let expect: Vec<u64> = ids
            .iter()
            .flat_map(|&id| merged[id as usize].clone())
            .collect();
        let mut words = vec![u64::MAX; ids.len() * rw];
        c.put_rows(ids.iter().copied(), (c.starts(), rw), &mut words[..]);
        assert_eq!(words, expect);
        let mut bytes = vec![0xa5; 8 * ids.len() * rw];
        c.put_rows(ids.iter().copied(), (c.starts(), rw), &mut bytes[..]);
        let le: Vec<u8> = expect.iter().flat_map(|w| w.to_le_bytes()).collect();
        assert_eq!(bytes, le);
    }
}

#[test]
fn a_gathered_column_holds_what_each_groups_states_put_there() {
    let mut rng = Rng::new(43);
    for shared in [[false; 7], SHARED] {
        let layout = Layout::new(&AGGS, &shared);
        let groups = 40;
        let mut c = Columns::new(&layout, groups, Widths::Narrowest).unwrap();
        c.extend(groups);
        let mut arena = Arena::new(0).unwrap();
        // A third of the groups take no values: their MIN and MAX hold their identities.
        for _ in 0..200 {
            let g = 3 * rng.below(groups as u64 / 3) as u32;
            let row = partial(1 + rng.below(9), value(&mut rng) >> rng.below(64));
            loop {
                match c.merge(&[g], 0, &row, &mut arena, &[]).unwrap() {
                    Merged::All => break,
                    Merged::Stopped(0, Stop::Widen(w)) => c.widen(w, groups).unwrap(),
                    other => panic!("{other:?}"),
                }
            }
        }
        let mut widths = vec![0; c.columns()];
        c.widths(&mut widths);
        let ids: Vec<u32> = (0..groups as u32)
            .rev()
            .step_by(2)
            .chain([7, 7, 0])
            .collect();
        let (mut row, mut state) = (vec![0; c.row_words()], vec![0; Layout::state_len(&widths)]);
        let mut at = 0;
        for (column, &w) in widths.iter().enumerate() {
            let w = usize::from(w);
            let mut gathered = vec![0xa5; ids.len() * w];
            c.gather(column, &ids, &mut gathered);
            for (&id, got) in ids.iter().zip(gathered.chunks_exact(w)) {
                c.row(id as usize, &mut row);
                assert!(layout.put_state(&widths, &row, &mut state));
                assert_eq!(got, &state[at..at + w], "column {column}, group {id}");
            }
            at += w;
        }
    }
}

#[test]
fn a_header_gives_back_only_widths_its_columns_take() {
    // Columns: the shared count, SUM, MIN and MAX's values, and the float states' words.
    let layout = Layout::new(&AGGS, &SHARED);
    let widths = [2, 16, 1, 4, 16, 16, 32];
    let mut description = vec![0; 14];
    layout.describe(&widths, &mut description);
    let mut got = [0; 7];
    assert!(layout.described(&description, &mut got));
    assert_eq!(got, widths);
    let bad = [
        (0, Op::Sum.code(), "another column's kind"),
        (1, 3, "a width no column takes"),
        (1, 16, "a count at 16 bytes"),
        (9, 8, "a float state's words at 8 bytes"),
        (10, Op::Words(Agg::MinFloat).code(), "another float state"),
        (13, 16, "a codeviation's words at 16 bytes"),
    ];
    for (at, byte, case) in bad {
        let mut changed = description.clone();
        changed[at] = byte;
        assert!(!layout.described(&changed, &mut got), "{case}");
    }
    assert!(
        !layout.described(&description[..12], &mut got),
        "too few columns"
    );
}
