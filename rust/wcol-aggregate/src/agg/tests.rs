use super::*;
use crate::columns::{Columns, Layout};
use crate::testutil::hll::Hll;
use crate::testutil::{read_at, runs_of, write_at, Grouped, Rng, NO_GROUP};

/// A combiner's update of `rows`, `rw` words each, by `groups`, a group a row
/// ([`runs_of`]): loaded into columns at their widest, updated, and read back as rows.
fn update(
    aggs: &[Agg],
    rows: &mut [u64],
    rw: usize,
    groups: &[u32],
    inputs: &[(Input, i8)],
) -> Result<(), AggError> {
    let mut c = Columns::of_rows(&Layout::new(aggs, &[]), rows, rw);
    let result = c.update(runs_of(groups).runs(), inputs);
    c.rows(rows, rw);
    result
}

/// [`update`]'s held states.
fn update_held(
    aggs: &[Agg],
    rows: &mut [u64],
    rw: usize,
    arena: &mut Arena,
    groups: &[u32],
    inputs: &[(Input, i8)],
) -> Result<usize, AggError> {
    let mut c = Columns::of_rows(&Layout::new(aggs, &[]), rows, rw);
    let result = c.update_held(arena, runs_of(groups).runs(), inputs, text::MAX_TEXT);
    c.rows(rows, rw);
    result
}

#[test]
fn dictionary_entries_read_at_their_width() {
    let ints = IntEntries::Int32(&[0xFE, 0xFF, 0xFF, 0xFF, 7, 0, 0, 0]);
    assert_eq!([ints.get(0), ints.get(1)], [-2, 7]);
    assert_eq!(IntEntries::Bools(&[0, 1]).get(1), 1);
    let wide = i64::MIN.to_le_bytes();
    assert_eq!(IntEntries::Int64(&wide).get(0), i64::MIN);
    let floats = FloatEntries::Float(&1.5f32.to_le_bytes()).get(0);
    assert_eq!(floats, 1.5);
    let double = (-0.25f64).to_le_bytes();
    assert_eq!(FloatEntries::Double(&double).get(0), -0.25);
}

const ALL: [Agg; 7] = [
    Agg::Count,
    Agg::SumInt,
    Agg::SumFloat,
    Agg::MinInt,
    Agg::MaxInt,
    Agg::MinFloat,
    Agg::MaxFloat,
];

fn row(aggs: &[Agg], states: &[State]) -> Vec<u64> {
    let mut out = vec![0; row_words(aggs)];
    for (i, &state) in states.iter().enumerate() {
        write_at(aggs, &mut out, i, state).unwrap();
    }
    out
}

/// Merge rows without sketches.
fn merge(aggs: &[Agg], dst: &mut [u64], src: &[u64]) -> Result<(), AggError> {
    merge_row(aggs, dst, &mut Arena::new(0).unwrap(), src, &[])
}

fn states(aggs: &[Agg], row: &[u64]) -> Vec<State> {
    (0..aggs.len()).map(|i| read_at(aggs, row, i)).collect()
}

/// A state for `agg` from one input value, the way a node would emit it for one row.
fn one(agg: Agg, v: i64) -> State {
    match agg {
        Agg::Count => State::Count(1),
        Agg::SumInt | Agg::MinInt | Agg::MaxInt => State::Int {
            count: 1,
            value: v.into(),
        },
        _ => State::Float {
            count: 1,
            value: v as f64,
        },
    }
}

/// Deterministic values in `-1000..1000`.
fn values(seed: u64, n: usize) -> Vec<i64> {
    let mut rng = Rng::new(seed);
    (0..n).map(|_| rng.below(2000) as i64 - 1000).collect()
}

#[test]
fn merging_single_values_matches_a_direct_computation() {
    for seed in 0..10 {
        let vs = values(seed, 50);
        let mut acc = vec![0; row_words(&ALL)];
        for &v in &vs {
            let src = row(&ALL, &ALL.map(|agg| one(agg, v)));
            merge(&ALL, &mut acc, &src).unwrap();
        }
        let n = vs.len() as u64;
        let sum: i64 = vs.iter().sum();
        let (min, max) = (*vs.iter().min().unwrap(), *vs.iter().max().unwrap());
        let int = |value: i64| State::Int {
            count: n,
            value: value.into(),
        };
        let float = |value: i64| State::Float {
            count: n,
            value: value as f64,
        };
        let expect = [
            State::Count(n),
            int(sum),
            float(sum),
            int(min),
            int(max),
            float(min),
            float(max),
        ];
        assert_eq!(states(&ALL, &acc), expect);
    }
}

#[test]
fn merge_order_and_grouping_do_not_change_the_result() {
    let vs = values(7, 40);
    let singles: Vec<Vec<u64>> = vs
        .iter()
        .map(|&v| row(&ALL, &ALL.map(|agg| one(agg, v))))
        .collect();
    let fold = |rows: &mut dyn Iterator<Item = &Vec<u64>>| {
        let mut acc = vec![0; row_words(&ALL)];
        for r in rows {
            merge(&ALL, &mut acc, r).unwrap();
        }
        acc
    };
    let forward = fold(&mut singles.iter());
    let backward = fold(&mut singles.iter().rev());
    let halves = [
        fold(&mut singles[..13].iter()),
        fold(&mut singles[13..].iter()),
    ];
    let regrouped = fold(&mut halves.iter());
    // Small whole numbers sum exactly in f64, so even the float sum is order-independent.
    assert_eq!(forward, backward);
    assert_eq!(forward, regrouped);
}

#[test]
fn empty_states_are_identities_whatever_their_other_words_hold() {
    let full = row(&ALL, &ALL.map(|agg| one(agg, 5)));
    let mut garbage = vec![0xdead_beef_u64; row_words(&ALL)];
    for (_, span) in spans(&ALL) {
        garbage[span.start] = 0;
    }
    let mut into_garbage = garbage.clone();
    merge(&ALL, &mut into_garbage, &full).unwrap();
    assert_eq!(into_garbage, full);
    let mut from_garbage = full.clone();
    merge(&ALL, &mut from_garbage, &garbage).unwrap();
    assert_eq!(from_garbage, full);
}

#[test]
fn overflow_leaves_the_whole_row_unchanged() {
    let aggs = [Agg::Count, Agg::SumInt];
    let big = State::Int {
        count: 1,
        value: i128::MAX,
    };
    let mut dst = row(&aggs, &[State::Count(1), big]);
    let before = dst.clone();
    let src = row(&aggs, &[State::Count(1), big]);
    assert_eq!(merge(&aggs, &mut dst, &src), Err(AggError::Overflow));
    assert_eq!(dst, before);

    let aggs = [Agg::SumInt, Agg::Count];
    let mut dst = row(&aggs, &[one(Agg::SumInt, 1), State::Count(MAX_COUNT)]);
    let before = dst.clone();
    let src = row(&aggs, &[one(Agg::SumInt, 1), State::Count(1)]);
    assert_eq!(merge(&aggs, &mut dst, &src), Err(AggError::Overflow));
    assert_eq!(dst, before);
}

#[test]
fn counts_stop_at_the_wire_range() {
    let aggs = [Agg::Count];
    let mut dst = row(&aggs, &[State::Count(MAX_COUNT - 1)]);
    merge(&aggs, &mut dst, &row(&aggs, &[State::Count(1)])).unwrap();
    assert_eq!(read_at(&aggs, &dst, 0), State::Count(MAX_COUNT));
    let mut r = vec![0; 1];
    assert_eq!(
        write_at(&aggs, &mut r, 0, State::Count(MAX_COUNT + 1)),
        Err(AggError::Overflow)
    );
}

#[test]
fn sums_keep_the_full_i128_range() {
    let aggs = [Agg::SumInt];
    let at = |value: i128| State::Int { count: 1, value };
    let mut dst = row(&aggs, &[at(i128::from(i64::MAX) << 40)]);
    merge(&aggs, &mut dst, &row(&aggs, &[at(-1)])).unwrap();
    assert_eq!(
        read_at(&aggs, &dst, 0),
        State::Int {
            count: 2,
            value: (i128::from(i64::MAX) << 40) - 1
        }
    );
}

#[test]
fn float_min_skips_nan_max_returns_it_and_signed_zeros_are_equal() {
    let aggs = [Agg::MinFloat, Agg::MaxFloat];
    let at = |value: f64| State::Float { count: 1, value };
    let mut acc = vec![0; row_words(&aggs)];
    for v in [f64::NAN, 2.0, -0.0, f64::INFINITY] {
        merge(&aggs, &mut acc, &row(&aggs, &[at(v), at(v)])).unwrap();
    }
    let State::Float { value: min, .. } = read_at(&aggs, &acc, 0) else {
        panic!()
    };
    let State::Float { value: max, .. } = read_at(&aggs, &acc, 1) else {
        panic!()
    };
    assert_eq!(min.to_bits(), 0.0f64.to_bits());
    assert!(max.is_nan());

    let mut only_nan = vec![0; row_words(&aggs)];
    merge(
        &aggs,
        &mut only_nan,
        &row(&aggs, &[at(f64::NAN), at(f64::NAN)]),
    )
    .unwrap();
    assert!(matches!(read_at(&aggs, &only_nan, 0), State::Float { value, .. } if value.is_nan()));
}

/// The test model's sketch of `values`, encoded.
fn model_sketch(values: impl IntoIterator<Item = i64>) -> (Hll, Vec<u8>) {
    let mut hll = Hll::new();
    for v in values {
        hll.insert_i64(v);
    }
    let bytes = encoded(&hll);
    (hll, bytes)
}

fn encoded(hll: &Hll) -> Vec<u8> {
    let mut bytes = Vec::new();
    hll.encode(&mut bytes);
    bytes
}

/// `aggs`' row of `counts`, its sketches `sketches` laid end to end, as a frame holds them,
/// and their bytes. Every aggregate but a sketch is a count.
fn sketch_row(aggs: &[Agg], counts: &[u64], sketches: &[&[u8]]) -> (Vec<u64>, Vec<u8>) {
    let mut row = row(
        aggs,
        &counts.iter().map(|&c| State::Count(c)).collect::<Vec<_>>(),
    );
    let mut bytes = Vec::new();
    let mut sketches = sketches.iter();
    for (_, span) in spans(aggs).filter(|(agg, _)| *agg == Agg::Sketch) {
        let sketch = sketches.next().unwrap();
        row[span.start + 1] = Slot::of(bytes.len()..bytes.len() + sketch.len()).word();
        bytes.extend_from_slice(sketch);
    }
    (row, bytes)
}

#[test]
fn sketches_merge_as_the_model_does() {
    let mut rng = Rng::new(11);
    // Empty, sparse and dense sketches, overlapping or not, and ranks up to the highest.
    let sizes = [0, 1, 40, 3_000, 5_461, 5_462, 20_000, 200_000];
    let mut arena = Arena::new(1 << 20).unwrap();
    for &a in &sizes {
        for &b in &sizes {
            let start = rng.below(100_000) as i64;
            let (mut model, ours) = model_sketch(0..a);
            let (theirs, other) = model_sketch(start..start + b);
            arena.clear();
            let mut row = vec![0; 2];
            let (first, bytes) = sketch_row(&[Agg::Sketch], &[a as u64 + 1], &[&ours]);
            merge_row(&[Agg::Sketch], &mut row, &mut arena, &first, &bytes).unwrap();
            let (src, bytes) = sketch_row(&[Agg::Sketch], &[b as u64 + 1], &[&other]);
            merge_row(&[Agg::Sketch], &mut row, &mut arena, &src, &bytes).unwrap();
            model.merge(&theirs);
            assert_eq!(
                held_in(Kind::Sketch, &row, arena.bytes()),
                encoded(&model),
                "{a} and {b}"
            );
            assert_eq!(row[0], (a + b + 2) as u64);
        }
    }
}

/// `rows`' codeviation, each run of `cut` rows a partial of its own, merged in `order`.
fn codeviation(rows: &[Option<[f64; 2]>], cut: usize, order: &mut Rng) -> Codeviation {
    let present: Vec<u8> = rows.iter().map(|row| u8::from(row.is_some())).collect();
    let mut offsets = vec![0];
    let mut bytes = Vec::new();
    for row in rows {
        row.iter()
            .flatten()
            .for_each(|x| bytes.extend(x.to_le_bytes()));
        offsets.push(bytes.len() as u32);
    }
    let mut partials: Vec<[u64; 4]> = (0..rows.len())
        .step_by(cut)
        .map(|at| {
            let end = rows.len().min(at + cut);
            let pairs = Input::Text {
                values: TextRows {
                    starts: &offsets[at..=end],
                    lengths: None,
                    bytes: &bytes,
                },
                present: &present[at..end],
            };
            let mut state = [0; 4];
            let runs = Runs {
                groups: &[0],
                heads: &[0],
                kept: Kept::All,
                start: 0,
                end: end - at,
            };
            codeviations(&mut state, |_| 0..4, runs, pairs).unwrap();
            state
        })
        .collect();
    while partials.len() > 1 {
        let taken = partials.swap_remove(order.below(partials.len() as u64) as usize);
        let into = order.below(partials.len() as u64) as usize;
        apply(Agg::Codeviation, &mut partials[into], &taken);
    }
    Codeviation::of(&partials[0])
}

/// Against integers' exact answer: the error is a rounding of the means, however the rows
/// are split and in whatever order they merge.
#[test]
fn a_codeviation_is_exact_but_for_rounding_the_means_in_any_split_and_order() {
    let mut rng = Rng::new(61);
    for case in 0..600 {
        let rows = 1 + rng.below(90) as usize;
        let mut up_to = |bits: u64| {
            let bits = rng.below(bits);
            rng.below(1 << bits)
        };
        let (spread, mean) = (1 + up_to(20), [up_to(50) as i64, up_to(50) as i64]);
        let pairs: Vec<Option<[i64; 2]>> = (0..rows)
            .map(|_| {
                let pair = mean.map(|mean| mean + rng.below(spread) as i64);
                (rng.below(5) > 0).then_some(pair)
            })
            .collect();
        let floats: Vec<_> = (pairs.iter())
            .map(|pair| pair.map(|pair| pair.map(|x| x as f64)))
            .collect();
        let cut = 1 + rng.below(rows as u64) as usize;
        let state = codeviation(&floats, cut, &mut rng);
        let kept: Vec<[i128; 2]> = (pairs.iter().flatten())
            .map(|pair| pair.map(i128::from))
            .collect();
        let n = kept.len() as i128;
        assert_eq!(i128::from(state.count), n);
        let sum = |of: &dyn Fn(&[i128; 2]) -> i128| kept.iter().map(of).sum::<i128>();
        let products = n * sum(&|p| p[0] * p[1]) - sum(&|p| p[0]) * sum(&|p| p[1]);
        let exact = products as f64 / n.max(1) as f64;
        // A mean is off by a few of its last bits, and so is each deviation from it.
        let last = mean.map(|mean| (mean as f64 + spread as f64) * f64::EPSILON);
        let off = 4.0 * n as f64 * spread as f64 * (last[0] + last[1])
            + 1e-13 * spread as f64 * spread as f64 * n as f64;
        assert!(
            (state.sum - exact).abs() <= off,
            "case {case}: {} for {exact}, off by more than {off}",
            state.sum
        );
    }
}

#[test]
fn a_codeviation_of_one_value_or_of_equal_ones_is_0_and_passes_infinities_on() {
    let mut rng = Rng::new(67);
    let mut of = |values: &[f64], cut: usize| {
        let rows: Vec<_> = values.iter().map(|&x| Some([x, x])).collect();
        codeviation(&rows, cut, &mut rng).sum
    };
    for x in [0.1, -7.0, 1e300, f64::NAN, f64::INFINITY] {
        assert_eq!(of(&[x], 1), 0.0, "{x}");
    }
    for cut in [1, 3, 1000] {
        assert_eq!(of(&[0.1; 1000], cut), 0.0);
        assert_eq!(of(&[1e200, -1e200, 1e200], cut), f64::INFINITY);
        for x in [f64::NAN, f64::INFINITY] {
            assert!(of(&[1.0, x, 2.0], cut).is_nan(), "{x}");
        }
    }
}

#[test]
fn an_empty_sketch_state_takes_the_other_and_its_stale_slot_is_ignored() {
    let (_, sketch) = model_sketch(0..9_000);
    let aggs = [Agg::Sketch];
    let (full, bytes) = sketch_row(&aggs, &[9_000], &[&sketch]);
    // A stale slot reaching past any holder's bytes.
    let stale = [0, Slot::of(1 << 30..1 << 31).word()];
    let mut arena = Arena::new(1 << 16).unwrap();
    let mut row = stale;
    merge_row(&aggs, &mut row, &mut arena, &full, &bytes).unwrap();
    assert_eq!(
        (row[0], held_in(Kind::Sketch, &row, arena.bytes())),
        (9_000, &sketch[..])
    );
    let before = (row, arena.used());
    merge_row(&aggs, &mut row, &mut arena, &stale, &bytes).unwrap();
    assert_eq!((row, arena.used()), before);
    // An empty state's sketch is the empty sketch, and writing a count leaves the slot.
    assert_eq!(held_in(Kind::Sketch, &stale, &[]), sketch::EMPTY);
    write(Agg::Sketch, &mut row, State::Count(3)).unwrap();
    assert_eq!(row, [3, before.0[1]]);
}

#[test]
fn a_full_arena_leaves_the_row_and_the_arena_unchanged() {
    let aggs = [Agg::Count, Agg::Sketch, Agg::Sketch];
    let (_, small) = model_sketch(0..3);
    let (_, dense) = model_sketch(0..20_000);
    let (first, bytes) = sketch_row(&aggs, &[1, 1, 1], &[&small, &small]);
    let place = |arena: &mut Arena| {
        let mut row = vec![0; row_words(&aggs)];
        merge_row(&aggs, &mut row, arena, &first, &bytes).unwrap();
        row
    };
    let placed = Arena::new(1 << 16)
        .map(|mut a| (place(&mut a), a.used()))
        .unwrap()
        .1;
    // Room for the first sketch's dense slot, but not for both.
    let mut arena = Arena::new(placed + sketch::DENSE_BYTES + 1).unwrap();
    let mut row = place(&mut arena);
    let (src, bytes) = sketch_row(&aggs, &[1, 1, 1], &[&dense, &dense]);
    let before = (row.clone(), arena.bytes().to_vec());
    assert_eq!(
        merge_row(&aggs, &mut row, &mut arena, &src, &bytes),
        Err(AggError::Full)
    );
    assert_eq!((row.clone(), arena.bytes().to_vec()), before);
    // The holder moves its sketches to a bigger arena and merges again.
    let mut bigger = Arena::new(1 << 16).unwrap();
    copy_held(&aggs, &mut row, arena.bytes(), &mut bigger).unwrap();
    merge_row(&aggs, &mut row, &mut bigger, &src, &bytes).unwrap();
    for (_, span) in spans(&aggs).skip(1) {
        assert_eq!(
            held_in(Kind::Sketch, &row[span], bigger.bytes()),
            &dense[..]
        );
    }
}

#[test]
fn a_sketch_beside_other_aggregates_merges_and_overflows_as_they_do() {
    let aggs = [Agg::Count, Agg::Sketch, Agg::SumInt];
    let (_, a) = model_sketch(0..10);
    let (_, b) = model_sketch(5..50);
    let build = |count: u64, sketch: &[u8]| {
        let (mut row, bytes) = sketch_row(&aggs[..2], &[count, count], &[sketch]);
        row.extend([0; 3]);
        write_at(&aggs, &mut row, 2, one(Agg::SumInt, 2)).unwrap();
        (row, bytes)
    };
    let mut arena = Arena::new(1 << 16).unwrap();
    let mut dst = vec![0; row_words(&aggs)];
    let (src, bytes) = build(10, &a);
    merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
    let (src, bytes) = build(45, &b);
    merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
    let (_, union) = model_sketch(0..50);
    let sketch = spans(&aggs).nth(1).unwrap().1;
    assert_eq!(
        held_in(Kind::Sketch, &dst[sketch], arena.bytes()),
        &union[..]
    );
    assert_eq!(read_at(&aggs, &dst, 0), State::Count(55));
    assert_eq!(read_at(&aggs, &dst, 1), State::Count(55));
    assert_eq!(read_at(&aggs, &dst, 2), State::Int { count: 2, value: 4 });

    let (mut dst, _) = build(MAX_COUNT, &a);
    let before = (dst.clone(), arena.used());
    assert_eq!(
        merge_row(&aggs, &mut dst, &mut arena, &src, &bytes),
        Err(AggError::Overflow)
    );
    assert_eq!((dst, arena.used()), before);
}

#[test]
fn states_round_trip_and_a_mismatched_type_is_rejected() {
    let expect = ALL.map(|agg| one(agg, -42));
    assert_eq!(states(&ALL, &row(&ALL, &expect)), expect);
    let mut r = vec![0; row_words(&ALL)];
    assert_eq!(
        write_at(&ALL, &mut r, 0, one(Agg::SumInt, 1)),
        Err(AggError::Mismatch)
    );
    assert_eq!(
        write_at(&ALL, &mut r, 1, State::Count(1)),
        Err(AggError::Mismatch)
    );
    assert_eq!(
        write_at(&ALL, &mut r, 3, one(Agg::MinFloat, 1)),
        Err(AggError::Mismatch)
    );
}

/// Row `i`'s raw values for one aggregate, as a scan reads them, some NULL, with extremes
/// and float specials among them; and the same values as a dictionary column, row `i` at
/// entry `ids[i]`.
struct Raw {
    ints: Vec<i64>,
    floats: Vec<f64>,
    present: Vec<u8>,
    ids: Vec<u32>,
    /// INT64 and DOUBLE entries, as their pages hold them.
    int_entries: Vec<u8>,
    float_entries: Vec<u8>,
}

fn raw(rng: &mut Rng, n: usize) -> Raw {
    let specials = [i64::MIN, i64::MAX, -1, 0, 1];
    let floats = [
        f64::NAN,
        -0.0,
        0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1.5,
        -2.25,
    ];
    let ints: Vec<i64> = (0..n)
        .map(|_| match rng.below(4) {
            0 => specials[rng.below(5) as usize],
            _ => rng.next() as i64 >> rng.below(64),
        })
        .collect();
    let floats: Vec<f64> = (0..n)
        .map(|_| match rng.below(3) {
            0 => floats[rng.below(7) as usize],
            _ => (rng.next() as i64 >> 20) as f64 / 7.0,
        })
        .collect();
    let present = (0..n).map(|_| (rng.below(5) != 0) as u8 * rng.below(256).max(1) as u8);
    Raw {
        present: present.collect(),
        ids: (0..n as u32).rev().collect(),
        int_entries: ints.iter().rev().flat_map(|v| v.to_le_bytes()).collect(),
        float_entries: floats.iter().rev().flat_map(|v| v.to_le_bytes()).collect(),
        ints,
        floats,
    }
}

/// `agg`'s input from `raw`, in one of the shapes a scan's column has.
fn input(agg: Agg, raw: &Raw, shape: u64) -> Input<'_> {
    let present = &raw.present[..];
    let float = matches!(agg, Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat);
    match (shape % 3, float) {
        (0, _) if agg == Agg::Count => Input::Rows,
        (1, _) if agg == Agg::Count => Input::Present(present),
        (0, false) => Input::Int {
            values: IntRows::I64(&raw.ints),
            present,
        },
        (0, true) => Input::Float {
            values: FloatRows::F64(&raw.floats),
            present,
        },
        (1, false) => Input::IntDict {
            ids: &raw.ids,
            entries: IntEntries::Int64(&raw.int_entries),
            present,
        },
        (1, true) => Input::FloatDict {
            ids: &raw.ids,
            entries: FloatEntries::Double(&raw.float_entries),
            present,
        },
        // A sketch of floats, or a COUNT of them.
        _ if agg == Agg::Sketch || agg == Agg::Count => Input::Float {
            values: FloatRows::F64(&raw.floats),
            present,
        },
        _ => input(agg, raw, 0),
    }
}

/// Row `i`'s one-value partial for `agg`, as the scan builds it today from `raw`: its
/// state, and its sketch's value.
fn partial(agg: Agg, raw: &Raw, input: Input, offset: i8, i: usize) -> (State, Option<i64>) {
    let float = matches!(input, Input::Float { .. } | Input::FloatDict { .. });
    let n = match input {
        Input::Rows => 1,
        _ => u64::from(raw.present[i] != 0),
    };
    match agg {
        Agg::Count => (State::Count(n), None),
        Agg::Sketch => {
            let v = if float {
                float_key(raw.floats[i]) as i64
            } else {
                raw.ints[i]
            };
            (State::Count(n), (n == 1).then_some(v))
        }
        Agg::SumInt | Agg::MinInt | Agg::MaxInt => {
            let value = (i128::from(raw.ints[i]) + i128::from(offset)) * i128::from(n);
            (State::Int { count: n, value }, None)
        }
        _ => {
            let value = if n == 1 {
                raw.floats[i] + f64::from(offset)
            } else {
                0.0
            };
            (State::Float { count: n, value }, None)
        }
    }
}

const EVERY: [Agg; 8] = [
    Agg::Count,
    Agg::SumInt,
    Agg::SumFloat,
    Agg::MinInt,
    Agg::MaxInt,
    Agg::MinFloat,
    Agg::MaxFloat,
    Agg::Sketch,
];

/// Make every NaN among `rows`' float sums the one NaN: which NaN an addition gives, its sign
/// bit included, neither Rust nor Wasm fixes, and on x86-64 as Wasm the two ways differ.
fn with_one_nan(aggs: &[Agg], rows: &mut [u64]) {
    for row in rows.chunks_exact_mut(row_words(aggs)) {
        for (_, span) in spans(aggs).filter(|&(agg, _)| agg == Agg::SumFloat) {
            let sum = &mut row[span.start + 1];
            if f64::from_bits(*sum).is_nan() {
                *sum = f64::NAN.to_bits();
            }
        }
    }
}

#[test]
fn updating_with_raw_values_holds_what_merging_one_value_partials_does() {
    // Rows of random aggregates over a few groups, some rows filtered out or all of them,
    // from a row within a word: every state, sketch and arena byte as the scan's one-row
    // partials merged would leave them, a row at a time. Runs may be of a row, or of one
    // group one after another; some batches hold more runs than an update takes at once.
    let mut rng = Rng::new(23);
    for case in 0..600 {
        let aggs: Vec<Agg> = (0..1 + rng.below(4))
            .map(|_| EVERY[rng.below(8) as usize])
            .collect();
        let (rw, n, groups) = (
            row_words(&aggs),
            1 + rng.below([150, 700][case % 2]) as usize,
            1 + rng.below(6),
        );
        // Aggregates of one column share its slices, and its fold where they can; some
        // columns have no NULL.
        let columns: Vec<(Raw, u64)> = (0..1 + rng.below(2))
            .map(|_| (raw(&mut rng, n), rng.next()))
            .map(|(mut raw, shape)| {
                raw.present
                    .iter_mut()
                    .for_each(|p| *p |= u8::from(shape % 4 == 0));
                (raw, shape)
            })
            .collect();
        let raws: Vec<&Raw> = aggs
            .iter()
            .map(|_| &columns[rng.below(columns.len() as u64) as usize].0)
            .collect();
        let inputs: Vec<(Input, i8)> = aggs
            .iter()
            .zip(&raws)
            .map(|(&agg, &raw)| {
                let shape = columns
                    .iter()
                    .find(|(c, _)| core::ptr::eq(c, raw))
                    .unwrap()
                    .1;
                (input(agg, raw, shape), rng.next() as i8)
            })
            .collect();
        // Rows in no order, in runs of a group with filtered rows among them, or keyless.
        // One row in `dropped` dropped, none for 0.
        let (mut group, dropped) = (0, [8, 0, 8, 2, 1][case % 5]);
        let ids: Vec<u32> = (0..n)
            .map(
                |_| match (case % 3, dropped > 0 && rng.below(dropped) == 0) {
                    (_, true) => NO_GROUP,
                    (0, _) => rng.below(groups) as u32,
                    (1, _) => {
                        if rng.below(10) == 0 {
                            group = rng.below(groups) as u32;
                        }
                        group
                    }
                    _ => 0,
                },
            )
            .collect();
        let (mut merged, mut updated) =
            (vec![0; groups as usize * rw], vec![0; groups as usize * rw]);
        let (mut merged_arena, mut updated_arena) =
            (Arena::new(1 << 20).unwrap(), Arena::new(1 << 20).unwrap());
        for (i, &id) in ids.iter().enumerate().filter(|&(_, &id)| id != NO_GROUP) {
            let (mut src, mut sketches) = (vec![0; rw], Vec::new());
            for (((agg, span), &(input, offset)), &raw) in spans(&aggs).zip(&inputs).zip(&raws) {
                let offset = if agg == Agg::Sketch { 0 } else { offset };
                let (state, sketched) = partial(agg, raw, input, offset, i);
                write(agg, &mut src[span.clone()], state).unwrap();
                if let Some(v) = sketched {
                    let one = sketch::of_value(v);
                    src[span.start + 1] =
                        Slot::of(sketches.len()..sketches.len() + one.len()).word();
                    sketches.extend_from_slice(&one);
                }
            }
            let dst = &mut merged[id as usize * rw..][..rw];
            merge_row(&aggs, dst, &mut merged_arena, &src, &sketches).unwrap();
        }
        let split = rng.below(4);
        let grouped = Grouped::at(&ids, rng.below(64) as usize, |_| rng.below(4) < split);
        let mut c = Columns::of_rows(&Layout::new(&aggs, &[]), &updated, rw);
        let applied = c.update_held(&mut updated_arena, grouped.runs(), &inputs, text::MAX_TEXT);
        assert_eq!(applied, Ok(n), "case {case}");
        c.update(grouped.runs(), &inputs).unwrap();
        c.rows(&mut updated, rw);
        with_one_nan(&aggs, &mut updated);
        with_one_nan(&aggs, &mut merged);
        assert_eq!(updated, merged, "case {case}: {aggs:?}");
        assert_eq!(
            updated_arena.bytes(),
            merged_arena.bytes(),
            "case {case}: {aggs:?}"
        );
    }
}

#[test]
fn an_update_that_overflows_stops_at_that_row_with_the_rows_before_applied() {
    // Group 0 takes row 0; group 1, at its limit, fails row 1 unchanged.
    let ids = [0, 1, 0];
    let values = [5, 7, 9];
    let int = Input::Int {
        values: IntRows::I64(&values),
        present: &[1; 3],
    };
    for (agg, input, full) in [
        (Agg::Count, Input::Rows, State::Count(MAX_COUNT)),
        (
            Agg::SumInt,
            int,
            State::Int {
                count: 1,
                value: i128::MAX - 6,
            },
        ),
        (
            Agg::MinInt,
            int,
            State::Int {
                count: MAX_COUNT,
                value: 0,
            },
        ),
        (
            Agg::MaxFloat,
            Input::Float {
                values: FloatRows::F64(&[0.5, 1.5, 2.5]),
                present: &[1; 3],
            },
            State::Float {
                count: MAX_COUNT,
                value: 0.0,
            },
        ),
    ] {
        let mut rows = vec![0; 2 * agg.words()];
        write(agg, &mut rows[agg.words()..], full).unwrap();
        let before = rows[agg.words()..].to_vec();
        let result = update(&[agg], &mut rows, agg.words(), &ids, &[(input, 0)]);
        assert_eq!(result, Err(AggError::Overflow), "{agg:?}");
        assert_eq!(
            rows[agg.words()..],
            before[..],
            "{agg:?}: the failing row's state"
        );
        let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) =
            read(agg, &rows[..agg.words()]);
        assert_eq!(count, 1, "{agg:?}: row 0 applied");
    }
}

#[test]
fn a_run_that_overflows_leaves_its_group_as_it_was() {
    // One run of three rows, a filtered row and a NULL among them: its sum, or its count,
    // only overflows once the run is folded.
    let ids = [4, NO_GROUP, 4, 4, 4];
    let values = [5, 1000, 7, 1000, 9];
    let present = [1, 1, 1, 0, 1];
    let int = Input::Int {
        values: IntRows::I64(&values),
        present: &present,
    };
    let (sum, count) = (
        State::Int {
            count: 1,
            value: i128::MAX - 20,
        },
        State::Count(MAX_COUNT - 2),
    );
    let sum_after = State::Int {
        count: 3,
        value: i128::MAX - 20 + 12,
    };
    for (agg, full, after) in [
        (Agg::SumInt, sum, sum_after),
        (Agg::Count, count, State::Count(MAX_COUNT)),
    ] {
        let w = agg.words();
        let mut rows = vec![0; 5 * w];
        write(agg, &mut rows[4 * w..], full).unwrap();
        let before = rows.clone();
        let result = update(&[agg], &mut rows, w, &ids, &[(int, 0)]);
        assert_eq!(result, Err(AggError::Overflow), "{agg:?}");
        assert_eq!(rows, before, "{agg:?}");
        // Without its last row the run fits.
        let mut ids = ids;
        ids[4] = NO_GROUP;
        update(&[agg], &mut rows, w, &ids, &[(int, 0)]).unwrap();
        assert_eq!(read(agg, &rows[4 * w..]), after, "{agg:?}");
    }
}

#[test]
fn aggregates_of_one_column_and_its_offsets_share_one_fold() {
    // Q29's shape: SUM(c), SUM(c + 1), … SUM(c + 89), keyless, with MIN, MAX and COUNT of
    // c and COUNT(*) beside them.
    let mut rng = Rng::new(29);
    let n = 1000;
    let values: Vec<i64> = (0..n).map(|_| rng.below(4000) as i64 - 1000).collect();
    let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(9) != 0)).collect();
    let ids: Vec<u32> = (0..n)
        .map(|_| if rng.below(5) == 0 { NO_GROUP } else { 0 })
        .collect();
    let c = Input::Int {
        values: IntRows::I64(&values),
        present: &present,
    };
    let mut aggs = vec![Agg::SumInt; 90];
    let mut inputs: Vec<(Input, i8)> = (0..90).map(|k| (c, k as i8)).collect();
    aggs.extend([Agg::MinInt, Agg::MaxInt, Agg::Count, Agg::Count]);
    inputs.extend([(c, -3), (c, 4), (c, 0), (Input::Rows, 0)]);
    let rw = row_words(&aggs);
    let mut rows = vec![0; rw];
    update(&aggs, &mut rows, rw, &ids, &inputs).unwrap();
    let kept: Vec<i64> = (0..n)
        .filter(|&i| ids[i] != NO_GROUP && present[i] != 0)
        .map(|i| values[i])
        .collect();
    let count = kept.len() as u64;
    let sum: i128 = kept.iter().map(|&v| i128::from(v)).sum();
    let int = |value| State::Int { count, value };
    let (min, max) = (kept.iter().min().unwrap(), kept.iter().max().unwrap());
    let mut expect: Vec<State> = (0..90).map(|k| int(sum + k * i128::from(count))).collect();
    expect.extend([
        int(i128::from(*min) - 3),
        int(i128::from(*max) + 4),
        State::Count(count),
        State::Count(ids.iter().filter(|&&g| g != NO_GROUP).count() as u64),
    ]);
    let got: Vec<State> = spans(&aggs)
        .map(|(agg, span)| read(agg, &rows[span]))
        .collect();
    assert_eq!(got, expect);
}

/// A column at a narrower width updates as its values widened do: INT32 and booleans as
/// `i64`, FLOAT as `f64`, sketches included, and a fold shared between aggregates of one
/// input reads it once whatever its width.
#[test]
fn narrow_inputs_update_as_their_widened_values() {
    let mut rng = Rng::new(32);
    let n = 600;
    let int32: Vec<i32> = (0..n).map(|_| rng.next() as i32).collect();
    let bools: Vec<u8> = (0..n).map(|_| rng.below(2) as u8).collect();
    let specials = [f32::NAN, -0.0, 0.0, f32::INFINITY, f32::MIN_POSITIVE];
    let float32: Vec<f32> = (0..n)
        .map(|_| match rng.below(4) {
            0 => specials[rng.below(5) as usize],
            _ => rng.next() as i32 as f32 / 7.0,
        })
        .collect();
    let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(6) != 0)).collect();
    let groups: Vec<u32> = (0..n)
        .map(|_| match rng.below(7) {
            0 => NO_GROUP,
            g => (g as u32 + rng.below(2) as u32) / 3,
        })
        .collect();
    let int_cases: [(IntRows, Vec<i64>); 2] = [
        (
            IntRows::I32(&int32),
            int32.iter().map(|&v| v.into()).collect(),
        ),
        (
            IntRows::Bools(&bools),
            bools.iter().map(|&v| v.into()).collect(),
        ),
    ];
    let int_aggs = [
        Agg::SumInt,
        Agg::MinInt,
        Agg::MaxInt,
        Agg::Count,
        Agg::Sketch,
    ];
    for (narrow, wide) in &int_cases {
        let at = |values| Input::Int {
            values,
            present: &present,
        };
        let same = |aggs: &[Agg], offsets: &[i8]| {
            let rw = row_words(aggs);
            let rows = |input: Input| {
                let inputs: Vec<_> = offsets.iter().map(|&k| (input, k)).collect();
                let mut rows = vec![0; rw * 3];
                let mut arena = Arena::new(1 << 16).unwrap();
                update(aggs, &mut rows, rw, &groups, &inputs).unwrap();
                let done = update_held(aggs, &mut rows, rw, &mut arena, &groups, &inputs);
                assert_eq!(done.unwrap(), n);
                (rows, arena.bytes().to_vec())
            };
            assert_eq!(rows(at(*narrow)), rows(at(IntRows::I64(wide))));
        };
        same(&int_aggs, &[0, 3, -2, 0, 0]);
    }
    let wide: Vec<f64> = float32.iter().map(|&v| v.into()).collect();
    let float_aggs = [Agg::SumFloat, Agg::MinFloat, Agg::MaxFloat, Agg::Sketch];
    let rw = row_words(&float_aggs);
    let rows = |values| {
        let input = Input::Float {
            values,
            present: &present,
        };
        let inputs: Vec<_> = [0, 1, -1, 0].iter().map(|&k| (input, k)).collect();
        let mut rows = vec![0; rw * 3];
        let mut arena = Arena::new(1 << 16).unwrap();
        update(&float_aggs, &mut rows, rw, &groups, &inputs).unwrap();
        let done = update_held(&float_aggs, &mut rows, rw, &mut arena, &groups, &inputs);
        assert_eq!(done.unwrap(), n);
        (rows, arena.bytes().to_vec())
    };
    assert_eq!(rows(FloatRows::F32(&float32)), rows(FloatRows::F64(&wide)));
}

/// Values of at most 32 bits sum in an `i64` a run: at their extremes, rows or dictionary
/// entries, every row kept or not, their sums are those of the values widened.
#[test]
fn narrow_sums_are_their_widened_values_sums() {
    let n = 5000;
    let int32: Vec<i32> = (0..n).map(|i| [i32::MIN, i32::MAX, -1][i % 3]).collect();
    let wide: Vec<i64> = int32.iter().map(|&v| v.into()).collect();
    let ids: Vec<u32> = (0..n as u32).map(|i| i % 3).collect();
    let entries32: Vec<u8> = int32[..3].iter().flat_map(|v| v.to_le_bytes()).collect();
    let entries64: Vec<u8> = wide[..3].iter().flat_map(|v| v.to_le_bytes()).collect();
    let aggs = [Agg::SumInt, Agg::MinInt, Agg::Count];
    let rw = row_words(&aggs);
    let (all, ones) = (vec![0; n], vec![1; n]);
    let some: Vec<u32> = (0..n).map(|i| [0, NO_GROUP, 0, 0][i % 4]).collect();
    let nulls: Vec<u8> = (0..n).map(|i| u8::from(i % 5 != 0)).collect();
    for (groups, present) in [(&all, &ones), (&some, &ones), (&all, &nulls)] {
        let sums = |input: Input| {
            let mut rows = vec![0; rw];
            update(
                &aggs,
                &mut rows,
                rw,
                groups,
                &[(input, 0), (input, 1), (input, 0)],
            )
            .unwrap();
            rows
        };
        let int = |values| Input::Int { values, present };
        let dict = |entries| Input::IntDict {
            ids: &ids,
            entries,
            present,
        };
        let want = sums(int(IntRows::I64(&wide)));
        assert_eq!(sums(int(IntRows::I32(&int32))), want);
        assert_eq!(sums(dict(IntEntries::Int32(&entries32))), want);
        assert_eq!(sums(dict(IntEntries::Int64(&entries64))), want);
    }
}

#[test]
fn a_sketch_update_that_overflows_its_count_stops_at_that_row() {
    let (aggs, values) = ([Agg::Sketch], [5, 7, 9]);
    let rw = row_words(&aggs);
    let mut rows = vec![0; 2 * rw];
    rows[rw] = MAX_COUNT;
    let mut arena = Arena::new(1 << 16).unwrap();
    let int = Input::Int {
        values: IntRows::I64(&values),
        present: &[1; 3],
    };
    let result = update_held(&aggs, &mut rows, rw, &mut arena, &[0, 1, 0], &[(int, 0)]);
    assert_eq!(result, Err(AggError::Overflow));
    assert_eq!(rows[rw..], [MAX_COUNT, 0], "the failing row's state");
    assert_eq!(rows[0], 1, "row 0 applied");
}

#[test]
fn sketches_stop_at_the_first_row_whose_inserts_do_not_fit() {
    // Two sketches a row in an arena with room for a few rows' new sketches: the row that
    // does not fit changes neither sketch, nor the arena.
    let aggs = [Agg::Sketch, Agg::Count, Agg::Sketch];
    let rw = row_words(&aggs);
    let values: Vec<i64> = (0..64).collect();
    let input = Input::Int {
        values: IntRows::I64(&values),
        present: &[1; 64],
    };
    let inputs = [(input, 0), (Input::Rows, 0), (input, 0)];
    let ids: Vec<u32> = (0..64).collect();
    let mut rows = vec![0; 64 * rw];
    let mut arena = Arena::new(100).unwrap();
    let n = update_held(&aggs, &mut rows, rw, &mut arena, &ids, &inputs).unwrap();
    assert!(0 < n && n < 64, "{n} rows");
    let used = arena.used();
    assert_eq!(rows[n * rw..], vec![0; (64 - n) * rw][..]);
    assert_eq!(
        update_held(&aggs, &mut rows, rw, &mut arena, &ids[n..n + 1], &inputs),
        Ok(0)
    );
    assert_eq!(arena.used(), used);
    for row in rows[..n * rw].chunks(rw) {
        assert_eq!(
            (row[0], row[2], row[3]),
            (1, 0, 1),
            "each sketch took its value"
        );
    }
}

/// A range's kept rows are its set selection bits, from a row within a word to one within
/// another.
#[test]
fn kept_rows_are_a_ranges_set_bits() {
    let kept = [0b1001_0110, 0, 1 << 31 | 1];
    let rows = |range: Range<usize>| {
        let mut cursor = KeptRows::new(&kept, range);
        core::iter::from_fn(|| cursor.next(&kept)).collect::<Vec<_>>()
    };
    assert_eq!(rows(0..96), [1, 2, 4, 7, 64, 95]);
    assert_eq!(rows(2..65), [2, 4, 7, 64]);
    assert_eq!(rows(3..64), [4, 7]);
    assert_eq!(rows(8..95), [64]);
    assert_eq!(rows(40..40), Vec::<usize>::new());
}

/// Runs taken up to a row end there, the run it falls in cut short, and in chunks each end
/// where the next begins: the runs and their kept rows as the whole's.
#[test]
fn runs_cut_and_chunked_keep_their_rows() {
    const X: u32 = NO_GROUP;
    let grouped = Grouped::at(&[X, 2, X, 2, 1, X, 1, 2, X, 0], 30, |_| false);
    let runs = grouped.runs();
    let rows = |runs: Runs| {
        let each = runs
            .each()
            .map(|(g, rows)| (g, runs.kept_rows(rows).collect()));
        each.collect::<Vec<(usize, Vec<usize>)>>()
    };
    let all = [(2, vec![1, 3]), (1, vec![4, 6]), (2, vec![7]), (0, vec![9])];
    assert_eq!(rows(runs), all);
    assert_eq!(rows(runs.upto(6)), [(2, vec![1, 3]), (1, vec![4])]);
    assert_eq!(rows(runs.upto(4)), [(2, vec![1, 3])]);
    assert!(rows(runs.upto(0)).is_empty());
    assert_eq!(runs.upto(6).kept_count(0..6), 3);
    let chunked: Vec<_> = runs.chunks(3).flat_map(rows).collect();
    assert_eq!(chunked, all);
}

/// Few groups' short runs list as a run a group, of the kept rows in their order: an empty one
/// for a group without rows. Long runs, or more groups than a listing has room for, stay runs.
#[test]
fn few_groups_short_runs_list_by_group() {
    const X: u32 = NO_GROUP;
    let grouped = Grouped::at(&[X, 3, 1, X, 1, 3, 0, 3, X], 30, |_| false);
    let mut listing = Listing::new();
    let listed = listing.of(grouped.runs()).unwrap();
    let rows: Vec<(usize, Vec<usize>)> = listed
        .each()
        .map(|(g, rows)| (g, listed.kept_rows(rows).collect()))
        .collect();
    let by_group = [vec![6], vec![2, 4], vec![], vec![1, 5, 7]];
    assert_eq!(rows, by_group.into_iter().enumerate().collect::<Vec<_>>());
    // A run is short at 8 rows on average, and a group few at the 64th.
    for (run, groups, lists) in [(8, 2, true), (9, 2, false), (1, 64, true), (1, 65, false)] {
        let ids: Vec<u32> = (0..256).flat_map(|r| vec![r % groups; run]).collect();
        let listed = listing.of(runs_of(&ids).runs()).is_some();
        assert_eq!(listed, lists, "runs of {run}, {groups} groups");
    }
}

/// Aggregates of two columns, whose rows an update lists by group, hold what each holds updated
/// alone, its rows never listed: batch after batch, with NULLs in some, rows dropped, and one
/// group or several that come and go.
#[test]
fn listed_rows_update_as_their_runs_do() {
    let mut rng = Rng::new(31);
    let aggs = EVERY.map(|agg| match agg {
        Agg::Sketch => Agg::Count,
        agg => agg,
    });
    let rw = row_words(&aggs);
    let (mut together, mut alone) = (vec![0; 64 * rw], vec![0; 64 * rw]);
    let mut listed = 0;
    for batch in 0..40 {
        let n = 1 + rng.below(900) as usize;
        let mut columns = [raw(&mut rng, n), raw(&mut rng, n)];
        if batch % 3 == 0 {
            columns.iter_mut().for_each(|raw| raw.present.fill(1));
        }
        let inputs: [(Input, i8); 8] =
            core::array::from_fn(|a| (input(aggs[a], &columns[a % 2], a as u64 / 2), a as i8));
        let (first, groups) = (rng.below(56) as u32, 1 + rng.below(8));
        let ids: Vec<u32> = (0..n)
            .map(|_| match rng.below(4) {
                0 => NO_GROUP,
                _ => first + rng.below(groups) as u32,
            })
            .collect();
        let grouped = runs_of(&ids);
        let mut chunks = grouped.runs().chunks(CHUNK);
        listed += usize::from(chunks.any(|runs| Listing::new().of(runs).is_some()));
        update(&aggs, &mut together, rw, &ids, &inputs).unwrap();
        for ((agg, span), input) in spans(&aggs).zip(inputs) {
            let states = alone.chunks(rw).map(|row| &row[span.clone()]);
            let mut own = states.collect::<Vec<_>>().concat();
            update(&[agg], &mut own, span.len(), &ids, &[input]).unwrap();
            for (row, own) in alone.chunks_mut(rw).zip(own.chunks(span.len())) {
                row[span.clone()].copy_from_slice(own);
            }
        }
        with_one_nan(&aggs, &mut together);
        with_one_nan(&aggs, &mut alone);
        assert_eq!(together, alone, "batch {batch}");
    }
    assert!((20..40).contains(&listed), "{listed} batches listed");
}

/// A listed group's sum or count that would overflow does so, whatever run of its rows it is in,
/// and leaves the state as it was.
#[test]
fn a_listed_group_that_overflows_is_an_error() {
    let ids = [0, 1, 0, 1, 0];
    let (columns, present) = ([[2; 5], [1; 5]], [1; 5]);
    let inputs = columns.each_ref().map(|values| {
        let values = IntRows::I64(values);
        let present = &present;
        (Input::Int { values, present }, 0)
    });
    let aggs = [Agg::SumInt, Agg::SumInt];
    let rw = row_words(&aggs);
    let sum = |count, value| State::Int { count, value };
    // Group 1 has two rows.
    for (full, fits) in [
        (sum(1, i128::MAX - 2), true),
        (sum(1, i128::MAX - 1), false),
        (sum(MAX_COUNT - 2, 0), true),
        (sum(MAX_COUNT - 1, 0), false),
    ] {
        let mut rows = [[sum(0, 0); 2], [sum(0, 0), full]]
            .map(|states| row(&aggs, &states))
            .concat();
        assert!(Listing::new().of(runs_of(&ids).runs()).is_some());
        let result = update(&aggs, &mut rows, rw, &ids, &inputs);
        let expect = if fits {
            Ok(())
        } else {
            Err(AggError::Overflow)
        };
        assert_eq!(result, expect, "{full:?}");
        assert_eq!(states(&aggs, &rows[rw..])[1] != full, fits, "{full:?}");
    }
}

#[test]
fn inputs_of_the_wrong_type_are_rejected() {
    let mut rows = vec![0; 4];
    let floats = Input::Float {
        values: FloatRows::F64(&[1.0]),
        present: &[1],
    };
    let text = Input::Text {
        values: TextRows {
            starts: &[0],
            lengths: Some(&[1]),
            bytes: b"a",
        },
        present: &[1],
    };
    let texts = Input::TextDict {
        ids: &[0],
        entries: TextEntries {
            ends: &[1],
            bytes: b"a",
        },
        present: &[1],
    };
    // Nothing changes, not even an aggregate before the one whose input is wrong.
    let rows_then = |input| vec![(Input::Rows, 0), (input, 0)];
    let cases = [
        (vec![Agg::Count, Agg::SumInt], rows_then(floats)),
        (
            vec![Agg::Count, Agg::MinFloat],
            rows_then(Input::Present(&[1])),
        ),
        (vec![Agg::Count, Agg::MaxFloat], rows_then(Input::Rows)),
        (vec![Agg::Count], vec![]),
        // A COUNT of text is given its presence alone.
        (vec![Agg::Count], vec![(text, 0)]),
        (vec![Agg::Count], vec![(texts, 0)]),
    ];
    for (aggs, inputs) in cases {
        let rw = row_words(&aggs);
        let result = update(&aggs, &mut rows[..rw], rw, &[0], &inputs);
        assert_eq!(result, Err(AggError::Mismatch), "{aggs:?}");
        assert_eq!(rows, [0; 4]);
    }
    let mut arena = Arena::new(64).unwrap();
    for input in [Input::Rows, Input::Present(&[1])] {
        let (rows, inputs) = (&mut rows[..2], [(input, 0)]);
        let result = update_held(&[Agg::Sketch], rows, 2, &mut arena, &[0], &inputs);
        assert_eq!(result, Err(AggError::Mismatch));
    }
    assert_eq!(rows, [0; 4]);
}

/// Plain text rows of `values`, packed end to end.
fn text_rows(values: &[&[u8]]) -> (Vec<u32>, Vec<u8>) {
    let mut starts = vec![0];
    let mut bytes = Vec::new();
    for value in values {
        bytes.extend_from_slice(value);
        starts.push(bytes.len() as u32);
    }
    (starts, bytes)
}

/// Each group's text state in `rows` after [`update_held`], as (count, value) for each
/// held aggregate: `None` for an empty one.
fn texts_of(
    aggs: &[Agg],
    rows: &[u64],
    rw: usize,
    arena: &Arena,
) -> Vec<Vec<(u64, Option<Vec<u8>>)>> {
    rows.chunks(rw)
        .map(|row| {
            let spans = spans(aggs).filter(|(agg, _)| agg.held() == Some(Kind::Text));
            spans
                .map(|(_, span)| {
                    let w = &row[span];
                    let value = (w[0] > 0)
                        .then(|| text::value(held_in(Kind::Text, w, arena.bytes())).to_vec());
                    (w[0], value)
                })
                .collect()
        })
        .collect()
}

#[test]
fn text_min_and_max_keep_the_least_and_greatest_bytes_skipping_nulls() {
    let aggs = [Agg::MinText, Agg::Count, Agg::MaxText];
    let rw = row_words(&aggs);
    let values: [&[u8]; 7] = [b"b", b"", b"ab", "é".as_bytes(), b"Z", b"null", b"ab"];
    let (starts, bytes) = text_rows(&values);
    let present = [1, 1, 1, 1, 1, 0, 1];
    let input = Input::Text {
        values: TextRows {
            starts: &starts,
            lengths: None,
            bytes: &bytes,
        },
        present: &present,
    };
    let inputs = [(input, 0), (Input::Rows, 0), (input, 0)];
    // Group 0 takes rows 0 to 2 and the NULL, group 1 the rest; group 2 only the NULL.
    let groups = [0, 0, 1, 1, 1, 2, 1];
    let mut rows = vec![0; 3 * rw];
    let mut arena = Arena::new(1 << 10).unwrap();
    let n = update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs).unwrap();
    assert_eq!(n, groups.len());
    let text = |v: &[u8]| Some(v.to_vec());
    assert_eq!(
        texts_of(&aggs, &rows, rw, &arena),
        [
            vec![(2, Some(Vec::new())), (2, text(b"b"))],
            vec![(4, text(b"Z")), (4, text("é".as_bytes()))],
            vec![(0, None), (0, None)],
        ]
    );
    // Their counts are the held states'; COUNT(*) is the other aggregates' update.
    assert_eq!(rows[2], 0);
}

#[test]
fn dictionary_text_reads_as_its_plain_rows() {
    let aggs = [Agg::MaxText, Agg::MinText];
    let rw = row_words(&aggs);
    let ends = [2, 3, 3, 7];
    let entries = TextEntries {
        ends: &ends,
        bytes: b"hiaxyzw",
    };
    let ids = [3, 1, 0, 2, 1, 3];
    let present = [1, 1, 0, 1, 1, 1];
    let dict = Input::TextDict {
        ids: &ids,
        entries,
        present: &present,
    };
    let values: Vec<&[u8]> = ids.iter().map(|&id| entries.get(id as usize)).collect();
    let (starts, bytes) = text_rows(&values);
    let plain = Input::Text {
        values: TextRows {
            starts: &starts,
            lengths: None,
            bytes: &bytes,
        },
        present: &present,
    };
    let groups = [0, 1, 0, 1, 0, 1];
    let held = |input| {
        let mut rows = vec![0; 2 * rw];
        let mut arena = Arena::new(1 << 10).unwrap();
        let inputs = [(input, 0), (input, 0)];
        update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs).unwrap();
        texts_of(&aggs, &rows, rw, &arena)
    };
    assert_eq!(held(dict), held(plain));
    assert_eq!(
        held(dict)[0],
        [(2, Some(b"xyzw".to_vec())), (2, Some(b"a".to_vec()))]
    );
}

#[test]
fn a_null_reads_no_entry_of_an_empty_dictionary() {
    // The one row is NULL, its id 0, and the dictionary of a chunk NULL in every row empty.
    let (ids, present) = ([0], [0]);
    let ints = Input::IntDict {
        ids: &ids,
        entries: IntEntries::Int64(&[]),
        present: &present,
    };
    let floats = Input::FloatDict {
        ids: &ids,
        entries: FloatEntries::Double(&[]),
        present: &present,
    };
    let text = Input::TextDict {
        ids: &ids,
        entries: TextEntries {
            ends: &[],
            bytes: &[],
        },
        present: &present,
    };
    assert_eq!(sketched(ints, 0), Ok(None));
    assert_eq!(sketched(floats, 0), Ok(None));
    assert_eq!(text_at(text, 0), Ok(None));
}

#[test]
fn a_text_value_past_its_bound_is_refused_never_cut() {
    let aggs = [Agg::MinText];
    let rw = row_words(&aggs);
    let longest = vec![b'a'; text::MAX_TEXT];
    let longer = vec![b'a'; text::MAX_TEXT + 1];
    let (starts, bytes) = text_rows(&[&longest, &longer]);
    let input = Input::Text {
        values: TextRows {
            starts: &starts,
            lengths: None,
            bytes: &bytes,
        },
        present: &[1, 1],
    };
    let mut rows = vec![0; rw];
    let mut arena = Arena::new(1 << 16).unwrap();
    let result = update_held(&aggs, &mut rows, rw, &mut arena, &[0, 0], &[(input, 0)]);
    assert_eq!(result, Err(AggError::TooLong(text::MAX_TEXT)));
    assert_eq!(
        rows[0], 1,
        "the longest value is kept, the one past it refused"
    );
    assert_eq!(texts_of(&aggs, &rows, rw, &arena)[0], [(1, Some(longest))]);
}

#[test]
fn text_stops_at_the_first_row_whose_values_do_not_fit_but_not_at_one_kept_in_place() {
    // An arena with room for three new values of a MIN: the fourth group's row does not
    // fit, and changes nothing; a lesser value of a group fits its slot and is kept.
    let aggs = [Agg::MinText];
    let rw = row_words(&aggs);
    let values: [&[u8]; 6] = [b"dddd", b"cccc", b"bbbb", b"aaaa", b"zz", b"ccc"];
    let (starts, bytes) = text_rows(&values);
    let input = Input::Text {
        values: TextRows {
            starts: &starts,
            lengths: None,
            bytes: &bytes,
        },
        present: &[1; 6],
    };
    let inputs = [(input, 0)];
    let mut rows = vec![0; 4 * rw];
    let mut arena = Arena::new(3 * (arena::HEAD + 4)).unwrap();
    let groups = [0, 1, 2, 3];
    assert_eq!(
        update_held(&aggs, &mut rows, rw, &mut arena, &groups, &inputs),
        Ok(3)
    );
    let used = arena.used();
    assert_eq!(rows[3 * rw..], [0, 0]);
    // Rows 4 and 5: a greater value of group 0 and a lesser one of group 1, neither new.
    let groups = [0, 1, 2, 3, 0, 1];
    let at_4 = &groups[4..];
    let shifted = Input::Text {
        values: TextRows {
            starts: &starts[4..],
            lengths: None,
            bytes: &bytes,
        },
        present: &[1; 2],
    };
    let n = update_held(&aggs, &mut rows, rw, &mut arena, at_4, &[(shifted, 0)]).unwrap();
    assert_eq!((n, arena.used()), (2, used));
    let text = |v: &[u8]| Some(v.to_vec());
    assert_eq!(
        texts_of(&aggs, &rows, rw, &arena),
        [
            vec![(2, text(b"dddd"))],
            vec![(2, text(b"ccc"))],
            vec![(1, text(b"bbbb"))],
            vec![(0, None)],
        ]
    );
}

/// `aggs`' row of `counts`, its held states `held` laid end to end, as a frame holds them,
/// and their bytes. Every aggregate but a held one is a count.
fn held_row(aggs: &[Agg], counts: &[u64], held: &[&[u8]]) -> (Vec<u64>, Vec<u8>) {
    let mut row = row(
        aggs,
        &counts.iter().map(|&c| State::Count(c)).collect::<Vec<_>>(),
    );
    let mut bytes = Vec::new();
    let mut held = held.iter();
    for (_, span) in held_spans(aggs).map(|(_, span)| ((), span)) {
        let state = held.next().unwrap();
        row[span.start + 1] = Slot::of(bytes.len()..bytes.len() + state.len()).word();
        bytes.extend_from_slice(state);
    }
    (row, bytes)
}

/// The text state of `value`.
fn text_state(value: &[u8]) -> Vec<u8> {
    let mut state = vec![text::TEXT];
    state.extend_from_slice(&(value.len() as u32).to_le_bytes());
    state.extend_from_slice(value);
    state
}

#[test]
fn text_states_merge_as_min_and_max_and_an_empty_one_is_skipped() {
    let aggs = [Agg::MinText, Agg::MaxText];
    let mut arena = Arena::new(1 << 10).unwrap();
    let mut dst = vec![0; row_words(&aggs)];
    for (count, min, max) in [
        (2, b"m".as_slice(), b"m".as_slice()),
        (3, b"b", b"y"),
        (1, b"c", b"z"),
    ] {
        let (src, bytes) = held_row(
            &aggs,
            &[count, count],
            &[&text_state(min), &text_state(max)],
        );
        merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
    }
    // An empty state, as a frame carries one, with a value that would win.
    let empty = text::EMPTY;
    let (src, bytes) = held_row(&aggs, &[0, 0], &[&empty, &empty]);
    merge_row(&aggs, &mut dst, &mut arena, &src, &bytes).unwrap();
    let spans: Vec<_> = held_spans(&aggs).map(|(_, span)| span).collect();
    let value = |span: &Range<usize>| {
        text::value(held_in(Kind::Text, &dst[span.clone()], arena.bytes())).to_vec()
    };
    assert_eq!((dst[0], value(&spans[0])), (6, b"b".to_vec()));
    assert_eq!((dst[2], value(&spans[1])), (6, b"z".to_vec()));
}

/// Text MINs and MAXes over runs hold the least and greatest of each group's kept values,
/// NULLs skipped, whether a run is of a row or of many, from a row within a word; with the
/// arena full, they stop at the same kept row, within a run.
#[test]
fn text_states_over_runs_hold_what_a_row_at_a_time_does() {
    let aggs = [Agg::MinText, Agg::MaxText];
    let rw = row_words(&aggs);
    let (mut rng, mut stopped) = (Rng::new(5), 0);
    for case in 0..300 {
        let n = 1 + rng.below(300) as usize;
        let words: Vec<Vec<u8>> = (0..n)
            .map(|_| vec![b'a' + rng.below(4) as u8; rng.below(12) as usize])
            .collect();
        let words: Vec<&[u8]> = words.iter().map(Vec::as_slice).collect();
        let (starts, bytes) = text_rows(&words);
        let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(5) != 0)).collect();
        let input = Input::Text {
            values: TextRows {
                starts: &starts,
                lengths: None,
                bytes: &bytes,
            },
            present: &present,
        };
        let (dropped, groups) = ([4, 4, 1][case % 3], 1 + rng.below(3));
        let ids: Vec<u32> = (0..n)
            .map(|_| match rng.below(dropped) {
                0 => NO_GROUP,
                _ => rng.below(groups) as u32,
            })
            .collect();
        let (start, room) = (rng.below(64) as usize, [1 << 16, 48][case % 2]);
        let held = |split: bool| {
            let grouped = Grouped::at(&ids, start, |_| split);
            let mut rows = vec![0; groups as usize * rw];
            let mut c = Columns::of_rows(&Layout::new(&aggs, &[]), &rows, rw);
            let mut arena = Arena::new(room).unwrap();
            let applied =
                c.update_held(&mut arena, grouped.runs(), &[(input, 0); 2], text::MAX_TEXT);
            c.rows(&mut rows, rw);
            (applied.unwrap(), texts_of(&aggs, &rows, rw, &arena))
        };
        let (applied, texts) = held(false);
        assert_eq!(held(true), (applied, texts.clone()), "case {case}");
        for (g, held) in texts.iter().enumerate() {
            let kept = (0..applied).filter(|&i| ids[i] == g as u32 && present[i] != 0);
            let kept: Vec<Vec<u8>> = kept.map(|i| words[i].to_vec()).collect();
            let n = kept.len() as u64;
            let (least, most) = (kept.iter().min().cloned(), kept.iter().max().cloned());
            assert_eq!(held[..], [(n, least), (n, most)], "case {case}: group {g}");
        }
        assert!(room < 1 << 16 || applied == n, "case {case}");
        stopped += usize::from(applied < n);
    }
    assert!(stopped > 10, "{stopped} cases stopped");
}

#[test]
fn a_sketch_beside_a_text_min_takes_the_values_it_takes_alone() {
    let values: Vec<i64> = (0..200).map(|v| v % 70).collect();
    let ints = Input::Int {
        values: IntRows::I64(&values),
        present: &[1; 200],
    };
    let words: Vec<Vec<u8>> = values.iter().map(|v| v.to_string().into_bytes()).collect();
    let words: Vec<&[u8]> = words.iter().map(Vec::as_slice).collect();
    let (starts, bytes) = text_rows(&words);
    let texts = Input::Text {
        values: TextRows {
            starts: &starts,
            lengths: None,
            bytes: &bytes,
        },
        present: &[1; 200],
    };
    let groups: Vec<u32> = (0..200).map(|i| i % 3).collect();
    let sketches = |aggs: &[Agg], inputs: &[(Input, i8)]| {
        let rw = row_words(aggs);
        let mut rows = vec![0; 3 * rw];
        let mut arena = Arena::new(1 << 16).unwrap();
        update_held(aggs, &mut rows, rw, &mut arena, &groups, inputs).unwrap();
        let sketch = spans(aggs).find(|(agg, _)| *agg == Agg::Sketch).unwrap().1;
        rows.chunks(rw)
            .map(|row| {
                (
                    row[sketch.start],
                    held_in(Kind::Sketch, &row[sketch.clone()], arena.bytes()).to_vec(),
                )
            })
            .collect::<Vec<_>>()
    };
    let alone = sketches(&[Agg::Sketch], &[(ints, 0)]);
    let beside = sketches(&[Agg::MinText, Agg::Sketch], &[(texts, 0), (ints, 0)]);
    assert_eq!(alone, beside);
    assert!(alone
        .iter()
        .all(|(count, sketch)| *count > 60 && sketch.len() > sketch::EMPTY.len()));
}
