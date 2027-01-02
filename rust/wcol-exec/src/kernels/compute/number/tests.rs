use wcol_data::catalog::PhysicalType::{Double, Int32, Int64};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::mask::is_set;

use super::*;
use crate::kernels::compute::tests::{minute_of, Rng};

/// A number a column holds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Num {
    Int(i64),
    Float(f64),
}

fn catalog(physical: &[PhysicalType]) -> Vec<CatalogColumn> {
    let column = |&physical: &PhysicalType| CatalogColumn {
        name: String::new(),
        physical,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    };
    physical.iter().map(column).collect()
}

/// `expr`'s `rows` rows over `columns`, of `physical` types and integer constants
/// `constants`, those `selected` keeps checked; or its error.
fn computed(
    expr: ColumnExpr,
    (rows, columns): (usize, &[WcolColumn<'_>]),
    physical: &[PhysicalType],
    constants: &[(u32, i64)],
    selected: Option<&[u32]>,
) -> Result<Vec<Option<Num>>, String> {
    let constant = |id| constants.iter().find(|c| c.0 == id).map(|c| c.1);
    let mut number = Number::new(&expr, &catalog(physical), constant, rows)
        .map_err(|error| error.to_string())?;
    let batch = WcolBatch::new(rows, 0, columns).unwrap();
    let mut present = vec![0; rows];
    number
        .compute(9, &batch, selected, &mut present)
        .map_err(|error| error.to_string())?;
    let valued = |row: usize| present[row] != 0;
    Ok(match number.view(9, rows, &present) {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            ..
        } => (0..rows)
            .map(|r| valued(r).then(|| Num::Int(values[r])))
            .collect(),
        WcolColumn::F64 {
            values: FloatValues::F64(values),
            ..
        } => (0..rows)
            .map(|r| valued(r).then(|| Num::Float(values[r])))
            .collect(),
        other => panic!("{other:?}"),
    })
}

fn arith(op: ArithOp, left: u32, right: u32, of: Type) -> ColumnExpr {
    ColumnExpr::Arith {
        op,
        left,
        right,
        of,
    }
}

/// What DuckDB gives for each, checked there: integer arithmetic at the wider operand's
/// width, a constant's the narrowest; a remainder's sign its dividend's, and NULL by zero; a
/// float's as IEEE 754 has it, an infinity or NaN by zero; casts half to even; NaN equal to
/// NaN.
#[test]
fn numbers_compute_as_duckdb_does() {
    let valued = [1, 1, 1, 1, 0];
    let all = [1; 5];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[7, -7, i32::MAX, 5, 0]),
            present: &valued,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(&[3, 0, 2, -3, 1]),
            present: &all,
        },
        WcolColumn::F64 {
            column: 2,
            values: FloatValues::F64(&[2.5, -2.5, 3.5, 1e308, f64::NAN]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 3,
            values: IntValues::I64(&[2; 5]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 4,
            values: IntValues::I64(&[3_000_000_000, 0, 0, 0, 0]),
            present: &all,
        },
    ];
    let physical = [Int32, Int64, Double, Int64, Int64];
    let run = |expr, selected| computed(expr, (5, &columns), &physical, &[(3, 2)], selected);
    let ints = |values: [Option<i64>; 5]| Ok(values.map(|v| v.map(Num::Int)).to_vec());
    let floats = |values: [Option<f64>; 5]| Ok(values.map(|v| v.map(Num::Float)).to_vec());
    let (int, float) = (Type::Int, Type::Float);
    let i32_max = i64::from(i32::MAX);

    let sum = run(arith(ArithOp::Add, 0, 1, int), None);
    assert_eq!(
        sum,
        ints([Some(10), Some(-7), Some(i32_max + 2), Some(2), None])
    );
    // INT32 times a constant that fits it: row 2 overflows, unless no filter keeps it.
    let twice = |selected| run(arith(ArithOp::Mul, 0, 3, int), selected);
    assert!(twice(None).unwrap_err().contains("row 2"));
    let kept = twice(Some(&[0b11011])).unwrap();
    assert_eq!(
        [kept[0], kept[1], kept[3], kept[4]],
        [
            Some(Num::Int(14)),
            Some(Num::Int(-14)),
            Some(Num::Int(10)),
            None
        ]
    );
    let rem = run(arith(ArithOp::Rem, 0, 1, int), None);
    assert_eq!(rem, ints([Some(1), None, Some(1), Some(2), None]));
    let quotient = run(arith(ArithOp::Div, 0, 1, float), None);
    let third = |x: f64| Some(x / 3.0);
    assert_eq!(
        quotient,
        floats([
            third(7.0),
            Some(f64::NEG_INFINITY),
            Some(1_073_741_823.5),
            third(-5.0),
            None
        ])
    );
    let product = run(arith(ArithOp::Mul, 2, 3, float), None).unwrap();
    assert_eq!(
        product[..4],
        [5.0, -5.0, 7.0, f64::INFINITY].map(|x| Some(Num::Float(x)))
    );
    assert!(matches!(product[4], Some(Num::Float(x)) if x.is_nan()));
    let float_rem = run(arith(ArithOp::Rem, 2, 3, float), Some(&[0b111]));
    assert_eq!(
        float_rem.unwrap()[..3],
        [0.5, -0.5, 1.5].map(|x| Some(Num::Float(x)))
    );

    let cast = |to, selected| run(ColumnExpr::Cast { column: 2, to }, selected);
    for to in [CastTo::Int32, CastTo::Int64] {
        assert!(cast(to, None).unwrap_err().contains("row 3"));
        let rounded = cast(to, Some(&[0b111])).unwrap();
        assert_eq!(rounded[..3], [2, -2, 4].map(|x| Some(Num::Int(x))));
    }
    let narrowed = run(
        ColumnExpr::Cast {
            column: 4,
            to: CastTo::Int32,
        },
        None,
    );
    assert!(narrowed.unwrap_err().contains("row 0"));
    let widened = run(
        ColumnExpr::Cast {
            column: 0,
            to: CastTo::Float,
        },
        None,
    );
    assert_eq!(
        widened,
        floats([Some(7.0), Some(-7.0), Some(i32_max as f64), Some(5.0), None])
    );
    let floor = run(
        ColumnExpr::Math {
            column: 2,
            f: MathFn::Floor,
        },
        None,
    )
    .unwrap();
    assert_eq!(
        floor[..4],
        [2.0, -3.0, 3.0, 1e308].map(|x| Some(Num::Float(x)))
    );
    // TRY_CAST is NULL where CAST fails: an integer past INT32, a float that is no number.
    let tried = |column, to| run(ColumnExpr::Cast { column, to }, None).unwrap();
    assert_eq!(tried(4, CastTo::TryInt32)[0], None);
    assert_eq!(tried(0, CastTo::TryInt64)[0], Some(Num::Int(7)));
    assert_eq!(tried(2, CastTo::TryInt32)[2..4], [Some(Num::Int(4)), None]);
    // Outside a domain, IEEE 754's NaN and infinities, as DuckDB gives them.
    let math = |f| run(ColumnExpr::Math { column: 2, f }, None).unwrap();
    let float = |x: f64| Some(Num::Float(x));
    assert_eq!(math(MathFn::Sqrt)[0], float(2.5f64.sqrt()));
    assert!(matches!(math(MathFn::Sqrt)[1], Some(Num::Float(x)) if x.is_nan()));
    assert_eq!(math(MathFn::Exp)[3], float(f64::INFINITY));
    assert_eq!(math(MathFn::Ln)[0], float(2.5f64.ln()));
    assert_eq!(math(MathFn::Log10)[3], float(308.0));
    let powers = run(
        ColumnExpr::Arith {
            op: ArithOp::Pow,
            left: 2,
            right: 2,
            of: Type::Float,
        },
        None,
    )
    .unwrap();
    assert_eq!(powers[0], float(2.5f64.powf(2.5)));
    assert_eq!(powers[3], float(f64::INFINITY));
    let round = |places| run(ColumnExpr::Round { column: 2, places }, None).unwrap();
    assert_eq!(
        round(0)[..4],
        [3.0, -3.0, 4.0, 1e308].map(|x| Some(Num::Float(x)))
    );
    assert_eq!(round(1)[..3], [2.5, -2.5, 3.5].map(|x| Some(Num::Float(x))));

    let compare = |op, left, right| run(ColumnExpr::Compare { op, left, right }, None);
    let truths = |values: [Option<i64>; 5]| ints(values);
    assert_eq!(
        compare(CmpOp::Gt, 0, 1),
        truths([Some(1), Some(0), Some(1), Some(1), None])
    );
    assert_eq!(
        compare(CmpOp::GtEq, 2, 0),
        truths([Some(0), Some(1), Some(0), Some(1), None])
    );
    assert_eq!(compare(CmpOp::Eq, 2, 2), truths([Some(1); 5]));
    let minute = run(minute_of(1), None);
    assert_eq!(
        minute,
        ints([Some(0), Some(0), Some(0), Some(-60), Some(0)])
    );
}

/// Integer arithmetic of random INT32 and INT64 columns and constants matches exact
/// arithmetic in `i128` at DuckDB's width, failing on the first kept row that leaves it.
#[test]
fn integer_arithmetic_matches_exact_arithmetic() {
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let edges = [
        0,
        1,
        -1,
        2,
        i64::from(i32::MAX),
        i64::from(i32::MIN),
        i64::MAX,
        i64::MIN,
    ];
    for _ in 0..300 {
        let rows = 1 + rng.below(12) as usize;
        let value = |rng: &mut Rng, narrow: bool| {
            let raw = match rng.below(3) {
                0 => edges[rng.below(edges.len() as u64) as usize],
                1 => rng.below(201) as i64 - 100,
                _ => rng.below(u64::MAX) as i64,
            };
            if narrow {
                i64::from(raw as i32)
            } else {
                raw
            }
        };
        let narrow: Vec<i32> = (0..rows).map(|_| value(&mut rng, true) as i32).collect();
        let wide: Vec<i64> = (0..rows).map(|_| value(&mut rng, false)).collect();
        let narrow_constant = rng.below(2) == 0;
        let constant = value(&mut rng, narrow_constant);
        let valued: Vec<u8> = (0..rows).map(|_| u8::from(rng.below(5) != 0)).collect();
        let constants = vec![constant; rows];
        let all = vec![1; rows];
        let columns = [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I32(&narrow),
                present: &valued,
            },
            WcolColumn::I64 {
                column: 1,
                values: IntValues::I64(&wide),
                present: &all,
            },
            WcolColumn::I64 {
                column: 2,
                values: IntValues::I64(&constants),
                present: &all,
            },
        ];
        let op = [ArithOp::Add, ArithOp::Sub, ArithOp::Mul, ArithOp::Rem][rng.below(4) as usize];
        let (left, right) = [(0, 1), (1, 0), (0, 2), (2, 0), (0, 0), (1, 2)][rng.below(6) as usize];
        let selected = [rng.below(1 << rows) as u32];
        let selected = (rng.below(2) == 0).then_some(&selected[..]);

        let is_narrow = |id: u32| id == 0 || (id == 2 && i32::try_from(constant).is_ok());
        let width = match is_narrow(left) && is_narrow(right) {
            true => i128::from(i32::MIN)..=i128::from(i32::MAX),
            false => i128::from(i64::MIN)..=i128::from(i64::MAX),
        };
        let at = |id: u32, row: usize| {
            i128::from([i64::from(narrow[row]), wide[row], constant][id as usize])
        };
        let kept = |row: usize| selected.is_none_or(|words| is_set(words, row));
        let mut expected = Ok(Vec::new());
        for row in 0..rows {
            let (x, y) = (at(left, row), at(right, row));
            let exact = match op {
                ArithOp::Add => Some(x + y),
                ArithOp::Sub => Some(x - y),
                ArithOp::Mul => Some(x * y),
                // i64::MIN % -1 fails, as Rust's checked remainder does.
                ArithOp::Rem if x == i128::from(i64::MIN) && y == -1 => Some(i128::MAX),
                ArithOp::Rem => (y != 0).then(|| x % y),
                ArithOp::Div | ArithOp::Pow => unreachable!(),
            };
            let valued = (left != 0 && right != 0) || valued[row] != 0;
            let value = match exact {
                Some(exact) if width.contains(&exact) => Some(exact as i64),
                Some(_) if valued && kept(row) => {
                    expected = Err(row);
                    break;
                }
                Some(_) => continue,
                None => None,
            };
            if let Ok(values) = &mut expected {
                values.push((row, (valued).then_some(value).flatten()));
            }
        }
        let expr = arith(op, left, right, Type::Int);
        let got = computed(
            expr,
            (rows, &columns),
            &[Int32, Int64, Int64],
            &[(2, constant)],
            selected,
        );
        match (expected, got) {
            (Err(row), Err(error)) => {
                assert!(
                    error.ends_with(&format!("row {row}")),
                    "{error}, expected row {row}"
                )
            }
            (Ok(values), Ok(got)) => {
                // Any other may hold anything.
                for (row, value) in values.into_iter().filter(|(row, _)| kept(*row)) {
                    assert_eq!(
                        got[row],
                        value.map(Num::Int),
                        "row {row} of {op:?} {left} {right}"
                    );
                }
            }
            (expected, got) => panic!("{op:?} {left} {right}: {expected:?} but {got:?}"),
        }
    }
}

/// A date's or time's fields and starts, as DuckDB gives them, before 1970 too: of seconds
/// since the epoch (2013-07-15 05:06:07 and 1969-12-31 23:59:59), days (2013-07-15 and
/// 1969-12-31), and microseconds; a date's start a TIMESTAMP in seconds.
#[test]
fn dates_and_times_give_their_fields_and_starts() {
    use crate::program::compute::{DateField, Ticks};
    use wcol_data::catalog::TimeUnit;
    let all = [1; 2];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&[1_373_864_767, -1]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I32(&[15_901, -1]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 2,
            values: IntValues::I64(&[1_373_864_767_500_000, -1]),
            present: &all,
        },
    ];
    let seconds = Ticks::Of(TimeUnit::Seconds);
    let of = |column, ticks| {
        move |expr: fn(u32, Ticks) -> ColumnExpr| {
            let rows = computed(
                expr(column, ticks),
                (2, &columns),
                &[Int64, Int32, Int64],
                &[],
                None,
            );
            let ints = |row: Option<Num>| match row {
                Some(Num::Int(value)) => value,
                other => panic!("{other:?}"),
            };
            rows.unwrap().into_iter().map(ints).collect::<Vec<_>>()
        }
    };
    macro_rules! part {
        ($field:ident) => {
            |column, ticks| ColumnExpr::DatePart {
                column,
                field: DateField::$field,
                ticks,
            }
        };
    }
    macro_rules! trunc {
        ($field:ident) => {
            |column, ticks| ColumnExpr::DateTrunc {
                column,
                field: DateField::$field,
                ticks,
            }
        };
    }
    let day = |column, ticks| match ticks {
        Ticks::Of(unit) => ColumnExpr::Day { column, unit },
        Ticks::Days => unreachable!("a DATE is its own"),
    };
    let time = of(0, seconds);
    assert_eq!(time(part!(Year)), [2013, 1969]);
    assert_eq!(time(part!(Month)), [7, 12]);
    assert_eq!(time(part!(Day)), [15, 31]);
    assert_eq!(time(part!(Week)), [29, 1]);
    assert_eq!(time(part!(Quarter)), [3, 4]);
    assert_eq!(time(part!(MonthNumber)), [2013 * 12 + 7, 1969 * 12 + 12]);
    assert_eq!(time(part!(QuarterNumber)), [2013 * 4 + 2, 1969 * 4 + 3]);
    assert_eq!(time(part!(DayOfWeek)), [1, 3]);
    assert_eq!(time(part!(IsoDayOfWeek)), [1, 3]);
    assert_eq!(time(part!(DayOfYear)), [196, 365]);
    assert_eq!(time(part!(Hour)), [5, 23]);
    assert_eq!(time(part!(Minute)), [6, 59]);
    assert_eq!(time(part!(Second)), [7, 59]);
    assert_eq!(time(trunc!(Hour)), [1_373_864_400, -3600]);
    assert_eq!(time(trunc!(Month)), [1_372_636_800, -2_678_400]);
    assert_eq!(time(trunc!(Week)), [1_373_846_400, -259_200]);
    let date = of(1, Ticks::Days);
    assert_eq!(date(part!(Day)), [15, 31]);
    assert_eq!(date(part!(MonthNumber)), time(part!(MonthNumber)));
    assert_eq!(date(part!(Hour)), [0, 0]);
    assert_eq!(date(trunc!(Day)), [1_373_846_400, -86_400]);
    assert_eq!(date(trunc!(Week)), [1_373_846_400, -259_200]);
    assert_eq!(date(trunc!(Quarter)), [1_372_636_800, -7_948_800]);
    assert_eq!(date(trunc!(DayOfYear)), [1_373_846_400, -86_400]);
    assert_eq!(date(trunc!(Year)), [1_356_998_400, -31_536_000]);
    assert_eq!(date(trunc!(Minute)), [1_373_846_400, -86_400]);
    let micros = of(2, Ticks::Of(TimeUnit::Micros));
    assert_eq!(micros(part!(Second)), [7, 59]);
    assert_eq!(micros(trunc!(Second)), [1_373_864_767_000_000, -1_000_000]);
    assert_eq!(micros(part!(Millisecond)), [7_500, 59_999]);
    assert_eq!(time(part!(Millisecond)), [7_000, 59_000]);
    assert_eq!(date(part!(Millisecond)), [0, 0]);
    assert_eq!(micros(trunc!(Millisecond)), [1_373_864_767_500_000, -1000]);
    assert_eq!(time(trunc!(Millisecond)), [1_373_864_767, -1]);
    assert_eq!(date(trunc!(Millisecond)), [1_373_846_400, -86_400]);
    assert_eq!(time(day), [15_901, -1]);
    assert_eq!(micros(day), [15_901, -1]);
}

/// From 0001-01-01, DuckDB's `DATE_DIFF` counts 0 quarters to itself, -1 to the day before, and
/// -4 to the first day of 1 BC, to the day before that one and to the November of 2 BC.
#[test]
fn quarters_before_year_1_round_toward_it() {
    use crate::program::compute::{DateField, Ticks};
    let days = [-719_162, -719_163, -719_528, -719_529, -719_560];
    let column = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I32(&days),
        present: &[1; 5],
    }];
    let number = |field| {
        let part = ColumnExpr::DatePart {
            column: 0,
            field,
            ticks: Ticks::Days,
        };
        computed(part, (5, &column), &[Int32], &[], None).unwrap()
    };
    assert_eq!(
        number(DateField::QuarterNumber),
        [4, 3, 0, 0, 0].map(|n| Some(Num::Int(n)))
    );
    assert_eq!(
        number(DateField::MonthNumber),
        [13, 12, 1, 0, -1].map(|n| Some(Num::Int(n)))
    );
}

/// DuckDB's answers, checked by running it: a unit is counted once it is whole, either way round.
#[test]
fn whole_fields_lie_between_two_times() {
    use crate::program::compute::DateField::*;
    const HOUR: i64 = 3_600_000_000_000;
    let day = days_from_civil;
    let second = HOUR / 3600;
    for (field, from, to, want) in [
        (
            Day,
            (day(2024, 1, 1), 23 * HOUR),
            (day(2024, 1, 2), HOUR),
            0,
        ),
        (
            Hour,
            (day(2024, 1, 1), 23 * HOUR),
            (day(2024, 1, 2), HOUR),
            2,
        ),
        (
            Minute,
            (day(2024, 1, 1), HOUR),
            (day(2024, 1, 1), HOUR - 1),
            0,
        ),
        (Second, (0, 9 * second / 10), (0, 2 * second), 1),
        (Millisecond, (-1, 24 * HOUR - 1), (0, 1_000_000), 1),
        // From a Sunday to the next day.
        (Week, (day(2024, 1, 7), 0), (day(2024, 1, 8), 0), 0),
        (Week, (day(2024, 1, 7), 0), (day(2024, 1, 21), 0), 2),
        (Month, (day(2024, 1, 31), 0), (day(2024, 2, 1), 0), 0),
        (Month, (day(2020, 1, 31), 0), (day(2020, 2, 28), 0), 0),
        (Month, (day(2020, 1, 31), 0), (day(2020, 2, 29), 0), 1),
        (Month, (day(2020, 1, 31), HOUR), (day(2020, 2, 29), 0), 0),
        (Quarter, (day(2023, 11, 30), 0), (day(2024, 2, 29), 0), 1),
        (Year, (day(2020, 2, 29), 0), (day(2021, 2, 28), 0), 1),
        (Year, (day(2020, 2, 29), 1), (day(2021, 2, 28), 0), 0),
    ] {
        assert_eq!(
            whole_fields(field, from, to),
            Some(want),
            "{field:?} {from:?} {to:?}"
        );
        assert_eq!(
            whole_fields(field, to, from),
            Some(-want),
            "{field:?} {to:?} {from:?}"
        );
    }
    assert_eq!(whole_fields(Millisecond, (0, 0), (i64::MAX, 0)), None);
    assert_eq!(whole_fields(Day, (i64::MIN, 0), (i64::MAX, 0)), None);
}

/// DuckDB's sums of a DATE and an INTEGER: an infinite DATE stays, NULL is NULL, and past the last
/// DATE a row fails, unless no filter keeps it.
#[test]
fn a_number_of_days_moves_a_date() {
    const INFINITY: i32 = i32::MAX;
    let moved = |last: i64, selected: Option<&[u32]>| {
        let columns = [
            WcolColumn::I64 {
                column: 0,
                values: IntValues::I32(&[18_292, -INFINITY, 5, INFINITY - 1]),
                present: &[1, 1, 0, 1],
            },
            WcolColumn::I64 {
                column: 1,
                values: IntValues::I64(&[-7, 7, 7, last]),
                present: &[1; 4],
            },
        ];
        let expr = ColumnExpr::AddDays { column: 0, days: 1 };
        computed(expr, (4, &columns), &[Int32, Int64], &[], selected)
    };
    let day = |day: i32| Some(Num::Int(day.into()));
    let kept = vec![day(18_285), day(-INFINITY), None, day(INFINITY - 2)];
    assert_eq!(moved(-1, None), Ok(kept));
    assert!(moved(1, None).unwrap_err().contains("the range of a DATE"));
    assert!(moved(1, Some(&[0b0111])).is_ok());
}

/// DuckDB's sums of a DATE, or a time in seconds, and an INTERVAL, in microseconds: months
/// before the rest, and past `i64` an error.
#[test]
fn an_interval_moves_a_date_or_a_time() {
    use crate::program::compute::Ticks;
    use wcol_data::catalog::TimeUnit;
    const DAY: i64 = 86_400_000_000;
    let all = [1; 2];
    // 2020-01-31 and 1969-12-31.
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I32(&[18_292, -1]),
        present: &all,
    }];
    let moved = |months, add| {
        let expr = ColumnExpr::AddInterval {
            column: 0,
            ticks: Ticks::Days,
            unit: TimeUnit::Micros,
            months,
            add,
        };
        computed(expr, (2, &columns), &[Int32], &[], None)
    };
    let ints = |values: [i64; 2]| Ok(values.map(|value| Some(Num::Int(value))).to_vec());
    // 2020-02-29 and 1970-01-31, an hour on.
    let hour = 3_600_000_000;
    let expected = [18_321 * DAY + hour, 30 * DAY + hour];
    assert_eq!(moved(1, hour), ints(expected));
    let past = moved(0, i64::MAX).unwrap_err();
    assert!(past.contains("past the range of a TIMESTAMP"), "{past}");
    // Milliseconds of the year 294248, and of an infinite time, as microseconds.
    let micros = |millis: i64| {
        let expr = ColumnExpr::AddInterval {
            column: 0,
            ticks: Ticks::Of(TimeUnit::Millis),
            unit: TimeUnit::Micros,
            months: 0,
            add: 0,
        };
        let column = WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&[millis]),
            present: &[1],
        };
        computed(expr, (1, &[column]), &[Int64], &[], None)
    };
    let past = micros(9_223_372_800_000_000).unwrap_err();
    assert!(past.contains("past the range of a TIMESTAMP"), "{past}");
    assert_eq!(micros(i64::MAX), Ok(vec![Some(Num::Int(i64::MAX))]));
}

/// DuckDB's `infinity` and `-infinity`, of a DATE and of a TIMESTAMP, stay so cut to a field or
/// moved, and no whole fields lie to or from one. The days beside them are finite.
#[test]
fn an_infinite_date_or_time_stays_so() {
    use crate::program::compute::Ticks;
    use wcol_data::catalog::TimeUnit;
    let all = [1; 4];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I32(&[i32::MAX, -i32::MAX, 31, -1]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(&[i64::MAX, -i64::MAX, 31 * 86_400_000_000, -1]),
            present: &all,
        },
    ];
    let units = [Ticks::Days, Ticks::Of(TimeUnit::Micros)];
    let found = |expr| {
        let found = computed(expr, (4, &columns), &[Int32, Int64], &[], None)?;
        let int = |value| match value {
            Some(Num::Int(value)) => Some(value),
            _ => None,
        };
        Ok::<_, String>(found.into_iter().map(int).collect::<Vec<_>>())
    };
    let endless = [Some(i64::MAX), Some(-i64::MAX)];
    for (column, ticks) in (0..).zip(units) {
        for field in [DateField::Month, DateField::Hour] {
            let start = ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            };
            assert_eq!(found(start).unwrap()[..2], endless, "{ticks:?} {field:?}");
        }
        let moved = ColumnExpr::AddInterval {
            column,
            ticks,
            unit: TimeUnit::Micros,
            months: 1,
            add: 1,
        };
        assert_eq!(found(moved).unwrap()[..2], endless, "{ticks:?}");
        let since = ColumnExpr::DateSub {
            field: DateField::Day,
            from: column,
            to: 1 - column,
            ticks: [ticks, units[1 - column as usize]],
        };
        assert_eq!(found(since), Ok(vec![None, None, Some(0), Some(0)]));
        for field in [DateField::Year, DateField::Minute] {
            let part = ColumnExpr::DatePart {
                column,
                field,
                ticks,
            };
            let part = found(part).unwrap();
            assert_eq!(part[..2], [None; 2], "{ticks:?} {field:?}");
            assert!(part[2..].iter().all(Option::is_some));
        }
    }
    // Milliseconds from before 1970 to the last are more than an `i64` holds.
    let millis = Ticks::Of(TimeUnit::Millis);
    let before = [i64::MAX, i64::MAX, i64::MAX, -1];
    let columns = [
        WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(&[-1; 4]),
            present: &all,
        },
        WcolColumn::I64 {
            column: 1,
            values: IntValues::I64(&before),
            present: &all,
        },
    ];
    let since = ColumnExpr::DateSub {
        field: DateField::Millisecond,
        from: 0,
        to: 1,
        ticks: [millis; 2],
    };
    let since = computed(since, (4, &columns), &[Int64, Int64], &[], None).unwrap();
    assert_eq!(since, [None, None, None, Some(Num::Int(0))]);
    let day = ColumnExpr::Day {
        column: 1,
        unit: TimeUnit::Micros,
    };
    let last = i64::from(i32::MAX);
    assert_eq!(
        found(day),
        Ok(vec![Some(last), Some(-last), Some(31), Some(-1)])
    );
}

/// A finite DATE past a TIMESTAMP's range has none, as in DuckDB.
#[test]
fn a_date_past_a_timestamps_range_fails() {
    use crate::program::compute::Ticks;
    use wcol_data::catalog::TimeUnit;
    let columns = [WcolColumn::I64 {
        column: 0,
        values: IntValues::I32(&[i32::MAX - 1]),
        present: &[1],
    }];
    let midnight = ColumnExpr::AddInterval {
        column: 0,
        ticks: Ticks::Days,
        unit: TimeUnit::Micros,
        months: 0,
        add: 0,
    };
    let failed = computed(midnight, (1, &columns), &[Int32], &[], None);
    assert!(failed
        .unwrap_err()
        .contains("the years 290309 BC to 294247"));
}

/// A quotient is a float's: a plan that asks for an integer one is refused when its scan opens,
/// before any batch, as its planner's bug.
#[test]
fn an_integer_quotient_does_not_open() {
    let expr = arith(ArithOp::Div, 0, 1, Type::Int);
    let Err(error) = Number::new(&expr, &catalog(&[Int64, Int64]), |_| None, 4) else {
        panic!("an integer quotient opened");
    };
    let said = "not a number expression: an integer quotient";
    assert_eq!((error.class(), error.as_str()), (ErrorClass::Bug, said));
}

/// An integer is cast to a DECIMAL of so many digits, and to one of fewer places, as DuckDB casts
/// one: half away from zero, and at 10^digits it fails or, tried, is NULL.
#[test]
fn a_decimals_digits_are_checked_and_rounded_off() {
    const MOST: i64 = 1_000_000_000_000_000_000;
    let cast = |values: &[i64], to| {
        let rows = values.len();
        let column = WcolColumn::I64 {
            column: 0,
            values: IntValues::I64(values),
            present: &vec![1; rows],
        };
        let expr = ColumnExpr::Cast { column: 0, to };
        let found = computed(expr, (rows, &[column]), &[Int64], &[], None)?;
        let int = |value| match value {
            Some(Num::Int(value)) => Some(value),
            _ => None,
        };
        Ok::<_, String>(found.into_iter().map(int).collect::<Vec<_>>())
    };
    let near = [999, -999, 1000, -1000];
    let kept = vec![Some(999), Some(-999), None, None];
    assert_eq!(cast(&near, CastTo::TryDigits(3)), Ok(kept));
    assert_eq!(
        cast(&near[..2], CastTo::Digits(3)),
        Ok(vec![Some(999), Some(-999)])
    );
    for past in [&near[2..3], &near[3..]] {
        assert!(cast(past, CastTo::Digits(3)).unwrap_err().contains("row 0"));
    }
    let edges = [MOST - 1, 1 - MOST, MOST, i64::MIN];
    let kept = vec![Some(MOST - 1), Some(1 - MOST), None, None];
    assert_eq!(cast(&edges, CastTo::TryDigits(18)), Ok(kept));
    assert_eq!(cast(&[0, 1], CastTo::TryDigits(0)), Ok(vec![Some(0), None]));

    let ties = [125, -125, 124, -124, 0];
    let rounded = [13, -13, 12, -12, 0].map(Some).to_vec();
    assert_eq!(cast(&ties, CastTo::Shortened(1)), Ok(rounded));
    let ends = [i64::MAX, i64::MIN, MOST / 2, MOST / 2 - 1];
    let rounded = [9, -9, 1, 0].map(Some).to_vec();
    assert_eq!(cast(&ends, CastTo::Shortened(18)), Ok(rounded));
    assert_eq!(
        cast(&ends, CastTo::Shortened(0)),
        Ok(ends.map(Some).to_vec())
    );
}
