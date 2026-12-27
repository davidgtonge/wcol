//! Number columns computed from number columns: arithmetic, casts, FLOOR, ROUND, comparisons,
//! and the fields of dates and times and their starts.
//! Each operand's rows are read as one slice of `i64` or `f64`, as the column's catalog type
//! says: borrowed where its view holds them so, else widened into a buffer of the column's own,
//! opened with it. Each op is then one loop over typed slices, chosen outside it. An integer
//! that can fail is checked only on the rows the filter keeps that are not NULL: others may
//! hold whatever the scanner left.

use std::cmp::Ordering;

use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::PhysicalType;
use wcol_data::date::{civil_from_days, days_from_civil, shift};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::{Entries, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn};
use wcol_predicate::CmpOp;

use super::read_column;
use crate::program::compute::{ArithOp, CastTo, ColumnExpr, DateField, MathFn, Ticks, Type};
use crate::program::types::round;

/// The integers an integer column holds, at its physical width.
type Width = std::ops::RangeInclusive<i64>;

const INT32: Width = i32::MIN as i64..=i32::MAX as i64;
const INT64: Width = i64::MIN..=i64::MAX;

/// 2^63, the first float past INT64.
const TWO_63: f64 = 9_223_372_036_854_775_808.0;

pub struct Number {
    /// Its first operand, which every kernel reads.
    first: u32,
    /// Each operand's value where it is an integer constant, whose width is the narrowest
    /// that holds it.
    constants: [Option<i64>; 2],
    kernel: Kernel,
}

/// What a number column does, chosen when its scan opens from what its expression and its
/// operands' catalog types allow: an op, and the buffers of the types it reads and writes.
enum Kernel {
    Ints(IntOp, Buffers<i64, i64>),
    FloatsToInts(FloatToInt, Buffers<f64, i64>),
    Floats(FloatOp, Buffers<f64, f64>),
}

/// A kernel's buffers: each operand's rows, where its view does not hold them as the op reads
/// them, and the last batch's rows.
struct Buffers<R, W> {
    read: [Vec<R>; 2],
    rows: Vec<W>,
}

impl<R, W: Clone + Default> Buffers<R, W> {
    /// For an op of one operand, over batches of up to `batch_rows` rows.
    fn one(batch_rows: usize) -> Self {
        Self {
            read: [Vec::with_capacity(batch_rows), Vec::new()],
            rows: vec![W::default(); batch_rows],
        }
    }

    /// For an op of two.
    fn two(batch_rows: usize) -> Self {
        Self {
            read: [(); 2].map(|()| Vec::with_capacity(batch_rows)),
            rows: vec![W::default(); batch_rows],
        }
    }
}

/// Integers of integers. An op of two operands names its second.
#[derive(Clone, Copy)]
enum IntOp {
    Arith(IntArith, u32),
    Compare(CmpOp, u32),
    /// The day of a time that counts this many a day.
    Day(i64),
    Cast(Fit),
    /// A `TRY_CAST`: a value past them is NULL.
    TryCast(Fit),
    /// A date's or time's field, or its start, of values counting this many a day.
    Part(DateField, i64),
    Trunc(DateField, i64),
    /// How many whole fields lie from one date or time to another, of values each counting so
    /// many a day.
    Since(DateField, [i64; 2], u32),
    /// An INTERVAL added: its operand scaled to the result's unit, of which `per_day` make a
    /// day, then moved.
    Later {
        scale: i64,
        per_day: i64,
        months: i32,
        add: i64,
    },
}

/// The arithmetic integers have: a quotient is a float's.
#[derive(Clone, Copy)]
enum IntArith {
    Add,
    Sub,
    Mul,
    Rem,
}

/// The integers a cast keeps: a value past them fails.
#[derive(Clone, Copy)]
enum Fit {
    Int32,
    Int64,
}

/// Integers of floats.
#[derive(Clone, Copy)]
enum FloatToInt {
    Compare(CmpOp, u32),
    Cast(Fit),
    TryCast(Fit),
}

impl Fit {
    fn keeps(self, value: i64) -> Option<i64> {
        let width = match self {
            Fit::Int32 => INT32,
            Fit::Int64 => INT64,
        };
        Some(value).filter(|value| width.contains(value))
    }

    /// `x` as DuckDB casts a DOUBLE, half to even: none past the range, or of no number.
    fn rounded(self, x: f64) -> Option<i64> {
        let x = x.round_ties_even();
        let fits = match self {
            Fit::Int32 => (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&x),
            Fit::Int64 => (-TWO_63..TWO_63).contains(&x),
        };
        fits.then_some(x as i64)
    }
}

/// Floats of floats.
#[derive(Clone, Copy)]
enum FloatOp {
    Arith(ArithOp, u32),
    /// A cast to a float: the operand as a float reads it.
    Cast,
    Math(MathFn),
    Round(i32),
}

impl Number {
    /// `expr` over batches of up to `batch_rows` rows of `catalog`'s columns, whose integer
    /// constants `constant` gives.
    pub fn new(
        expr: &ColumnExpr,
        catalog: &[CatalogColumn],
        constant: impl Fn(u32) -> Option<i64>,
        batch_rows: usize,
    ) -> WcolResult<Self> {
        let float = |id: u32| {
            let physical = catalog.get(id as usize).map(|column| column.physical);
            matches!(physical, Some(PhysicalType::Double | PhysicalType::Float))
        };
        let part = |op: IntOp| Kernel::Ints(op, Buffers::one(batch_rows));
        let (first, second, kernel) = match *expr {
            ColumnExpr::Arith {
                op,
                left,
                right,
                of,
            } => {
                let kernel = match (of, op) {
                    (Type::Float, op) => {
                        Kernel::Floats(FloatOp::Arith(op, right), Buffers::two(batch_rows))
                    }
                    (Type::Int | Type::Text, op) => {
                        let op = match op {
                            ArithOp::Add => IntArith::Add,
                            ArithOp::Sub => IntArith::Sub,
                            ArithOp::Mul => IntArith::Mul,
                            ArithOp::Rem => IntArith::Rem,
                            ArithOp::Div => {
                                return Err("not a number expression: an integer quotient".into())
                            }
                            ArithOp::Pow => {
                                return Err("not a number expression: an integer power".into())
                            }
                        };
                        Kernel::Ints(IntOp::Arith(op, right), Buffers::two(batch_rows))
                    }
                };
                (left, Some(right), kernel)
            }
            ColumnExpr::Compare { op, left, right } => {
                let kernel = match float(left) || float(right) {
                    true => Kernel::FloatsToInts(
                        FloatToInt::Compare(op, right),
                        Buffers::two(batch_rows),
                    ),
                    false => Kernel::Ints(IntOp::Compare(op, right), Buffers::two(batch_rows)),
                };
                (left, Some(right), kernel)
            }
            ColumnExpr::Cast { column, to } => {
                let fit = match to {
                    CastTo::Int32 | CastTo::TryInt32 => Fit::Int32,
                    CastTo::Int64
                    | CastTo::TryInt64
                    | CastTo::Float
                    | CastTo::TryFloat
                    | CastTo::Date(_) => Fit::Int64,
                };
                let tried = matches!(to, CastTo::TryInt32 | CastTo::TryInt64);
                let kernel = match to {
                    CastTo::Float | CastTo::TryFloat => {
                        Kernel::Floats(FloatOp::Cast, Buffers::one(batch_rows))
                    }
                    _ if float(column) => {
                        let op = match tried {
                            true => FloatToInt::TryCast(fit),
                            false => FloatToInt::Cast(fit),
                        };
                        Kernel::FloatsToInts(op, Buffers::one(batch_rows))
                    }
                    CastTo::Date(unit) => part(IntOp::Day(Ticks::Of(unit).per_day())),
                    CastTo::Int32 | CastTo::Int64 => part(IntOp::Cast(fit)),
                    CastTo::TryInt32 | CastTo::TryInt64 => part(IntOp::TryCast(fit)),
                };
                (column, None, kernel)
            }
            ColumnExpr::Math { column, f } => {
                let kernel = Kernel::Floats(FloatOp::Math(f), Buffers::one(batch_rows));
                (column, None, kernel)
            }
            ColumnExpr::Round { column, places } => {
                let kernel = Kernel::Floats(FloatOp::Round(places), Buffers::one(batch_rows));
                (column, None, kernel)
            }
            ColumnExpr::TruncMinute { seconds } => {
                (seconds, None, part(IntOp::Trunc(DateField::Minute, 86_400)))
            }
            ColumnExpr::DatePart {
                column,
                field,
                ticks,
            } => (column, None, part(IntOp::Part(field, ticks.per_day()))),
            ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            } => (column, None, part(IntOp::Trunc(field, ticks.per_day()))),
            ColumnExpr::DateSub {
                field,
                from,
                to,
                ticks,
            } => {
                let op = IntOp::Since(field, ticks.map(Ticks::per_day), to);
                (from, Some(to), Kernel::Ints(op, Buffers::two(batch_rows)))
            }
            ColumnExpr::AddInterval {
                column,
                ticks,
                unit,
                months,
                add,
            } => {
                let per_day = Ticks::Of(unit).per_day();
                let scale = per_day / ticks.per_day();
                let later = IntOp::Later {
                    scale,
                    per_day,
                    months,
                    add,
                };
                (column, None, part(later))
            }
            _ => return Err("not a number expression".into()),
        };
        Ok(Self {
            first,
            constants: [Some(first), second].map(|id| id.and_then(&constant)),
            kernel,
        })
    }

    /// Compute column `id` for `batch`'s rows from its columns, those `selected` keeps (all
    /// without) checked, its presence into `nulls`.
    pub fn compute(
        &mut self,
        id: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        nulls: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let first = read_column(batch, self.first)?;
        let nulls = &mut nulls[..rows];
        let kept = |row: usize| selected.is_none_or(|words| is_set(words, row));
        let needs = || WcolError::from(format!("computed column {id} needs numbers"));
        // An integer constant's width is the narrowest that holds it.
        let width = |at: usize, width: Width| match self.constants[at] {
            Some(value) if INT32.contains(&value) => INT32,
            Some(_) => INT64,
            None => width,
        };
        let failure = match &mut self.kernel {
            Kernel::Ints(op, buffers) => {
                let Buffers {
                    read: [a, b],
                    rows: out,
                } = buffers;
                let (a, present, a_width) = ints(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                let one = (a, present, a, present);
                match *op {
                    IntOp::Arith(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, b_width) = ints(second, rows, b).ok_or_else(needs)?;
                        let (a_width, b_width) = (width(0, a_width), width(1, b_width));
                        let at = if b_width.end() > a_width.end() {
                            b_width
                        } else {
                            a_width
                        };
                        let both = (a, present, b, b_present);
                        let fits = |value: Option<i64>| value.filter(|value| at.contains(value));
                        match op {
                            IntArith::Add => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_add(y)))
                            }
                            IntArith::Sub => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_sub(y)))
                            }
                            IntArith::Mul => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_mul(y)))
                            }
                            // By zero, NULL.
                            IntArith::Rem => {
                                let failure = checked(both, out, nulls, kept, |x, y| match y {
                                    0 => Some(0),
                                    y => x.checked_rem(y),
                                });
                                (nulls.iter_mut().zip(b))
                                    .for_each(|(n, &y)| *n &= u8::from(y != 0));
                                failure
                            }
                        }
                    }
                    IntOp::Compare(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, _) = ints(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            Some(i64::from(op.holds(x.cmp(&y))))
                        })
                    }
                    IntOp::Since(field, [from_day, to_day], second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, _) = ints(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            whole_fields(field, day_and_time(x, from_day), day_and_time(y, to_day))
                        })
                    }
                    IntOp::Day(per_day) => {
                        checked(one, out, nulls, kept, |x, _| Some(x.div_euclid(per_day)))
                    }
                    IntOp::Cast(fit) => checked(one, out, nulls, kept, |x, _| fit.keeps(x)),
                    IntOp::TryCast(fit) => tried(a, present, out, nulls, |x| fit.keeps(x)),
                    IntOp::Part(field, per_day) => date_part(one, out, nulls, kept, field, per_day),
                    IntOp::Trunc(field, per_day) => {
                        date_trunc(one, out, nulls, kept, field, per_day)
                    }
                    IntOp::Later {
                        scale,
                        per_day,
                        months,
                        add,
                    } => checked(one, out, nulls, kept, |x, _| {
                        shift(x.checked_mul(scale)?, per_day, months, add)
                    }),
                }
            }
            Kernel::FloatsToInts(op, buffers) => {
                let Buffers {
                    read: [a, b],
                    rows: out,
                } = buffers;
                let (a, present) = floats(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                match *op {
                    FloatToInt::Compare(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present) = floats(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            Some(i64::from(op.holds(float_order(x, y))))
                        })
                    }
                    // Past the type's range, or not a number, it fails.
                    FloatToInt::Cast(fit) => {
                        let one = (a, present, a, present);
                        checked(one, out, nulls, kept, |x, _| fit.rounded(x))
                    }
                    FloatToInt::TryCast(fit) => tried(a, present, out, nulls, |x| fit.rounded(x)),
                }
            }
            Kernel::Floats(op, buffers) => {
                let Buffers {
                    read: [a, b],
                    rows: out,
                } = buffers;
                let (a, present) = floats(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                let one = (a, present, a, present);
                // As IEEE 754 has it, which DuckDB follows: an infinity or NaN, by zero too.
                match *op {
                    FloatOp::Arith(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present) = floats(second, rows, b).ok_or_else(needs)?;
                        let both = (a, present, b, b_present);
                        match op {
                            ArithOp::Add => float_rows(both, out, nulls, |x, y| x + y),
                            ArithOp::Sub => float_rows(both, out, nulls, |x, y| x - y),
                            ArithOp::Mul => float_rows(both, out, nulls, |x, y| x * y),
                            ArithOp::Div => float_rows(both, out, nulls, |x, y| x / y),
                            ArithOp::Rem => float_rows(both, out, nulls, |x, y| x % y),
                            ArithOp::Pow => float_rows(both, out, nulls, f64::powf),
                        }
                    }
                    FloatOp::Cast => float_rows(one, out, nulls, |x, _| x),
                    FloatOp::Math(f) => match f {
                        MathFn::Floor => float_rows(one, out, nulls, |x, _| x.floor()),
                        MathFn::Sqrt => float_rows(one, out, nulls, |x, _| x.sqrt()),
                        MathFn::Ln => float_rows(one, out, nulls, |x, _| x.ln()),
                        MathFn::Log10 => float_rows(one, out, nulls, |x, _| x.log10()),
                        MathFn::Exp => float_rows(one, out, nulls, |x, _| x.exp()),
                    },
                    FloatOp::Round(places) => {
                        float_rows(one, out, nulls, |x, _| round(x, f64::from(places)))
                    }
                }
                None
            }
        };
        failure.map_or(Ok(()), |row| {
            Err(WcolError::new(
                ErrorClass::BadInput,
                format!("computed column {id} overflows its type at row {row}"),
            ))
        })
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `nulls`.
    pub fn view<'a>(&'a self, id: u32, rows: usize, nulls: &'a [u8]) -> WcolColumn<'a> {
        match &self.kernel {
            Kernel::Ints(_, Buffers { rows: values, .. })
            | Kernel::FloatsToInts(_, Buffers { rows: values, .. }) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&values[..rows]),
                nulls,
            },
            Kernel::Floats(_, Buffers { rows: values, .. }) => WcolColumn::F64 {
                column: id,
                values: FloatValues::F64(&values[..rows]),
                nulls,
            },
        }
    }
}

/// Two operands' values and presence.
type Both<'a, T> = (&'a [T], &'a [u8], &'a [T], &'a [u8]);

/// `both`'s first `rows` rows: a loop over `0..rows` then indexes them without bounds checks.
fn first<T>((a, a_present, b, b_present): Both<'_, T>, rows: usize) -> Both<'_, T> {
    (
        &a[..rows],
        &a_present[..rows],
        &b[..rows],
        &b_present[..rows],
    )
}

/// Each row's `f` of its operands into `out`, 0 where `f` has none, and its presence, both
/// operands', into `nulls`. The first row `f` has none for that is present and `kept` is the
/// failure.
fn checked<T: Copy>(
    both: Both<'_, T>,
    out: &mut [i64],
    nulls: &mut [u8],
    kept: impl Fn(usize) -> bool,
    f: impl Fn(T, T) -> Option<i64>,
) -> Option<usize> {
    let rows = out.len();
    let ((a, a_present, b, b_present), nulls) = (first(both, rows), &mut nulls[..rows]);
    let mut failure = None;
    for row in 0..rows {
        let present = a_present[row] & b_present[row];
        nulls[row] = present;
        out[row] = f(a[row], b[row]).unwrap_or_else(|| {
            if present != 0 && failure.is_none() && kept(row) {
                failure = Some(row);
            }
            0
        });
    }
    failure
}

/// [`checked`] of one operand for a `TRY_CAST`: a row `f` has none for is NULL, and none fails.
fn tried<T: Copy>(
    values: &[T],
    present: &[u8],
    out: &mut [i64],
    nulls: &mut [u8],
    f: impl Fn(T) -> Option<i64>,
) -> Option<usize> {
    let read = values.iter().zip(present);
    for ((out, null), (&x, &present)) in out.iter_mut().zip(nulls).zip(read) {
        let value = f(x);
        *out = value.unwrap_or(0);
        *null = present & u8::from(value.is_some());
    }
    None
}

/// Each row's `f` of its operands into `out`, and its presence, both operands', into `nulls`.
fn float_rows(both: Both<'_, f64>, out: &mut [f64], nulls: &mut [u8], f: impl Fn(f64, f64) -> f64) {
    let rows = out.len();
    let ((a, a_present, b, b_present), nulls) = (first(both, rows), &mut nulls[..rows]);
    for row in 0..rows {
        out[row] = f(a[row], b[row]);
        nulls[row] = a_present[row] & b_present[row];
    }
}

/// Each row's `field` of its date or time, counting `per_day` a day, as DuckDB's `EXTRACT`
/// gives it: of a date's time, 0. Checked as [`checked`] is, though none fails.
fn date_part(
    one: Both<'_, i64>,
    out: &mut [i64],
    nulls: &mut [u8],
    kept: impl Fn(usize) -> bool,
    field: DateField,
    per_day: i64,
) -> Option<usize> {
    let per_second = per_day / 86_400;
    let (unit, of) = match field {
        DateField::Millisecond => {
            return checked(one, out, nulls, kept, |x, _| {
                Some(day_and_time(x, per_day).1 / 1_000_000 % 60_000)
            })
        }
        DateField::Hour => (3600, 24),
        DateField::Minute => (60, 60),
        DateField::Second => (1, 60),
        // One loop for the fields of a day: which of them it is costs a row little.
        _ => {
            return checked(one, out, nulls, kept, |x, _| {
                Some(day_part(field, x.div_euclid(per_day)))
            })
        }
    };
    if per_second == 0 {
        return checked(one, out, nulls, kept, |_, _| Some(0));
    }
    let unit = unit * per_second;
    checked(one, out, nulls, kept, |x, _| {
        Some(x.rem_euclid(per_day) / unit % of)
    })
}

/// The `field` of `day`, counted from 1970-01-01, that its time does not change.
fn day_part(field: DateField, day: i64) -> i64 {
    match field {
        DateField::Week => (day_of_year(monday(day) + 3) - 1) / 7 + 1,
        DateField::DayOfWeek => days_since_monday(day + 1),
        DateField::IsoDayOfWeek => days_since_monday(day) + 1,
        DateField::DayOfYear => day_of_year(day),
        _ => {
            let (year, month, day) = civil_from_days(day);
            match field {
                DateField::Year => year,
                DateField::Quarter => (month - 1) / 3 + 1,
                DateField::Month => month,
                _ => day,
            }
        }
    }
}

/// Each row's date or time, counting `per_day` a day, down to the start of its `field`, as
/// DuckDB's `DATE_TRUNC` gives it: a TIMESTAMP in the same unit, or of a date in seconds.
fn date_trunc(
    one: Both<'_, i64>,
    out: &mut [i64],
    nulls: &mut [u8],
    kept: impl Fn(usize) -> bool,
    field: DateField,
    per_day: i64,
) -> Option<usize> {
    let per_second = per_day / 86_400;
    let scale = if per_day == 1 { 86_400 } else { 1 };
    let step = match field {
        DateField::Hour => 3600 * per_second,
        DateField::Minute => 60 * per_second,
        DateField::Second => per_second,
        // Coarser ticks have none within one.
        DateField::Millisecond => (per_second / 1000).max(1),
        _ => {
            return checked(one, out, nulls, kept, |x, _| {
                first_day(field, x.div_euclid(per_day))
                    .checked_mul(per_day)?
                    .checked_mul(scale)
            })
        }
    };
    // A date's time fields leave the date as it is.
    if per_second == 0 {
        return checked(one, out, nulls, kept, |x, _| x.checked_mul(scale));
    }
    checked(one, out, nulls, kept, |x, _| {
        x.div_euclid(step).checked_mul(step)
    })
}

const NANOS_A_DAY: i64 = 86_400_000_000_000;

/// A date or time counting `per_day` a day: its day from 1970-01-01, and the nanoseconds since
/// that began.
fn day_and_time(value: i64, per_day: i64) -> (i64, i64) {
    let time = value.rem_euclid(per_day) * (NANOS_A_DAY / per_day);
    (value.div_euclid(per_day), time)
}

/// How many whole `field`s lie from `from` to `to`, each a day and its nanoseconds, as DuckDB's
/// `DATE_SUB` counts them; a day's number in its week or year counts days. `None` past an `i64`.
fn whole_fields(field: DateField, from: (i64, i64), to: (i64, i64)) -> Option<i64> {
    if from > to {
        return whole_fields(field, to, from).map(|fields| -fields);
    }
    let borrowed = i64::from(from.1 > to.1);
    let days = (to.0.checked_sub(from.0)?).checked_sub(borrowed)?;
    let time = to.1 - from.1 + borrowed * NANOS_A_DAY;
    let of_a_day =
        |per_day: i64| (days.checked_mul(per_day)?).checked_add(time / (NANOS_A_DAY / per_day));
    match field {
        DateField::Year => Some(whole_months(from, to) / 12),
        DateField::Quarter => Some(whole_months(from, to) / 3),
        DateField::Month => Some(whole_months(from, to)),
        DateField::Week => Some(days / 7),
        DateField::Hour => of_a_day(24),
        DateField::Minute => of_a_day(1440),
        DateField::Second => of_a_day(86_400),
        DateField::Millisecond => of_a_day(86_400_000),
        DateField::Day | DateField::DayOfWeek | DateField::IsoDayOfWeek | DateField::DayOfYear => {
            Some(days)
        }
    }
}

/// How many whole months lie from `from` to `to`, not before it. From a day that the month of
/// `to` does not have, they are whole on its last day.
fn whole_months(from: (i64, i64), to: (i64, i64)) -> i64 {
    let (from_year, from_month, from_day) = civil_from_days(from.0);
    let (year, month, day) = civil_from_days(to.0);
    let is_last = || civil_from_days(to.0 + 1).2 == 1;
    let starts_on = if from_day > day && is_last() {
        day
    } else {
        from_day
    };
    let months = (year - from_year) * 12 + month - from_month;
    months - i64::from((starts_on, from.1) > (day, to.1))
}

/// The day, counted from 1970-01-01, on which the `field` that `day` is in starts. A day's number
/// in its week or year starts with the day.
fn first_day(field: DateField, day: i64) -> i64 {
    let months = match field {
        DateField::Year => 12,
        DateField::Quarter => 3,
        DateField::Month => 1,
        DateField::Week => return monday(day),
        _ => return day,
    };
    let (year, month, _) = civil_from_days(day);
    days_from_civil(year, month - (month - 1) % months, 1)
}

/// The Monday of the week that `day`, counted from Thursday 1970-01-01, is in.
fn monday(day: i64) -> i64 {
    day - days_since_monday(day)
}

fn days_since_monday(day: i64) -> i64 {
    (day + 3).rem_euclid(7)
}

/// The number of `day` in its year, the first 1.
fn day_of_year(day: i64) -> i64 {
    let (year, ..) = civil_from_days(day);
    day - days_from_civil(year, 1, 1) + 1
}

/// Floats in DuckDB's order: NaN equal to NaN and above every other number, -0 equal to 0.
fn float_order(x: f64, y: f64) -> Ordering {
    x.partial_cmp(&y)
        .unwrap_or_else(|| x.is_nan().cmp(&y.is_nan()))
}

/// `column`'s first `rows` integers as `i64`s, its presence, and its width: borrowed where its
/// view holds `i64`s, else widened into `buffer`.
fn ints<'a>(
    column: WcolColumn<'a>,
    rows: usize,
    buffer: &'a mut Vec<i64>,
) -> Option<(&'a [i64], &'a [u8], Width)> {
    buffer.clear();
    let (nulls, width) = match column {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            nulls,
            ..
        } => return Some((&values[..rows], &nulls[..rows], INT64)),
        WcolColumn::I64 {
            values: IntValues::I32(values),
            nulls,
            ..
        } => {
            buffer.extend(values[..rows].iter().map(|&x| i64::from(x)));
            (nulls, INT32)
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            let width = match entries {
                Entries::Int32(_) => INT32,
                Entries::Int64(_) => INT64,
                _ => return None,
            };
            // A NULL row's id may be any the scanner left.
            let entry = |&id: &u32| entries.int(id as usize).unwrap_or(0);
            buffer.extend(ids[..rows].iter().map(entry));
            (nulls, width)
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::F64 { .. }
        | WcolColumn::Utf8 { .. } => return None,
    };
    Some((buffer, &nulls[..rows], width))
}

/// `column`'s first `rows` numbers as `f64`s, and its presence: borrowed where its view holds
/// `f64`s, else widened into `buffer`.
fn floats<'a>(
    column: WcolColumn<'a>,
    rows: usize,
    buffer: &'a mut Vec<f64>,
) -> Option<(&'a [f64], &'a [u8])> {
    buffer.clear();
    let nulls = match column {
        WcolColumn::F64 {
            values: FloatValues::F64(values),
            nulls,
            ..
        } => return Some((&values[..rows], &nulls[..rows])),
        WcolColumn::F64 { values, nulls, .. } => {
            buffer.extend(values.iter().take(rows));
            nulls
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::Utf8 { .. } => return None,
        WcolColumn::I64 { values, nulls, .. } => {
            buffer.extend(values.iter().take(rows).map(|x| x as f64));
            nulls
        }
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            let entry =
                |id: usize| (entries.float(id)).or_else(|| entries.int(id).map(|x| x as f64));
            if entries.kind() == EntryKind::Bytes || matches!(entries, Entries::Bools(_)) {
                return None;
            }
            // A NULL row's id may be any the scanner left.
            buffer.extend(
                ids[..rows]
                    .iter()
                    .map(|&id| entry(id as usize).unwrap_or(0.0)),
            );
            nulls
        }
    };
    Some((buffer, &nulls[..rows]))
}

#[cfg(test)]
mod tests;
