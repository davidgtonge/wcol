//! Number columns computed from number columns: arithmetic, casts, FLOOR, ROUND, comparisons,
//! and the fields of dates and times and their starts.
//! Each operand's rows are read as one slice of `i64` or `f64`, as the column's catalog type
//! says: borrowed where its view holds them so, else widened into a buffer of the column's own,
//! opened with it. Each op is then one loop over typed slices, chosen outside it. An integer
//! that can fail is checked only on the rows the filter keeps that are not NULL: others may
//! hold whatever the scanner left.

use std::cmp::Ordering;

use wcol_data::catalog::CatalogColumn;
use wcol_data::date::{civil_from_days, days_from_civil};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::is_set;
use wcol_data::{Entries, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn};
use wcol_parquet::physical_type;
use wcol_predicate::CmpOp;

use super::read_column;
use crate::program::compute::{ArithOp, CastTo, ColumnExpr, DateField, Ticks, Type};
use crate::program::types::round;

/// The integers an integer column holds, at its physical width.
type Width = std::ops::RangeInclusive<i64>;

const INT32: Width = i32::MIN as i64..=i32::MAX as i64;
const INT64: Width = i64::MIN..=i64::MAX;

/// 2^63, the first float past INT64.
const TWO_63: f64 = 9_223_372_036_854_775_808.0;

/// What a number column does.
#[derive(Clone, Copy)]
enum Op {
    Arith(ArithOp),
    Cast(CastTo),
    Floor,
    Round(i32),
    Compare(CmpOp),
    /// A date's or time's field, or its start, of values counting this many a day.
    Part(DateField, i64),
    Trunc(DateField, i64),
    /// How many whole fields lie from one date or time to another, of values each counting so
    /// many a day.
    Since(DateField, [i64; 2]),
}

pub struct Number {
    op: Op,
    /// Its operands: one, or two.
    operands: [Option<u32>; 2],
    /// Each operand's value where it is an integer constant, whose width is the narrowest
    /// that holds it.
    constants: [Option<i64>; 2],
    /// Each operand's rows, where its view does not hold them as the op reads them.
    read: Read,
    rows: Rows,
}

/// How a number column reads its operands: as integers or floats, into these buffers.
enum Read {
    Ints([Vec<i64>; 2]),
    Floats([Vec<f64>; 2]),
}

/// Where a number column holds the last batch's rows.
enum Rows {
    Int(Vec<i64>),
    Float(Vec<f64>),
}

impl Number {
    /// `expr` over batches of up to `batch_rows` rows of `catalog`'s columns, whose integer
    /// constants `constant` gives.
    pub fn new(
        expr: &ColumnExpr,
        catalog: &[CatalogColumn],
        constant: impl Fn(u32) -> Option<i64>,
        batch_rows: usize,
    ) -> Result<Self, String> {
        let (op, operands) = match *expr {
            ColumnExpr::Arith {
                op, left, right, ..
            } => (Op::Arith(op), [Some(left), Some(right)]),
            ColumnExpr::Cast { column, to } => (Op::Cast(to), [Some(column), None]),
            ColumnExpr::Floor { column } => (Op::Floor, [Some(column), None]),
            ColumnExpr::Round { column, places } => (Op::Round(places), [Some(column), None]),
            ColumnExpr::TruncMinute { seconds } => {
                (Op::Trunc(DateField::Minute, 86_400), [Some(seconds), None])
            }
            ColumnExpr::DatePart {
                column,
                field,
                ticks,
            } => (Op::Part(field, ticks.per_day()), [Some(column), None]),
            ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            } => (Op::Trunc(field, ticks.per_day()), [Some(column), None]),
            ColumnExpr::DateSub {
                field,
                from,
                to,
                ticks,
            } => {
                let op = Op::Since(field, ticks.map(Ticks::per_day));
                (op, [Some(from), Some(to)])
            }
            ColumnExpr::Compare { op, left, right } => (Op::Compare(op), [Some(left), Some(right)]),
            _ => return Err("not a number expression".into()),
        };
        let float = |id: &u32| {
            let physical = catalog.get(*id as usize).map(|column| column.physical);
            matches!(physical, Some(physical_type::DOUBLE | physical_type::FLOAT))
        };
        let floats = match (op, expr.ty()) {
            (Op::Arith(_), of) => of == Type::Float,
            (Op::Floor | Op::Round(_) | Op::Cast(CastTo::Float), _) => true,
            (Op::Cast(_) | Op::Compare(_), _) => operands.iter().flatten().any(float),
            (Op::Part(..) | Op::Trunc(..) | Op::Since(..), _) => false,
        };
        let room = operands.map(|id| id.map_or(0, |_| batch_rows));
        Ok(Self {
            op,
            operands,
            constants: operands.map(|id| id.and_then(&constant)),
            read: match floats {
                true => Read::Floats(room.map(Vec::with_capacity)),
                false => Read::Ints(room.map(Vec::with_capacity)),
            },
            rows: match expr.ty() {
                Type::Float => Rows::Float(vec![0.0; batch_rows]),
                Type::Int | Type::Text => Rows::Int(vec![0; batch_rows]),
            },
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
        let [first, second] = self.operands.map(|at| at.map(|at| read_column(batch, at)));
        let (first, second) = (first.ok_or("no operand")??, second.transpose()?);
        let nulls = &mut nulls[..rows];
        let kept = |row: usize| selected.is_none_or(|words| is_set(words, row));
        let needs = || WcolError::from(format!("computed column {id} needs numbers"));
        // An integer constant's width is the narrowest that holds it.
        let width = |at: usize, width: Width| match self.constants[at] {
            Some(value) if INT32.contains(&value) => INT32,
            Some(_) => INT64,
            None => width,
        };
        let failure = match (&mut self.read, &mut self.rows) {
            (Read::Ints([a, b]), Rows::Int(out)) => {
                let (a, present, a_width) = ints(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                match (self.op, second) {
                    (Op::Arith(op), Some(second)) => {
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
                            ArithOp::Add => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_add(y)))
                            }
                            ArithOp::Sub => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_sub(y)))
                            }
                            ArithOp::Mul => {
                                checked(both, out, nulls, kept, |x, y| fits(x.checked_mul(y)))
                            }
                            // By zero, NULL.
                            ArithOp::Rem => {
                                let failure = checked(both, out, nulls, kept, |x, y| match y {
                                    0 => Some(0),
                                    y => x.checked_rem(y),
                                });
                                (nulls.iter_mut().zip(b))
                                    .for_each(|(n, &y)| *n &= u8::from(y != 0));
                                failure
                            }
                            ArithOp::Div => return Err(needs()),
                        }
                    }
                    (Op::Compare(op), Some(second)) => {
                        let (b, b_present, _) = ints(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            Some(i64::from(op.holds(x.cmp(&y))))
                        })
                    }
                    (Op::Since(field, [from_day, to_day]), Some(second)) => {
                        let (b, b_present, _) = ints(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            whole_fields(field, day_and_time(x, from_day), day_and_time(y, to_day))
                        })
                    }
                    (Op::Cast(CastTo::Date(unit)), None) => {
                        let per_day = Ticks::Of(unit).per_day();
                        checked((a, present, a, present), out, nulls, kept, |x, _| {
                            Some(x.div_euclid(per_day))
                        })
                    }
                    (Op::Cast(to), None) => {
                        let at = if to == CastTo::Int32 { INT32 } else { INT64 };
                        checked((a, present, a, present), out, nulls, kept, |x, _| {
                            Some(x).filter(|x| at.contains(x))
                        })
                    }
                    (Op::Part(field, per_day), None) => {
                        date_part((a, present, a, present), out, nulls, kept, field, per_day)
                    }
                    (Op::Trunc(field, per_day), None) => {
                        date_trunc((a, present, a, present), out, nulls, kept, field, per_day)
                    }
                    _ => return Err(needs()),
                }
            }
            (Read::Floats([a, b]), Rows::Int(out)) => {
                let (a, present) = floats(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                match (self.op, second) {
                    (Op::Compare(op), Some(second)) => {
                        let (b, b_present) = floats(second, rows, b).ok_or_else(needs)?;
                        checked((a, present, b, b_present), out, nulls, kept, |x, y| {
                            Some(i64::from(op.holds(float_order(x, y))))
                        })
                    }
                    // Half to even, as DuckDB casts a DOUBLE; past the type's range, or not a
                    // number, it fails.
                    (Op::Cast(to), None) => {
                        let fits = |x: f64| match to {
                            CastTo::Int32 => {
                                (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&x)
                            }
                            CastTo::Int64 | CastTo::Float | CastTo::Date(_) => {
                                (-TWO_63..TWO_63).contains(&x)
                            }
                        };
                        checked((a, present, a, present), out, nulls, kept, |x, _| {
                            let x = x.round_ties_even();
                            fits(x).then_some(x as i64)
                        })
                    }
                    _ => return Err(needs()),
                }
            }
            (Read::Floats([a, b]), Rows::Float(out)) => {
                let (a, present) = floats(first, rows, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                let one = (a, present, a, present);
                // As IEEE 754 has it, which DuckDB follows: an infinity or NaN, by zero too.
                match (self.op, second) {
                    (Op::Arith(op), Some(second)) => {
                        let (b, b_present) = floats(second, rows, b).ok_or_else(needs)?;
                        let both = (a, present, b, b_present);
                        match op {
                            ArithOp::Add => float_rows(both, out, nulls, |x, y| x + y),
                            ArithOp::Sub => float_rows(both, out, nulls, |x, y| x - y),
                            ArithOp::Mul => float_rows(both, out, nulls, |x, y| x * y),
                            ArithOp::Div => float_rows(both, out, nulls, |x, y| x / y),
                            ArithOp::Rem => float_rows(both, out, nulls, |x, y| x % y),
                        }
                    }
                    (Op::Cast(CastTo::Float), None) => float_rows(one, out, nulls, |x, _| x),
                    (Op::Floor, None) => float_rows(one, out, nulls, |x, _| x.floor()),
                    (Op::Round(places), None) => {
                        float_rows(one, out, nulls, |x, _| round(x, f64::from(places)))
                    }
                    _ => return Err(needs()),
                }
                None
            }
            (Read::Ints(_), Rows::Float(_)) => return Err(needs()),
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
        match &self.rows {
            Rows::Int(values) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&values[..rows]),
                nulls,
            },
            Rows::Float(values) => WcolColumn::F64 {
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
