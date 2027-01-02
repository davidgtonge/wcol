//! Number columns computed from number columns: arithmetic, casts, FLOOR, ROUND, comparisons,
//! and the fields of dates and times and their starts.
//! Each operand's rows are read as one slice of `i64` or `f64`, as the column's catalog type
//! says: borrowed where its view holds them so, else widened into a buffer of the column's own,
//! opened with it. Each op is then one loop over typed slices, chosen outside it, or where the
//! filter keeps few rows over those alone ([`Kept`]). An integer that can fail is checked only on
//! the rows the filter keeps that are not NULL: others may hold whatever the scanner left.

use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::{PhysicalType, TimeUnit};
use wcol_data::date::{add_days, civil_from_days, days_from_civil, shift};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::mask::{count, for_each_set, is_set};
use wcol_data::{Entries, EntryKind, FloatValues, IntValues, WcolBatch, WcolColumn};
use wcol_predicate::CmpOp;

use super::read_column;
use crate::program::compute::{ArithOp, CastTo, ColumnExpr, DateField, MathFn, Ticks, Type};
use crate::program::native::NativeHost;
use crate::program::types::{float_order, round};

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
    /// The day of a time counting so.
    Day(Ticks),
    Cast(Fit),
    /// A `TRY_CAST`: a value past them is NULL.
    TryCast(Fit),
    /// Its last digits rounded off, those below this power of ten.
    Shorten(i64),
    /// A date's or time's field, or its start, of values counting so.
    Part(DateField, Ticks),
    Trunc(DateField, Ticks),
    /// How many whole fields lie from one date or time to another, of values each counting so.
    Since(DateField, [Ticks; 2], u32),
    /// So many days added to a DATE.
    AddDays(u32),
    /// An INTERVAL added: its operand, counting `from`, scaled to the result's unit, of which
    /// `per_day` make a day, then moved.
    Later {
        from: Ticks,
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
    /// Those nearer zero than this power of ten.
    Below(i64),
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
            Fit::Below(limit) => 1 - limit..=limit - 1,
        };
        Some(value).filter(|value| width.contains(value))
    }

    /// `x` as DuckDB casts a DOUBLE, half to even: none past the range, or of no number.
    fn rounded(self, x: f64) -> Option<i64> {
        let x = x.round_ties_even();
        let fits = match self {
            Fit::Int32 => (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&x),
            Fit::Int64 => (-TWO_63..TWO_63).contains(&x),
            Fit::Below(limit) => x.abs() < limit as f64,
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
            } => (left, Some(right), Kernel::arith(op, of, right, batch_rows)?),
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
                (column, None, Kernel::cast(to, float(column), batch_rows)?)
            }
            ColumnExpr::Math { column, f } => {
                let kernel = Kernel::Floats(FloatOp::Math(f), Buffers::one(batch_rows));
                (column, None, kernel)
            }
            ColumnExpr::Round { column, places } => {
                let kernel = Kernel::Floats(FloatOp::Round(places), Buffers::one(batch_rows));
                (column, None, kernel)
            }
            ColumnExpr::Day { column, unit } => (column, None, part(IntOp::Day(Ticks::Of(unit)))),
            ColumnExpr::DatePart {
                column,
                field,
                ticks,
            } => (column, None, part(IntOp::Part(field, ticks))),
            ColumnExpr::DateTrunc {
                column,
                field,
                ticks,
            } => (column, None, part(IntOp::Trunc(field, ticks))),
            ColumnExpr::DateSub {
                field,
                from,
                to,
                ticks,
            } => {
                let op = IntOp::Since(field, ticks, to);
                (from, Some(to), Kernel::Ints(op, Buffers::two(batch_rows)))
            }
            ColumnExpr::AddDays { column, days } => (
                column,
                Some(days),
                Kernel::Ints(IntOp::AddDays(days), Buffers::two(batch_rows)),
            ),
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
                    from: ticks,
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
    /// without) checked, its presence into `present`.
    pub fn compute(
        &mut self,
        id: u32,
        batch: &WcolBatch<'_>,
        selected: Option<&[u32]>,
        present: &mut [u8],
    ) -> WcolResult<()> {
        let rows = batch.row_count;
        let first = read_column(batch, self.first)?;
        let present = &mut present[..rows];
        let kept = Kept::of(selected, rows);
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
                let (a, a_present, a_width) = ints(first, rows, kept, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                let one = (a, a_present, a, a_present);
                match *op {
                    IntOp::Arith(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, b_width) =
                            ints(second, rows, kept, b).ok_or_else(needs)?;
                        let (a_width, b_width) = (width(0, a_width), width(1, b_width));
                        let at = if b_width.end() > a_width.end() {
                            b_width
                        } else {
                            a_width
                        };
                        let both = (a, a_present, b, b_present);
                        let fits = |value: Option<i64>| value.filter(|value| at.contains(value));
                        match op {
                            IntArith::Add => {
                                checked(both, out, present, kept, |x, y| fits(x.checked_add(y)))
                            }
                            IntArith::Sub => {
                                checked(both, out, present, kept, |x, y| fits(x.checked_sub(y)))
                            }
                            IntArith::Mul => {
                                checked(both, out, present, kept, |x, y| fits(x.checked_mul(y)))
                            }
                            // By zero, NULL.
                            IntArith::Rem => {
                                let failure = checked(both, out, present, kept, |x, y| match y {
                                    0 => Some(0),
                                    y => x.checked_rem(y),
                                });
                                (present.iter_mut().zip(b))
                                    .for_each(|(n, &y)| *n &= u8::from(y != 0));
                                failure
                            }
                        }
                    }
                    IntOp::Compare(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, _) = ints(second, rows, kept, b).ok_or_else(needs)?;
                        checked((a, a_present, b, b_present), out, present, kept, |x, y| {
                            Some(i64::from(op.holds(x.cmp(&y))))
                        })
                    }
                    IntOp::AddDays(second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, _) = ints(second, rows, kept, b).ok_or_else(needs)?;
                        checked((a, a_present, b, b_present), out, present, kept, add_days)
                    }
                    IntOp::Since(field, [from, to], second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present, _) = ints(second, rows, kept, b).ok_or_else(needs)?;
                        let both = (a, a_present, b, b_present);
                        let endless = |at: usize, ticks: Ticks, values: &[i64]| {
                            let whole = || holds_infinite(ticks, &values[..rows]);
                            self.constants[at].map_or_else(whole, |value| ticks.is_infinite(value))
                        };
                        let (of_from, of_to) = (endless(0, from, a), endless(1, to, b));
                        let failure = match (field, from, to) {
                            (DateField::Day, Ticks::Days, Ticks::Days) => {
                                checked(both, out, present, kept, |x, y| y.checked_sub(x))
                            }
                            // Of an infinite one, NULL, they may be too many.
                            _ => checked(both, out, present, kept, |x, y| {
                                if of_from && from.is_infinite(x) || of_to && to.is_infinite(y) {
                                    return Some(0);
                                }
                                whole_fields(
                                    field,
                                    day_and_time(x, from.per_day()),
                                    day_and_time(y, to.per_day()),
                                )
                            }),
                        };
                        if of_from {
                            null_infinite(present, a, from);
                        }
                        if of_to {
                            null_infinite(present, b, to);
                        }
                        failure
                    }
                    IntOp::Day(ticks) => {
                        let per_day = ticks.per_day();
                        finite(one, out, present, kept, [ticks, Ticks::Days], |x| {
                            Some(x.div_euclid(per_day))
                        })
                    }
                    IntOp::Cast(fit) => checked(one, out, present, kept, |x, _| fit.keeps(x)),
                    IntOp::TryCast(fit) => tried(a, a_present, out, present, |x| fit.keeps(x)),
                    IntOp::Shorten(power) => {
                        checked(one, out, present, kept, |x, _| Some(shortened(x, power)))
                    }
                    IntOp::Part(field, ticks) => {
                        let per_day = ticks.per_day();
                        let failure = date_part(one, out, present, kept, field, per_day);
                        if holds_infinite(ticks, &a[..rows]) {
                            null_infinite(present, a, ticks);
                        }
                        failure
                    }
                    IntOp::Trunc(field, ticks) => date_trunc(one, out, present, kept, field, ticks),
                    IntOp::Later {
                        from,
                        scale,
                        per_day,
                        months,
                        add,
                    } => finite(one, out, present, kept, [from, MICROS], |x| {
                        shift(x.checked_mul(scale)?, per_day, months, add)
                    }),
                }
            }
            Kernel::FloatsToInts(op, buffers) => {
                let Buffers {
                    read: [a, b],
                    rows: out,
                } = buffers;
                let (a, a_present) = floats(first, rows, kept, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                match *op {
                    FloatToInt::Compare(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present) = floats(second, rows, kept, b).ok_or_else(needs)?;
                        checked((a, a_present, b, b_present), out, present, kept, |x, y| {
                            Some(i64::from(op.holds(float_order(x, y))))
                        })
                    }
                    // Past the type's range, or not a number, it fails.
                    FloatToInt::Cast(fit) => {
                        let one = (a, a_present, a, a_present);
                        checked(one, out, present, kept, |x, _| fit.rounded(x))
                    }
                    FloatToInt::TryCast(fit) => {
                        tried(a, a_present, out, present, |x| fit.rounded(x))
                    }
                }
            }
            Kernel::Floats(op, buffers) => {
                let Buffers {
                    read: [a, b],
                    rows: out,
                } = buffers;
                let (a, a_present) = floats(first, rows, kept, a).ok_or_else(needs)?;
                let out = &mut out[..rows];
                let one = (a, a_present, a, a_present);
                // As IEEE 754 has it, which DuckDB follows: an infinity or NaN, by zero too.
                match *op {
                    FloatOp::Arith(op, second) => {
                        let second = read_column(batch, second)?;
                        let (b, b_present) = floats(second, rows, kept, b).ok_or_else(needs)?;
                        let both = (a, a_present, b, b_present);
                        match op {
                            ArithOp::Add => float_rows(both, out, present, kept, |x, y| x + y),
                            ArithOp::Sub => float_rows(both, out, present, kept, |x, y| x - y),
                            ArithOp::Mul => float_rows(both, out, present, kept, |x, y| x * y),
                            ArithOp::Div => float_rows(both, out, present, kept, |x, y| x / y),
                            ArithOp::Rem => float_rows(both, out, present, kept, |x, y| x % y),
                            ArithOp::Pow => float_rows(both, out, present, kept, f64::powf),
                        }
                    }
                    FloatOp::Cast => float_rows(one, out, present, kept, |x, _| x),
                    FloatOp::Math(f) => match f {
                        MathFn::Floor => float_rows(one, out, present, kept, |x, _| x.floor()),
                        MathFn::Sqrt => float_rows(one, out, present, kept, |x, _| x.sqrt()),
                        MathFn::Ln => float_rows(one, out, present, kept, |x, _| x.ln()),
                        MathFn::Log10 => float_rows(one, out, present, kept, |x, _| x.log10()),
                        MathFn::Exp => float_rows(one, out, present, kept, |x, _| x.exp()),
                    },
                    FloatOp::Round(places) => {
                        float_rows(one, out, present, kept, |x, _| round(x, f64::from(places)))
                    }
                }
                None
            }
        };
        let why = match self.kernel {
            Kernel::Ints(IntOp::Later { .. }, _) => {
                "is past the range of a TIMESTAMP, in microseconds the years 290309 BC to 294247,"
            }
            Kernel::Ints(IntOp::AddDays(_), _) => {
                "is past the range of a DATE, the years 5877642 BC to 5881580,"
            }
            _ => "overflows its type, or the 64 bits WCOL holds it in,",
        };
        failure.map_or(Ok(()), |row| {
            Err(WcolError::new(
                ErrorClass::BadInput,
                format!("computed column {id} {why} at row {row}"),
            ))
        })
    }

    /// The last batch's `rows` rows, as column `id` whose presence is `present`.
    pub fn view<'a>(&'a self, id: u32, rows: usize, present: &'a [u8]) -> WcolColumn<'a> {
        match &self.kernel {
            Kernel::Ints(_, Buffers { rows: values, .. })
            | Kernel::FloatsToInts(_, Buffers { rows: values, .. }) => WcolColumn::I64 {
                column: id,
                values: IntValues::I64(&values[..rows]),
                present,
            },
            Kernel::Floats(_, Buffers { rows: values, .. }) => WcolColumn::F64 {
                column: id,
                values: FloatValues::F64(&values[..rows]),
                present,
            },
        }
    }
}

impl Kernel {
    /// `op` of numbers of type `of`, its second operand the column `right`.
    fn arith(op: ArithOp, of: Type, right: u32, batch_rows: usize) -> WcolResult<Self> {
        if of == Type::Float {
            let op = FloatOp::Arith(op, right);
            return Ok(Self::Floats(op, Buffers::two(batch_rows)));
        }
        let op = match op {
            ArithOp::Add => IntArith::Add,
            ArithOp::Sub => IntArith::Sub,
            ArithOp::Mul => IntArith::Mul,
            ArithOp::Rem => IntArith::Rem,
            ArithOp::Div => return Err("not a number expression: an integer quotient".into()),
            ArithOp::Pow => return Err("not a number expression: an integer power".into()),
        };
        let op = IntOp::Arith(op, right);
        Ok(Self::Ints(op, Buffers::two(batch_rows)))
    }

    /// A cast to `to`, of floats or else of integers.
    fn cast(to: CastTo, of_floats: bool, batch_rows: usize) -> WcolResult<Self> {
        let ints = |op| Self::Ints(op, Buffers::one(batch_rows));
        let floats = |op| Self::FloatsToInts(op, Buffers::one(batch_rows));
        let power = |digits: u8| {
            (10i64.checked_pow(digits.into()))
                .ok_or("not a number expression: a digit past 64 bits")
        };
        Ok(match (to, of_floats) {
            (CastTo::Float | CastTo::TryFloat, _) => {
                Self::Floats(FloatOp::Cast, Buffers::one(batch_rows))
            }
            (CastTo::Int32, true) => floats(FloatToInt::Cast(Fit::Int32)),
            (CastTo::Int64, true) => floats(FloatToInt::Cast(Fit::Int64)),
            (CastTo::TryInt32, true) => floats(FloatToInt::TryCast(Fit::Int32)),
            (CastTo::TryInt64, true) => floats(FloatToInt::TryCast(Fit::Int64)),
            (CastTo::Int32, false) => ints(IntOp::Cast(Fit::Int32)),
            (CastTo::Int64, false) => ints(IntOp::Cast(Fit::Int64)),
            (CastTo::TryInt32, false) => ints(IntOp::TryCast(Fit::Int32)),
            (CastTo::TryInt64, false) => ints(IntOp::TryCast(Fit::Int64)),
            (CastTo::Digits(digits), true) => floats(FloatToInt::Cast(Fit::Below(power(digits)?))),
            (CastTo::TryDigits(digits), true) => {
                floats(FloatToInt::TryCast(Fit::Below(power(digits)?)))
            }
            (CastTo::Digits(digits), false) => ints(IntOp::Cast(Fit::Below(power(digits)?))),
            (CastTo::TryDigits(digits), false) => ints(IntOp::TryCast(Fit::Below(power(digits)?))),
            (CastTo::Shortened(digits), false) => ints(IntOp::Shorten(power(digits)?)),
            (CastTo::Shortened(_), true) => {
                return Err("not a number expression: the digits of a float".into())
            }
        })
    }
}

/// `x` in units `power` times as large, half away from zero.
fn shortened(x: i64, power: i64) -> i64 {
    let (whole, rest) = (x / power, x % power);
    // Twice the rest of 10^18 passes no `i64`, and of 1 there is none.
    whole
        + if 2 * rest.abs() >= power {
            rest.signum()
        } else {
            0
        }
}

/// The rows of a batch to compute: all, or those that `words` keeps.
#[derive(Clone, Copy)]
struct Kept<'a> {
    words: Option<&'a [u32]>,
    /// `words`, where they keep so few that going from one to the next costs less than a loop over
    /// every row: of a batch whose joins drop most of it, each of its computed columns. Only on a
    /// native host, as each loop a second time is much of a Wasm module.
    few: Option<(&'a [u32], NativeHost)>,
}

/// A loop over every row computes this many in the time it takes to find the next kept one and
/// compute that.
const ROWS_FOR_EACH_KEPT: usize = 8;

impl<'a> Kept<'a> {
    fn of(words: Option<&'a [u32]>, rows: usize) -> Self {
        let is_few = |words: &&[u32]| count(words) as usize * ROWS_FOR_EACH_KEPT < rows;
        Self {
            words,
            few: words.filter(is_few).zip(NativeHost::HERE),
        }
    }

    fn holds(self, row: usize) -> bool {
        self.words.is_none_or(|words| is_set(words, row))
    }

    /// `compute` of each of `present`'s rows, or of the few kept, and then no other is present.
    fn each(self, present: &mut [u8], mut compute: impl FnMut(usize, &mut u8)) {
        match self.few {
            Some((words, _)) => {
                present.fill(0);
                for_each_set(words, |row| compute(row, &mut present[row]));
            }
            None => (0..present.len()).for_each(|row| compute(row, &mut present[row])),
        }
    }

    /// `value` of each of `read`, or of the few kept, into `buffer`.
    fn widen<R: Copy, W: Clone + Default>(
        self,
        read: &[R],
        buffer: &mut Vec<W>,
        value: impl Fn(R) -> W,
    ) {
        match self.few {
            Some((words, _)) => {
                buffer.resize(read.len(), W::default());
                for_each_set(words, |row| buffer[row] = value(read[row]));
            }
            None => {
                buffer.clear();
                buffer.extend(read.iter().map(|&one| value(one)));
            }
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
/// operands', into `present`. The first row `f` has none for that is present and `kept` is the
/// failure.
fn checked<T: Copy>(
    both: Both<'_, T>,
    out: &mut [i64],
    present: &mut [u8],
    kept: Kept<'_>,
    f: impl Fn(T, T) -> Option<i64>,
) -> Option<usize> {
    let rows = out.len();
    let (a, a_present, b, b_present) = first(both, rows);
    let mut failure = None;
    kept.each(&mut present[..rows], |row, present| {
        *present = a_present[row] & b_present[row];
        out[row] = f(a[row], b[row]).unwrap_or_else(|| {
            if *present != 0 && failure.is_none() && kept.holds(row) {
                failure = Some(row);
            }
            0
        });
    });
    failure
}

/// [`checked`] of one operand for a `TRY_CAST`: a row `f` has none for is NULL, and none fails.
fn tried<T: Copy>(
    values: &[T],
    valued: &[u8],
    out: &mut [i64],
    present: &mut [u8],
    f: impl Fn(T) -> Option<i64>,
) -> Option<usize> {
    let read = values.iter().zip(valued);
    for ((out, present), (&x, &valued)) in out.iter_mut().zip(present).zip(read) {
        let value = f(x);
        *out = value.unwrap_or(0);
        *present = valued & u8::from(value.is_some());
    }
    None
}

/// Each row's `f` of its operands into `out`, and its presence, both operands', into `present`.
fn float_rows(
    both: Both<'_, f64>,
    out: &mut [f64],
    present: &mut [u8],
    kept: Kept<'_>,
    f: impl Fn(f64, f64) -> f64,
) {
    let rows = out.len();
    let (a, a_present, b, b_present) = first(both, rows);
    kept.each(&mut present[..rows], |row, present| {
        out[row] = f(a[row], b[row]);
        *present = a_present[row] & b_present[row];
    });
}

/// Each row's `field` of its date or time, counting `per_day` a day, as DuckDB's `EXTRACT`
/// gives it: of a date's time, 0. Checked as [`checked`] is, though none fails.
fn date_part(
    one: Both<'_, i64>,
    out: &mut [i64],
    present: &mut [u8],
    kept: Kept<'_>,
    field: DateField,
    per_day: i64,
) -> Option<usize> {
    let per_second = per_day / 86_400;
    let (unit, of) = match field {
        DateField::Millisecond => {
            return checked(one, out, present, kept, |x, _| {
                Some(day_and_time(x, per_day).1 / 1_000_000 % 60_000)
            })
        }
        DateField::Hour => (3600, 24),
        DateField::Minute => (60, 60),
        DateField::Second => (1, 60),
        _ => return day_part(one, out, present, kept, field, per_day),
    };
    if per_second == 0 {
        return checked(one, out, present, kept, |_, _| Some(0));
    }
    let unit = unit * per_second;
    checked(one, out, present, kept, |x, _| {
        Some(x.rem_euclid(per_day) / unit % of)
    })
}

/// [`date_part`] of a `field` that its time does not change. Each has [`checked`]'s loop to
/// itself: asking on every row which of them it is costs a tenth of the conversion.
fn day_part(
    one: Both<'_, i64>,
    out: &mut [i64],
    present: &mut [u8],
    kept: Kept<'_>,
    field: DateField,
    per_day: i64,
) -> Option<usize> {
    let day = |x: i64| x.div_euclid(per_day);
    let civil = |x: i64| civil_from_days(day(x));
    match field {
        DateField::Year => checked(one, out, present, kept, |x, _| Some(civil(x).0)),
        DateField::Quarter => checked(one, out, present, kept, |x, _| Some(quarter(civil(x).1))),
        DateField::Month => checked(one, out, present, kept, |x, _| Some(civil(x).1)),
        DateField::MonthNumber => checked(one, out, present, kept, |x, _| {
            let (year, month, _) = civil(x);
            Some(year * 12 + month)
        }),
        DateField::QuarterNumber => checked(one, out, present, kept, |x, _| {
            let (year, month, _) = civil(x);
            // Toward zero, as DuckDB counts them: before year 1 a quarter's months are not alike.
            Some((year * 12 + month - 1) / 3)
        }),
        DateField::Week => checked(one, out, present, kept, |x, _| {
            Some((day_of_year(monday(day(x)) + 3) - 1) / 7 + 1)
        }),
        DateField::DayOfYear => checked(one, out, present, kept, |x, _| Some(day_of_year(day(x)))),
        DateField::DayOfWeek | DateField::IsoDayOfWeek => {
            // From a Sunday's 0, or from a Monday's 1.
            let (ahead, first) = if field == DateField::DayOfWeek {
                (1, 0)
            } else {
                (0, 1)
            };
            checked(one, out, present, kept, |x, _| {
                Some(days_since_monday(day(x) + ahead) + first)
            })
        }
        _ => checked(one, out, present, kept, |x, _| Some(civil(x).2)),
    }
}

/// The quarter that `month` of a year is in, both counted from 1.
fn quarter(month: i64) -> i64 {
    (month - 1) / 3 + 1
}

/// Each row's date or time, counting `ticks`, down to the start of its `field`, as DuckDB's
/// `DATE_TRUNC` gives it: a TIMESTAMP in the same unit, or of a date in seconds.
fn date_trunc(
    one: Both<'_, i64>,
    out: &mut [i64],
    present: &mut [u8],
    kept: Kept<'_>,
    field: DateField,
    ticks: Ticks,
) -> Option<usize> {
    let per_day = ticks.per_day();
    let per_second = per_day / 86_400;
    let scale = if per_day == 1 { 86_400 } else { 1 };
    let step = match field {
        DateField::Hour => 3600 * per_second,
        DateField::Minute => 60 * per_second,
        DateField::Second => per_second,
        // Coarser ticks have none within one.
        DateField::Millisecond => (per_second / 1000).max(1),
        _ => {
            return finite(one, out, present, kept, [ticks, MICROS], |x| {
                first_day(field, x.div_euclid(per_day))
                    .checked_mul(per_day)?
                    .checked_mul(scale)
            })
        }
    };
    let start = |x: i64| x.div_euclid(step).checked_mul(step);
    match ticks {
        // A date's time fields leave the date as it is.
        Ticks::Days => finite(one, out, present, kept, [ticks, MICROS], |x| {
            x.checked_mul(scale)
        }),
        // An integer may be seconds, and is then no TIMESTAMP that could be infinite.
        Ticks::Of(TimeUnit::Seconds) => checked(one, out, present, kept, |x, _| start(x)),
        Ticks::Of(_) => finite(one, out, present, kept, [ticks, MICROS], start),
    }
}

/// A TIMESTAMP's ticks, all of which have the same infinities.
const MICROS: Ticks = Ticks::Of(TimeUnit::Micros);

/// [`checked`] of `f` of each finite date or time, counting `from`; an infinite one is that of
/// `to`. Which rows are infinite is tested only in a batch that holds one.
fn finite(
    one: Both<'_, i64>,
    out: &mut [i64],
    present: &mut [u8],
    kept: Kept<'_>,
    [from, to]: [Ticks; 2],
    f: impl Fn(i64) -> Option<i64>,
) -> Option<usize> {
    match holds_infinite(from, &one.0[..out.len()]) {
        false => checked(one, out, present, kept, |x, _| f(x)),
        true => checked(one, out, present, kept, |x, _| match from.is_infinite(x) {
            true => Some(x.signum() * to.infinity()),
            false => f(x),
        }),
    }
}

/// The rows of an infinite one of `values`, counting `ticks`, made NULL.
fn null_infinite(present: &mut [u8], values: &[i64], ticks: Ticks) {
    (present.iter_mut().zip(values)).for_each(|(n, &x)| *n &= u8::from(!ticks.is_infinite(x)));
}

/// Whether one of `values`, counting `ticks`, is infinite: every one is tested, into a number as
/// wide as it is, which a loop does several at a time.
fn holds_infinite(ticks: Ticks, values: &[i64]) -> bool {
    let infinity = ticks.infinity();
    let is_one = |value: i64| i64::from(value == infinity) | i64::from(value == -infinity);
    (values.iter()).fold(0, |any, &value| any | is_one(value)) != 0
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
        DateField::Quarter | DateField::QuarterNumber => Some(whole_months(from, to) / 3),
        DateField::Month | DateField::MonthNumber => Some(whole_months(from, to)),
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
        DateField::Quarter | DateField::QuarterNumber => 3,
        DateField::Month | DateField::MonthNumber => 1,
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

/// `column`'s first `rows` integers as `i64`s, its presence, and its width: borrowed where its
/// view holds `i64`s, else widened into `buffer`.
fn ints<'a>(
    column: WcolColumn<'a>,
    rows: usize,
    kept: Kept<'_>,
    buffer: &'a mut Vec<i64>,
) -> Option<(&'a [i64], &'a [u8], Width)> {
    let (present, width) = match column {
        WcolColumn::I64 {
            values: IntValues::I64(values),
            present,
            ..
        } => return Some((&values[..rows], &present[..rows], INT64)),
        WcolColumn::I64 {
            values: IntValues::I32(values),
            present,
            ..
        } => {
            kept.widen(&values[..rows], buffer, i64::from);
            (present, INT32)
        }
        WcolColumn::DictId {
            ids,
            present,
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
            let entry = |id: u32| entries.int(id as usize).unwrap_or(0);
            kept.widen(&ids[..rows], buffer, entry);
            (present, width)
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::F64 { .. }
        | WcolColumn::Utf8 { .. } => return None,
    };
    Some((buffer, &present[..rows], width))
}

/// `column`'s first `rows` numbers as `f64`s, and its presence: borrowed where its view holds
/// `f64`s, else widened into `buffer`.
fn floats<'a>(
    column: WcolColumn<'a>,
    rows: usize,
    kept: Kept<'_>,
    buffer: &'a mut Vec<f64>,
) -> Option<(&'a [f64], &'a [u8])> {
    let present = match column {
        WcolColumn::F64 {
            values: FloatValues::F64(values),
            present,
            ..
        } => return Some((&values[..rows], &present[..rows])),
        WcolColumn::F64 {
            values, present, ..
        } => {
            buffer.clear();
            buffer.extend(values.iter().take(rows));
            present
        }
        WcolColumn::I64 {
            values: IntValues::Bools(_),
            ..
        }
        | WcolColumn::Utf8 { .. } => return None,
        WcolColumn::I64 {
            values, present, ..
        } => {
            buffer.clear();
            buffer.extend(values.iter().take(rows).map(|x| x as f64));
            present
        }
        WcolColumn::DictId {
            ids,
            present,
            dictionary,
            ..
        } => {
            let entries = dictionary.as_entries();
            let number =
                |id: usize| (entries.float(id)).or_else(|| entries.int(id).map(|x| x as f64));
            if entries.kind() == EntryKind::Bytes || matches!(entries, Entries::Bools(_)) {
                return None;
            }
            // A NULL row's id may be any the scanner left.
            let entry = |id: u32| number(id as usize).unwrap_or(0.0);
            kept.widen(&ids[..rows], buffer, entry);
            present
        }
    };
    Some((buffer, &present[..rows]))
}

#[cfg(test)]
mod tests;
