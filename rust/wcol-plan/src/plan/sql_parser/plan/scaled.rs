//! Arithmetic of DECIMALs by their digits, as DuckDB computes them. A DECIMAL is held as an
//! integer counting units of 10^-scale: two are added, compared or divided for a remainder in the
//! smaller of their units, and multiplied as they are, their scales added. An integer is one of
//! scale 0, and a literal written with a point one of its own digits. Divided, or beside a
//! DOUBLE, a DECIMAL is the double nearest it. A row's result past 64 bits, or a group's past
//! 128, fails the query.

use super::aggregate::group_operand;
use super::day::{takes_dates, DAYS};
use super::exact::{self, exact_number, Exact};
use super::{Columns, Numbers, OutputSource, PlanError, TYPED};
use crate::plan::logical::{Aggregate, Having};
use crate::plan::sql_parser::{BinOp, Expr, Number};
use wcol_data::catalog::ColumnKind;
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, Type, Value};
use wcol_exec::program::result_columns::Print;
use wcol_exec::program::types::{AggExpr, AggKind, AggValue, Apply, GroupValue, Operand, ValueOp};
use wcol_predicate::CmpOp;

pub(super) const PAST: PlanError =
    PlanError::Unsupported("a DECIMAL of more than 18 digits after its point, or past 64 bits");

/// Why a DECIMAL is not rounded: no kernel rounds an integer by its digits.
pub(super) const ROUNDED: &str =
    "ROUND of a DECIMAL to fewer places than it has: write ROUND(CAST(x AS DOUBLE), 1)";

/// The most digits after its point a DECIMAL of 64 bits has.
pub(super) const MAX_SCALE: u8 = 18;

/// 10^`scale`.
pub(super) fn units(scale: u8) -> Result<i64, PlanError> {
    10i64.checked_pow(scale.into()).ok_or(PAST)
}

/// `expr` as DuckDB reads a number the query writes beside a DECIMAL, its units and their scale:
/// an integer or a number with a point, or arithmetic of them; not one with an exponent, a
/// DOUBLE. What a subquery gave is held as it was computed.
pub(in crate::plan::sql_parser) fn literal(expr: &Expr<'_>) -> Option<(i64, u8)> {
    is_written(expr).then(|| digits(expr)).flatten()
}

/// The units of number `expr` and their scale, a double's as few as tell it from the next.
pub(in crate::plan::sql_parser) fn digits(expr: &Expr<'_>) -> Option<(i64, u8)> {
    let exact = exact_number(expr)?;
    let scale = u8::try_from(exact.frac).ok().filter(|&s| s <= MAX_SCALE)?;
    Some((i64::try_from(exact.digits).ok()?, scale))
}

/// Whether `expr` is a number the query writes, or arithmetic of them that keeps their digits: a
/// quotient is a DOUBLE.
pub(super) fn is_written(expr: &Expr<'_>) -> bool {
    match expr {
        Expr::Int(_) => true,
        Expr::Number(number) => matches!(number, Number::Written(_)) && !number.is_double(),
        Expr::Binary {
            op: BinOp::Add | BinOp::Sub | BinOp::Neg | BinOp::Mul,
            left,
            right,
        } => is_written(left) && is_written(right),
        _ => false,
    }
}

/// The units of `expr` and how they are held, where it is a subquery's DECIMAL, or a number past 64
/// bits: a double would not tell it from a group's value beside it.
pub(super) fn exact_constant(expr: &Expr<'_>) -> Option<(i128, Held)> {
    let Exact { digits, frac } = exact::decimal(expr)?;
    let scale = u8::try_from(frac)
        .ok()
        .filter(|&scale| scale <= MAX_SCALE)?;
    let past = i64::try_from(digits).is_err();
    let subquerys = matches!(expr, Expr::Number(Number::Scaled { .. }));
    let held = match scale {
        0 if past => Held::Int,
        _ => Held::Decimal(scale),
    };
    (past || subquerys).then_some((digits, held))
}

/// The scale of a result of `op` on DECIMALs of `scales`, and the scale each is brought to first.
pub(in crate::plan::sql_parser) fn result_scale(
    multiplies: bool,
    [left, right]: [u8; 2],
) -> Result<(u8, [u8; 2]), PlanError> {
    let (scale, operands) = match multiplies {
        true => (left + right, [left, right]),
        false => (left.max(right), [left.max(right); 2]),
    };
    (scale <= MAX_SCALE)
        .then_some((scale, operands))
        .ok_or(PAST)
}

/// Columns, and the scale of each where one is a DECIMAL.
type Scaled<Ids, Scales> = (Ids, Option<Scales>);

impl Columns<'_, '_> {
    /// The scale of column `id` if it is a DECIMAL.
    pub(super) fn scale(&self, id: u32) -> Option<u8> {
        match self.print(id) {
            Print::Decimal { scale } => Some(scale),
            _ => None,
        }
    }

    /// The column of a number that arithmetic reads: an integer, a float or a DECIMAL.
    pub(super) fn operand(&mut self, expr: &Expr<'_>) -> Result<u32, PlanError> {
        let id = self.resolve_as(expr, ColumnKind::Number)?;
        self.as_operand(id)
    }

    /// Column `id`, if it is a number arithmetic reads or a DECIMAL held by its digits.
    pub(super) fn as_operand(&self, id: u32) -> Result<u32, PlanError> {
        match (self.kind(id), self.scale(id)) {
            (Some(ColumnKind::Number), Some(_)) => Ok(id),
            _ => self.as_number(id),
        }
    }

    /// `left op right`, of numbers, or the days from one DATE to another, or a DATE and so many days.
    pub(super) fn arithmetic(
        &mut self,
        op: ArithOp,
        left: &Expr<'_>,
        right: &Expr<'_>,
    ) -> Result<u32, PlanError> {
        let days = takes_dates(op, left, right);
        let operand = |cols: &mut Self, expr: &Expr<'_>| {
            let id = cols.resolve_as(expr, ColumnKind::Number)?;
            match days && cols.print(id) == Print::Date {
                true => Ok(id),
                false => cols.as_operand(id),
            }
        };
        let ([left, right], scales) = self.pair(left, right, operand)?;
        if let Some(moved) = self.of_dates(op, left, right)? {
            return Ok(moved);
        }
        let Some(scales) = scales else {
            let float = [left, right]
                .iter()
                .any(|&id| self.ty(id) == Some(Type::Float));
            // DuckDB's `/` gives a float, of integers too.
            let of = match op == ArithOp::Div || float {
                true => Type::Float,
                false => Type::Int,
            };
            return self.add(ColumnExpr::Arith {
                op,
                left,
                right,
                of,
            });
        };
        let [a, b] = scales;
        if let (false, Some(a), Some(b)) = (op == ArithOp::Div, a, b) {
            let (scale, [to_a, to_b]) = result_scale(op == ArithOp::Mul, [a, b])?;
            let left = self.rescaled(left, a, to_a)?;
            let right = self.rescaled(right, b, to_b)?;
            return self.integers(op, left, right, scale);
        }
        let (left, right) = (self.float(left, a)?, self.float(right, b)?);
        self.add(ColumnExpr::Arith {
            op,
            left,
            right,
            of: Type::Float,
        })
    }

    /// The columns of `left` and `right`, each resolved by `resolve`, and their scales where
    /// either is a DECIMAL: `None` of a float. A literal beside a DECIMAL is its digits.
    fn pair(
        &mut self,
        left: &Expr<'_>,
        right: &Expr<'_>,
        resolve: impl Fn(&mut Self, &Expr<'_>) -> Result<u32, PlanError>,
    ) -> Result<Scaled<[u32; 2], [Option<u8>; 2]>, PlanError> {
        let (ids, scales) =
            self.beside(&[left, right], &mut |cols, _, expr| resolve(cols, expr))?;
        let scales = scales.map(|scales| [scales[0], scales[1]]);
        Ok(([ids[0], ids[1]], scales))
    }

    /// [`Self::pair`] of any number of values, each resolved with which it is of them.
    pub(super) fn beside(
        &mut self,
        exprs: &[&Expr<'_>],
        resolve: &mut dyn FnMut(&mut Self, usize, &Expr<'_>) -> Result<u32, PlanError>,
    ) -> Result<Scaled<Vec<u32>, Vec<Option<u8>>>, PlanError> {
        // A literal is a column of what it is beside, so it is resolved last.
        let late = |expr: &Expr<'_>| literal(expr).is_some() || matches!(expr, Expr::Str(_));
        let mut ids = Vec::with_capacity(exprs.len());
        for (nth, expr) in exprs.iter().enumerate() {
            ids.push(match (late(expr), expr) {
                (true, _) => None,
                // A subquery's SUM past 64 bits: the double nearest it.
                (false, Expr::Number(number @ Number::Scaled { .. }))
                    if number.scaled().is_none() =>
                {
                    let value = number.double().ok_or(PAST)?;
                    Some(self.add(ColumnExpr::Constant(Value::Float(value.to_bits())))?)
                }
                (false, _) => Some(resolve(self, nth, expr)?),
            });
        }
        let of_value =
            |(expr, id): (&&Expr<'_>, &Option<u32>)| id.filter(|_| expr.written_null().is_none());
        if let Some(value) = exprs.iter().zip(&ids).find_map(of_value) {
            let beside = self.null_type(value);
            for (expr, id) in exprs.iter().zip(&mut ids) {
                if expr.written_null().is_some_and(|of| !of.widens(beside)) {
                    *id = Some(self.null_like(value)?);
                }
            }
        }
        let decimal = ids.iter().flatten().any(|&id| self.scale(id).is_some());
        let time = ids.iter().flatten().find_map(|&id| self.time_type(id));
        let (mut columns, mut scales) = (Vec::new(), Vec::new());
        for (nth, (expr, id)) in exprs.iter().zip(ids).enumerate() {
            let (id, scale) = match (id, literal(expr)) {
                (None, Some((value, scale))) if decimal => (
                    self.add(ColumnExpr::Constant(Value::Int(value)))?,
                    Some(scale),
                ),
                (id, _) => {
                    let id = match (id, time, expr) {
                        (Some(id), ..) => id,
                        // DuckDB casts a text the query writes to the DATE or TIMESTAMP beside it.
                        (None, Some(to), Expr::Str(_)) => {
                            resolve(self, nth, &Expr::cast((*expr).clone(), to))?
                        }
                        (None, ..) => resolve(self, nth, expr)?,
                    };
                    let integer = (self.ty(id) == Some(Type::Int)).then_some(0);
                    (id, self.scale(id).or(integer))
                }
            };
            columns.push(id);
            scales.push(scale);
        }
        Ok((columns, decimal.then_some(scales)))
    }

    /// `left op right` of integers in units of 10^-`scale`, computed in 64 bits.
    pub(super) fn integers(
        &mut self,
        op: ArithOp,
        left: u32,
        right: u32,
        scale: u8,
    ) -> Result<u32, PlanError> {
        // Two of 32 bits are computed in 32, but a DECIMAL's digits do not end there.
        let left = match self.narrow(left) && self.narrow(right) {
            true => self.add(ColumnExpr::Cast {
                column: left,
                to: CastTo::Int64,
            })?,
            false => left,
        };
        let expr = ColumnExpr::Arith {
            op,
            left,
            right,
            of: Type::Int,
        };
        self.add_printed(expr, Some(Print::Decimal { scale }))
    }

    /// Whether the scan computes column `id` in 32 bits: a table's INT32, or a constant it holds.
    pub(super) fn narrow(&self, id: u32) -> bool {
        match self.table.get(id as usize) {
            Some(column) => column.numbers == Some(Numbers::Int32),
            None => self
                .constant(id)
                .is_some_and(|value| i32::try_from(value).is_ok()),
        }
    }

    /// The integer column `id` is on every row, if it is a constant.
    pub(super) fn constant(&self, id: u32) -> Option<i64> {
        match self.expr(id)? {
            ColumnExpr::Constant(Value::Int(value)) => Some(*value),
            _ => None,
        }
    }

    /// Integers in units of 10^-`from` in units of 10^-`to`, no larger.
    pub(super) fn rescaled(&mut self, id: u32, from: u8, to: u8) -> Result<u32, PlanError> {
        if from == to {
            return Ok(id);
        }
        let by = units(to - from)?;
        if let Some(value) = self.constant(id) {
            let value = value.checked_mul(by).ok_or(PAST)?;
            return self.add(ColumnExpr::Constant(Value::Int(value)));
        }
        let by = self.add(ColumnExpr::Constant(Value::Int(by)))?;
        self.integers(ArithOp::Mul, id, by, to)
    }

    /// Number `id` as a double, `scale` of its digits after the point where it is held by them.
    pub(super) fn float(&mut self, id: u32, scale: Option<u8>) -> Result<u32, PlanError> {
        let units = match scale {
            None | Some(0) => return self.as_type(id, Type::Float),
            Some(scale) => units(scale)?,
        };
        match self.constant(id) {
            Some(digits) => {
                let value = digits as f64 / units as f64;
                self.add(ColumnExpr::Constant(Value::Float(value.to_bits())))
            }
            None => {
                let right = self.add(ColumnExpr::Constant(Value::Int(units)))?;
                self.add(ColumnExpr::Arith {
                    op: ArithOp::Div,
                    left: id,
                    right,
                    of: Type::Float,
                })
            }
        }
    }

    /// The text column of `left` and `right`'s pairs, each a number as a double.
    pub(super) fn floats(&mut self, left: &Expr<'_>, right: &Expr<'_>) -> Result<u32, PlanError> {
        let mut parts = Vec::with_capacity(2);
        for side in [left, right] {
            let id = self.operand(side)?;
            parts.push(self.float(id, self.scale(id))?);
        }
        self.add(ColumnExpr::Concat { parts })
    }

    /// `exprs` as columns of one type, as DuckDB casts a `CASE`'s values, and that type: DECIMALs
    /// among them in the smallest of their units, or floats beside one.
    pub(super) fn alike(
        &mut self,
        exprs: &[&Expr<'_>],
        resolve: &mut dyn FnMut(&mut Self, usize, &Expr<'_>) -> Result<u32, PlanError>,
    ) -> Result<(Vec<u32>, Type), PlanError> {
        let (mut ids, scales) = self.beside(exprs, resolve)?;
        let Some(scales) = scales else {
            self.in_one_unit(&mut ids)?;
            self.beside_truths(&mut ids)?;
            let of = self.common_type(&ids)?;
            for id in &mut ids {
                *id = self.as_type(*id, of)?;
            }
            return Ok((ids, of));
        };
        let floats = (ids.iter().zip(&scales))
            .any(|(&id, scale)| scale.is_none() && self.ty(id) == Some(Type::Float));
        let typed = (ids.iter().zip(&scales))
            .any(|(&id, scale)| scale.is_none() && self.ty(id) != Some(Type::Float));
        if typed {
            return Err(PlanError::Unsupported(TYPED));
        }
        let to = scales.iter().flatten().copied().max().unwrap_or(0);
        for (id, scale) in ids.iter_mut().zip(scales) {
            *id = match (floats, scale) {
                (false, Some(scale)) => self.printed(*id, scale, to)?,
                (_, scale) => self.float(*id, scale)?,
            };
        }
        Ok((ids, if floats { Type::Float } else { Type::Int }))
    }

    /// [`Self::rescaled`], a column that prints as the DECIMAL it is.
    pub(super) fn printed(&mut self, id: u32, from: u8, to: u8) -> Result<u32, PlanError> {
        let id = self.rescaled(id, from, to)?;
        let print = Some(Print::Decimal { scale: to });
        match (self.scale(id), self.constant(id)) {
            (Some(_), _) => Ok(id),
            (None, Some(value)) => self.add_printed(ColumnExpr::Constant(Value::Int(value)), print),
            (None, None) => {
                let cast = ColumnExpr::Cast {
                    column: id,
                    to: CastTo::Int64,
                };
                self.add_printed(cast, print)
            }
        }
    }
}

/// The result column that `operand` is, a key or an aggregate.
fn source(operand: Operand) -> Option<OutputSource> {
    match operand {
        Operand::Key(at) => Some(OutputSource::Key(at)),
        Operand::Aggregate(at) => Some(OutputSource::Aggregate(at)),
        Operand::Computed(_) | Operand::Int(_) | Operand::Float(_) => None,
    }
}

/// How a group's number is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Held {
    /// An integer in units of 10^-scale.
    Decimal(u8),
    Int,
    Float,
    /// 1 or 0, which counts as that number beside another.
    Truth,
    /// A DATE, in days since 1970-01-01.
    Date,
}

impl Held {
    /// What `op` gives of two numbers held so, neither a DECIMAL.
    fn result(op: ValueOp, [left, right]: [Self; 2]) -> Self {
        match op {
            ValueOp::Compare(_) | ValueOp::And | ValueOp::Or => Self::Truth,
            _ if op.floats(left == Self::Float, right == Self::Float) => Self::Float,
            _ if left == Self::Truth => Self::Int,
            _ => left,
        }
    }
}

/// An aggregate query's keys, aggregates and values as they join it.
#[derive(Clone)]
pub(super) struct Groups {
    pub agg: Aggregate,
    /// How each of `agg.computed` is held.
    held: Vec<Held>,
}

impl Groups {
    pub fn new() -> Self {
        Self {
            agg: Aggregate {
                group_by: Vec::new(),
                aggregates: Vec::new(),
                computed: Vec::new(),
                having: Having::Every,
            },
            held: Vec::new(),
        }
    }

    /// `value`, held as `held`, added if new.
    pub fn add(&mut self, value: GroupValue, held: Held) -> Operand {
        let mut have = self.agg.computed.iter().zip(&self.held);
        let found = have.position(|have| have == (&value, &held));
        let at = found.unwrap_or_else(|| {
            self.agg.computed.push(value);
            self.held.push(held);
            self.held.len() - 1
        });
        Operand::Computed(at as u32)
    }

    pub fn apply(&mut self, op: ValueOp, left: Operand, right: Operand, held: Held) -> Operand {
        self.add(GroupValue::Apply(Apply { op, left, right }), held)
    }

    /// The column that result column `source` is, or that a SUM, MIN or MAX aggregates.
    pub fn column(&self, source: OutputSource) -> Option<u32> {
        match source {
            OutputSource::Column(id) => Some(id),
            OutputSource::Key(at) => self.agg.group_by.get(at as usize).copied(),
            OutputSource::Aggregate(at) => match self.agg.aggregates.get(at as usize)?.value() {
                AggValue::OfColumn(id) => Some(id),
                AggValue::Count | AggValue::Float => None,
            },
        }
    }

    /// How result column `source` prints: as its [`Self::column`], or the DECIMAL computed; any
    /// other value, or a count, plain.
    pub fn print(&self, source: OutputSource, cols: &Columns<'_, '_>) -> Print {
        let computed = match source {
            OutputSource::Aggregate(at) => (at as usize)
                .checked_sub(self.agg.aggregates.len())
                .and_then(|at| self.held.get(at)),
            _ => None,
        };
        match computed {
            Some(&Held::Decimal(scale)) => Print::Decimal { scale },
            Some(Held::Truth) => Print::Boolean,
            Some(Held::Date) => Print::Date,
            _ => match (self.column(source)).map_or(Print::Plain, |id| cols.print(id)) {
                Print::Boolean if self.adds(source) => Print::Plain,
                print => print,
            },
        }
    }

    /// Whether result column `source` is a sum, or a value and a number.
    fn adds(&self, source: OutputSource) -> bool {
        let aggregate = match source {
            OutputSource::Aggregate(at) => self.agg.aggregates.get(at as usize),
            OutputSource::Key(_) | OutputSource::Column(_) => None,
        };
        match aggregate {
            Some(AggExpr::Of { kind, offset, .. }) => *kind == AggKind::Sum || *offset != 0,
            _ => false,
        }
    }

    /// The integer `value`, a number `held` so: past 64 bits, computed of two within them, as 128
    /// hold it.
    pub fn constant(&mut self, value: i128, held: Held) -> Operand {
        const HIGH: i64 = 1 << 62;
        if let Ok(value) = i64::try_from(value) {
            return self.add(GroupValue::Constant(value), held);
        }
        let high = self.constant(value.div_euclid(HIGH.into()), Held::Int);
        let high = self.apply(ValueOp::Mul, high, Operand::Int(HIGH), Held::Int);
        let low = self.constant(value.rem_euclid(HIGH.into()), Held::Int);
        self.apply(ValueOp::Add, high, low, held)
    }

    /// How `operand` is held. A date's or time's integer is not the value it prints, and a text
    /// is no number: either is refused.
    pub fn held(&self, operand: Operand, cols: &Columns<'_, '_>) -> Result<Held, PlanError> {
        let column = |id: Option<u32>| {
            // A key is one of the keys.
            let id = id.ok_or(PlanError::Bug("a group's operand has no column"))?;
            match (cols.kind(id), cols.print(id), cols.ty(id)) {
                (_, Print::Decimal { scale }, _) => Ok(Held::Decimal(scale)),
                (Some(ColumnKind::Text), Print::Plain, _) => Err(PlanError::Unsupported(
                    "text in an expression over aggregates, but under TRY_CAST",
                )),
                (_, Print::Plain, Some(Type::Float)) => Ok(Held::Float),
                (_, Print::Plain | Print::Boolean, _) => Ok(Held::Int),
                _ => Err(PlanError::Unsupported(TYPED)),
            }
        };
        match operand {
            Operand::Int(_) => Ok(Held::Int),
            Operand::Float(_) => Ok(Held::Float),
            Operand::Key(at) => column(self.agg.group_by.get(at as usize).copied()),
            Operand::Computed(at) => match self.held[at as usize] {
                Held::Date => Err(PlanError::Unsupported(TYPED)),
                held => Ok(held),
            },
            Operand::Aggregate(at) => match self.agg.aggregates[at as usize].value() {
                AggValue::OfColumn(id) => column(Some(id)),
                AggValue::Float => Ok(Held::Float),
                AggValue::Count => Ok(Held::Int),
            },
        }
    }

    /// Whether `operand` is a DATE: a key, the MIN, MAX or ANY_VALUE of a column, or so many days
    /// from one.
    fn is_date(&self, operand: Operand, cols: &Columns<'_, '_>) -> bool {
        match operand {
            Operand::Computed(at) => self.held[at as usize] == Held::Date,
            operand => source(operand).is_some_and(|of| self.print(of, cols) == Print::Date),
        }
    }

    /// Whether DuckDB has `operand` as an INTEGER or a narrower type: a whole number, a key, or the
    /// MIN, MAX or ANY_VALUE of a column.
    fn is_integer(&self, operand: Operand, cols: &Columns<'_, '_>) -> bool {
        match operand {
            Operand::Int(value) => i32::try_from(value).is_ok(),
            operand => source(operand)
                .filter(|&of| !self.adds(of))
                .and_then(|of| self.column(of))
                .is_some_and(|id| cols.is_integer(id)),
        }
    }

    /// DATE `date` and so many `days`, `back` or on.
    fn add_days(
        &mut self,
        date: Operand,
        days: Operand,
        back: bool,
        cols: &Columns<'_, '_>,
    ) -> Result<Operand, PlanError> {
        if !self.is_integer(days, cols) {
            return Err(PlanError::Unsupported(DAYS));
        }
        let days = match (back, days) {
            (false, days) => days,
            (true, Operand::Int(days)) => Operand::Int(-days),
            (true, days) => self.apply(ValueOp::Sub, Operand::Int(0), days, Held::Int),
        };
        Ok(self.apply(ValueOp::AddDays, date, days, Held::Date))
    }

    /// `left op right`, each a group's number, or one or two of its DATEs.
    pub fn compute(
        &mut self,
        op: ValueOp,
        left: &Expr<'_>,
        right: &Expr<'_>,
        cols: &mut Columns<'_, '_>,
    ) -> Result<Operand, PlanError> {
        let operands = [
            group_operand(left, cols, self)?,
            group_operand(right, cols, self)?,
        ];
        // A group holds a DATE as its number of days.
        let [first, second] = operands;
        match (op, operands.map(|operand| self.is_date(operand, cols))) {
            (ValueOp::Sub, [true, true]) => return Ok(self.apply(op, first, second, Held::Int)),
            (ValueOp::Add | ValueOp::Sub, [true, false]) => {
                return self.add_days(first, second, op == ValueOp::Sub, cols)
            }
            (ValueOp::Add, [false, true]) => return self.add_days(second, first, false, cols),
            _ => {}
        }
        if let Some(value) = self.beside_decimal(op, operands[0], right, cols)? {
            return Ok(value);
        }
        if let ValueOp::Compare(op) = op {
            let mirrored = ValueOp::Compare(op.mirror());
            if let Some(value) = self.beside_decimal(mirrored, operands[1], left, cols)? {
                return Ok(value);
            }
        }
        self.combine(op, operands, [literal(left), literal(right)], cols)
    }

    /// `left op right` of a whole number and a DECIMAL the query writes, by whole numbers alone, as
    /// a double holds not all of either. `None` of any other two, of an `op` that does not compare
    /// them, or of a DECIMAL past 64 bits.
    fn beside_decimal(
        &mut self,
        op: ValueOp,
        left: Operand,
        right: &Expr<'_>,
        cols: &Columns<'_, '_>,
    ) -> Result<Option<Operand>, PlanError> {
        let Some(value) = exact::decimal(right).map(|decimal| decimal.at(0)) else {
            return Ok(None);
        };
        let (Held::Int, Ok(floor)) = (self.held(left, cols)?, i64::try_from(value.floor)) else {
            return Ok(None);
        };
        let floor = Operand::Int(floor);
        let (op, right) = match op {
            ValueOp::Compare(_) | ValueOp::NullIf if value.exact => (op, floor),
            // A DECIMAL between two whole numbers is equal to none.
            ValueOp::NullIf => return Ok(Some(left)),
            ValueOp::Compare(CmpOp::Lt | CmpOp::LtEq) => (ValueOp::Compare(CmpOp::LtEq), floor),
            ValueOp::Compare(CmpOp::Gt | CmpOp::GtEq) => (ValueOp::Compare(CmpOp::Gt), floor),
            // No, or yes, of each number, and NULL of NULL.
            ValueOp::Compare(CmpOp::Eq) => (ValueOp::Compare(CmpOp::NotEq), left),
            ValueOp::Compare(CmpOp::NotEq) => (ValueOp::Compare(CmpOp::Eq), left),
            _ => return Ok(None),
        };
        Ok(Some(self.apply(
            op,
            left,
            right,
            Held::result(op, [Held::Int; 2]),
        )))
    }

    /// `op` of `operands`, those a query writes as numbers `literals`.
    pub fn combine(
        &mut self,
        op: ValueOp,
        [mut left, mut right]: [Operand; 2],
        literals: [Option<(i64, u8)>; 2],
        cols: &Columns<'_, '_>,
    ) -> Result<Operand, PlanError> {
        let mut both = [self.held(left, cols)?, self.held(right, cols)?];
        if !both.iter().any(|held| matches!(held, Held::Decimal(_))) {
            return Ok(self.apply(op, left, right, Held::result(op, both)));
        }
        for (at, operand) in [&mut left, &mut right].into_iter().enumerate() {
            if let Some((value, scale)) = literals[at] {
                (*operand, both[at]) = (Operand::Int(value), Held::Decimal(scale));
            }
        }
        let scale = |held| match held {
            Held::Decimal(scale) => Some(scale),
            Held::Int | Held::Truth => Some(0),
            Held::Float | Held::Date => None,
        };
        let (false, [Some(a), Some(b)]) = (op == ValueOp::Div, both.map(scale)) else {
            let first = self.float(left, both[0])?;
            let right = self.float(right, both[1])?;
            let result = self.apply(op, first, right, Held::result(op, [Held::Float; 2]));
            let (ValueOp::NullIf, Held::Decimal(_)) = (op, both[0]) else {
                return Ok(result);
            };
            // The DECIMAL by its digits, times 1, or NULL where the double beside it is equal.
            let same = ValueOp::Compare(CmpOp::Eq);
            let kept = self.apply(same, result, result, Held::Int);
            return Ok(self.apply(ValueOp::Mul, left, kept, both[0]));
        };
        let (scale, [to_a, to_b]) = result_scale(op == ValueOp::Mul, [a, b])?;
        let left = self.rescaled(left, a, to_a)?;
        let right = self.rescaled(right, b, to_b)?;
        let held = Held::result(op, [Held::Decimal(scale); 2]);
        Ok(self.apply(op, left, right, held))
    }

    fn rescaled(&mut self, operand: Operand, from: u8, to: u8) -> Result<Operand, PlanError> {
        if from == to {
            return Ok(operand);
        }
        let by = units(to - from)?;
        Ok(match operand {
            Operand::Int(value) => match value.checked_mul(by) {
                Some(value) => Operand::Int(value),
                None => self.constant(i128::from(value) * i128::from(by), Held::Decimal(to)),
            },
            operand => self.apply(ValueOp::Mul, operand, Operand::Int(by), Held::Decimal(to)),
        })
    }

    /// `operand` as a double, or as the integer it is, which is one beside a double.
    pub fn float(&mut self, operand: Operand, held: Held) -> Result<Operand, PlanError> {
        Ok(match held {
            Held::Decimal(scale) => {
                let by = Operand::Int(units(scale)?);
                self.apply(ValueOp::Div, operand, by, Held::Float)
            }
            Held::Int | Held::Float | Held::Truth | Held::Date => operand,
        })
    }

    /// `operand` cast to a DOUBLE.
    pub fn cast_float(
        &mut self,
        operand: Operand,
        cols: &Columns<'_, '_>,
    ) -> Result<Operand, PlanError> {
        match self.held(operand, cols)? {
            held @ Held::Decimal(_) => self.float(operand, held),
            // A number times 1.0 is the float it casts to.
            Held::Int | Held::Float | Held::Truth | Held::Date => {
                let one = Operand::Float(1f64.to_bits());
                Ok(self.apply(ValueOp::Mul, operand, one, Held::Float))
            }
        }
    }

    /// `operand` rounded to `places` after its point: a DECIMAL of no more is itself.
    pub fn round(
        &mut self,
        operand: Operand,
        places: i32,
        cols: &Columns<'_, '_>,
    ) -> Result<Operand, PlanError> {
        match self.held(operand, cols)? {
            Held::Decimal(scale) if i32::from(scale) <= places => Ok(operand),
            Held::Decimal(_) => Err(PlanError::Unsupported(ROUNDED)),
            held => {
                let places = Operand::Int(places.into());
                Ok(self.apply(ValueOp::Round, operand, places, held))
            }
        }
    }
}

#[cfg(test)]
mod tests;
