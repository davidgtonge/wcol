//! A group's key parts, aggregate states and computed values onto the final values' columns.

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::arena::Kind;
use wcol_aggregate::schema::{AggKind, Part};
use wcol_aggregate::{sketch, text};

use super::ValuesError;
use crate::kernels::sort::{
    plain_col, push_bytes, push_resolved_null, ColData, PlainCol, Resolved,
};
use crate::program::types::{AddMultiple, Apply, GroupValue, Num, Operand, ValueOp};

/// The value `computed` of the row just pushed onto `states`, the aggregates' columns, onto
/// `column`: NULL where its base is.
pub(super) fn push_computed(
    column: &mut PlainCol,
    computed: AddMultiple,
    states: &[PlainCol],
) -> Result<(), ValuesError> {
    use wcol_aggregate::agg::AggError;
    let (base, times) = (
        &states[computed.base as usize],
        &states[computed.times as usize],
    );
    let (ColData::Wide(values), ColData::Wide(sums), ColData::I64(counts)) =
        (&mut column.data, &base.data, &times.data)
    else {
        return Err(ValuesError::Batch("a computed value's types".into()));
    };
    let (Some(&sum), Some(&count), Some(&present)) =
        (sums.last(), counts.last(), base.present.last())
    else {
        return Err(ValuesError::Batch("a computed value of no row".into()));
    };
    let value = match present {
        0 => 0,
        _ => i128::from(computed.factor)
            .checked_mul(i128::from(count))
            .and_then(|multiple| sum.checked_add(multiple))
            .ok_or(ValuesError::Aggregate(AggError::Overflow))?,
    };
    values.push(value);
    column.present.push(present);
    Ok(())
}

/// The key `key`'s value of the row just pushed plus `delta` onto `column`: NULL where the
/// key is.
pub(super) fn push_key_plus(
    column: &mut PlainCol,
    key: &PlainCol,
    delta: i64,
) -> Result<(), ValuesError> {
    let (ColData::I64(values), ColData::I64(keys)) = (&mut column.data, &key.data) else {
        return Err(ValuesError::Batch("a computed key's types".into()));
    };
    let (Some(&value), Some(&present)) = (keys.last(), key.present.last()) else {
        return Err(ValuesError::Batch("a computed key of no row".into()));
    };
    let sum = match present {
        0 => 0,
        _ => value.checked_add(delta).ok_or(ValuesError::Aggregate(
            wcol_aggregate::agg::AggError::Overflow,
        ))?,
    };
    values.push(sum);
    column.present.push(present);
    Ok(())
}

/// The column a computed `value` is, after columns of `kinds`: keys at `..parts`, then
/// `aggregates` aggregates, then the values computed before it. `None` where it reads a column
/// it cannot: past them, of text, or not the integers a sum or key adds to.
pub(super) fn value_kind(
    value: GroupValue,
    kinds: &[(Resolved, bool)],
    parts: usize,
    aggregates: usize,
) -> Option<(Resolved, bool)> {
    let (keys, rest) = kinds.split_at(parts);
    let (aggregates, values) = rest.split_at(aggregates.min(rest.len()));
    let kind = |kinds: &[(Resolved, bool)], at: u32| kinds.get(at as usize).map(|kind| kind.0);
    let number = |operand| {
        match operand {
            Operand::Key(at) => kind(keys, at),
            Operand::Aggregate(at) => kind(aggregates, at),
            Operand::Computed(at) => kind(values, at),
            Operand::Int(_) => Some(Resolved::I64),
            Operand::Float(_) => Some(Resolved::F64),
        }
        .filter(|kind| *kind != Resolved::Bytes)
    };
    let (wide, int) = (Some(Resolved::Wide), Some(Resolved::I64));
    match value {
        GroupValue::AddMultiple(m) => (kind(aggregates, m.base) == wide
            && kind(aggregates, m.times) == int)
            .then_some((Resolved::Wide, false)),
        GroupValue::KeyPlus { key, .. } => {
            (kind(keys, key) == int).then_some((Resolved::I64, true))
        }
        GroupValue::Constant(_) => Some((Resolved::I64, true)),
        GroupValue::Apply(Apply { op, left, right }) => {
            // An integer's ROUND is itself, which to places before its point it is not.
            let before_point = op == ValueOp::Round && matches!(right, Operand::Int(..0));
            let (left, right) = (number(left)?, number(right)?);
            if before_point && left != Resolved::F64 {
                return None;
            }
            let kind = match op {
                ValueOp::Compare(_) | ValueOp::And | ValueOp::Or => Resolved::I64,
                _ if op.floats(left == Resolved::F64, right == Resolved::F64) => Resolved::F64,
                _ => Resolved::Wide,
            };
            Some((kind, false))
        }
    }
}

/// The value of the row just pushed onto `column`, `None` where it is NULL or text.
pub(super) fn last_number(column: &PlainCol) -> Option<Num> {
    if *column.present.last()? == 0 {
        return None;
    }
    match &column.data {
        ColData::I64(values) => values.last().map(|&value| Num::Int(value.into())),
        ColData::Wide(values) => values.last().map(|&value| Num::Int(value)),
        ColData::F64(values) => values.last().map(|&value| Num::Float(value)),
        ColData::Bytes { .. } | ColData::Picked { .. } => None,
    }
}

/// A computed `value` onto `column`, of the type [`value_kind`] gave it.
pub(super) fn push_number(column: &mut PlainCol, value: Option<Num>) -> Result<(), ValuesError> {
    let Some(value) = value else {
        push_resolved_null(column);
        return Ok(());
    };
    match (&mut column.data, value) {
        (ColData::Wide(values), Num::Int(value)) => values.push(value),
        (ColData::I64(values), Num::Int(value @ (0 | 1))) => values.push(value as i64),
        (ColData::F64(values), Num::Float(value)) => values.push(value),
        // A COALESCE of an integer before a float.
        (ColData::F64(values), Num::Int(value)) => values.push(value as f64),
        _ => return Err(ValuesError::Batch("a computed value's types".into())),
    }
    column.present.push(1);
    Ok(())
}

pub(super) fn push_constant(column: &mut PlainCol, value: i64) -> Result<(), ValuesError> {
    let ColData::I64(values) = &mut column.data else {
        return Err(ValuesError::Batch("a constant key's type".into()));
    };
    values.push(value);
    column.present.push(1);
    Ok(())
}

pub(super) fn empty(kinds: &[(Resolved, bool)]) -> Vec<PlainCol> {
    kinds
        .iter()
        .enumerate()
        .map(|(id, &(kind, _))| plain_col(id as u32, kind))
        .collect()
}

/// A key part onto its column, of the part's type (the schema's).
pub(super) fn push_part(column: &mut PlainCol, part: Part<'_>) -> Result<(), ValuesError> {
    match (part, &mut column.data) {
        (Part::Null, _) => push_resolved_null(column),
        (Part::Bytes(bytes), ColData::Bytes { .. }) => {
            push_bytes(column, bytes, 1).map_err(ValuesError::Batch)?
        }
        (Part::Int(value), ColData::I64(values)) => {
            values.push(value);
            column.present.push(1);
        }
        (Part::Float(value), ColData::F64(values)) => {
            values.push(value);
            column.present.push(1);
        }
        _ => {
            return Err(ValuesError::Batch(
                "a key part is not its schema's type".into(),
            ))
        }
    }
    Ok(())
}

/// An aggregate's SQL value onto its column: its state in `words`, a held state's bytes (a
/// sketch, a text value) in `sketches`.
pub(super) fn push_state(
    column: &mut PlainCol,
    g: Agg,
    kind: AggKind,
    words: &[u64],
    sketches: &[u8],
) -> Result<(), ValuesError> {
    let state = agg::read(g, words);
    let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
    // The rows its value is over, and whether it is divided by them.
    let (over, divided) = match kind {
        AggKind::CountStar
        | AggKind::Count
        | AggKind::CountDistinct
        | AggKind::ApproxDistinct
        | AggKind::Sum
        | AggKind::Min
        | AggKind::Max => (count, false),
        AggKind::Avg | AggKind::VarPop => (count, true),
        AggKind::VarSamp => (count.saturating_sub(1), true),
    };
    let present = u8::from(over > 0);
    match &mut column.data {
        ColData::I64(values) => {
            values.push(match (g, count) {
                (_, 0) => 0,
                (Agg::Sketch, _) => sketch::estimate(agg::held_in(
                    wcol_aggregate::arena::Kind::Sketch,
                    words,
                    sketches,
                ))
                .round() as i64,
                (_, count) => count as i64,
            });
            column.present.push(1);
        }
        ColData::Wide(values) => {
            values.push(match state {
                State::Int { count: 1.., value } => value,
                _ => 0,
            });
            column.present.push(present);
        }
        ColData::F64(values) => {
            let value = match state {
                State::Int { value, .. } => value as f64,
                State::Float { value, .. } => value,
                State::Count(_) => 0.0,
            };
            values.push(match (over, divided) {
                (0, _) => 0.0,
                (_, true) => value / over as f64,
                (_, false) => value,
            });
            column.present.push(present);
        }
        ColData::Bytes { .. } => {
            let value = match g {
                Agg::MinText | Agg::MaxText => {
                    text::value(agg::held_in(Kind::Text, words, sketches))
                }
                _ => return Err(ValuesError::Batch("an aggregate's column is text".into())),
            };
            push_bytes(column, value, present).map_err(ValuesError::Batch)?;
        }
        ColData::Picked { .. } => {
            return Err(ValuesError::Batch(
                "an aggregate of another column's texts".into(),
            ))
        }
    }
    Ok(())
}
