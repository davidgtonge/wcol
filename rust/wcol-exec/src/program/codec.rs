//! Binary codecs for predicates, aggregates, sort keys and a partials' schema inputs, and the
//! byte helpers they share.
//!
//! Logical-plan framing stays in the planner. Fragment codecs call these functions so a
//! predicate has one encoding.

use super::stream_program::{encode_catalog, PlanCursor};
use super::types::{
    AggExpr, AggKind, Frame, Pick, SortKey, SortTarget, Spread, Window, WindowFunction,
};
use wcol_aggregate::CountBound;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_predicate::{CmpOp, Literal, Predicate};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogicalWireError {
    BadVersion,
    TrailingBytes,
    UnexpectedEnd,
    UnknownTag,
    /// ORs nested deeper than a program's may be.
    TooDeep,
}

/// How deep a program's ORs may nest: an OR in a branch of one in a branch of another, and so
/// on. The parser nests an expression's parentheses at most 64 deep, and an OR needs one more
/// pair of them for each OR it is in; this bounds the stack a damaged program takes to read.
const MAX_OR_DEPTH: usize = 128;

pub fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// A `u32` count, then that many items. Every item is at least one byte, so a count beyond
/// the input is corrupt: it is rejected before anything is allocated for it.
pub fn read_list<T>(
    cur: &mut &[u8],
    mut item: impl FnMut(&mut &[u8]) -> Result<T, LogicalWireError>,
) -> Result<Vec<T>, LogicalWireError> {
    let count = read_u32(cur)? as usize;
    if count > cur.len() {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    exact(count, || item(cur))
}

/// `count` items in a list of exactly that capacity, so a decoded program holds what its
/// lengths say ([`crate::tasks::scan::program::ScanProgram::heap_bytes`]). The caller has
/// checked `count` against the bytes left.
pub fn exact<T, E>(count: usize, mut item: impl FnMut() -> Result<T, E>) -> Result<Vec<T>, E> {
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(item()?);
    }
    Ok(items)
}

pub fn read_u8(cur: &mut &[u8]) -> Result<u8, LogicalWireError> {
    let (&byte, rest) = cur.split_first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = rest;
    Ok(byte)
}

pub fn read_u32(cur: &mut &[u8]) -> Result<u32, LogicalWireError> {
    if cur.len() < 4 {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    let value = u32::from_le_bytes(cur[..4].try_into().unwrap());
    *cur = &cur[4..];
    Ok(value)
}

pub fn read_u64(cur: &mut &[u8]) -> Result<u64, LogicalWireError> {
    if cur.len() < 8 {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    let value = u64::from_le_bytes(cur[..8].try_into().unwrap());
    *cur = &cur[8..];
    Ok(value)
}

/// LEB128: small values (ids, counts, lengths) take one or two bytes.
pub fn push_var(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

pub fn read_var(cur: &mut &[u8]) -> Result<u64, LogicalWireError> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = cur.split_first().ok_or(LogicalWireError::UnexpectedEnd)?;
        *cur = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
    }
    Err(LogicalWireError::UnknownTag)
}

pub fn read_var_u32(cur: &mut &[u8]) -> Result<u32, LogicalWireError> {
    u32::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnknownTag)
}

/// A varint count, then that many items.
pub fn read_var_list<T>(
    cur: &mut &[u8],
    mut item: impl FnMut(&mut &[u8]) -> Result<T, LogicalWireError>,
) -> Result<Vec<T>, LogicalWireError> {
    let count = usize::try_from(read_var(cur)?).map_err(|_| LogicalWireError::UnexpectedEnd)?;
    // Every item is at least one byte, so a count beyond the input is corrupt.
    if count > cur.len() {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    exact(count, || item(cur))
}

/// Signed values as varints: small magnitudes either side of zero stay short.
pub fn push_var_signed(out: &mut Vec<u8>, value: i64) {
    push_var(out, ((value << 1) ^ (value >> 63)) as u64);
}

pub fn read_var_signed(cur: &mut &[u8]) -> Result<i64, LogicalWireError> {
    let raw = read_var(cur)?;
    Ok((raw >> 1) as i64 ^ -((raw & 1) as i64))
}

pub fn push_str(out: &mut Vec<u8>, text: &str) {
    push_u32(out, text.len() as u32);
    out.extend_from_slice(text.as_bytes());
}

pub fn read_str(cur: &mut &[u8]) -> Result<String, LogicalWireError> {
    let len = read_u32(cur)? as usize;
    if cur.len() < len {
        return Err(LogicalWireError::UnexpectedEnd);
    }
    let text = std::str::from_utf8(&cur[..len])
        .map_err(|_| LogicalWireError::UnexpectedEnd)?
        .to_string();
    *cur = &cur[len..];
    Ok(text)
}

pub fn encode_literal(literal: &Literal, out: &mut Vec<u8>) {
    match literal {
        Literal::Int(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Float(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        Literal::Text(v) => {
            out.push(3);
            push_str(out, v);
        }
    }
}

pub fn decode_literal(cur: &mut &[u8]) -> Result<Literal, LogicalWireError> {
    let tag = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = &cur[1..];
    Ok(match tag {
        1 => {
            if cur.len() < 8 {
                return Err(LogicalWireError::UnexpectedEnd);
            }
            let value = i64::from_le_bytes(cur[..8].try_into().unwrap());
            *cur = &cur[8..];
            Literal::Int(value)
        }
        2 => {
            if cur.len() < 8 {
                return Err(LogicalWireError::UnexpectedEnd);
            }
            let value = u64::from_le_bytes(cur[..8].try_into().unwrap());
            *cur = &cur[8..];
            Literal::Float(value)
        }
        3 => Literal::Text(read_str(cur)?),
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

pub fn encode_cmp(op: CmpOp, out: &mut Vec<u8>) {
    out.push(match op {
        CmpOp::Eq => 1,
        CmpOp::NotEq => 2,
        CmpOp::Lt => 3,
        CmpOp::LtEq => 4,
        CmpOp::Gt => 5,
        CmpOp::GtEq => 6,
    });
}

pub fn decode_cmp(cur: &mut &[u8]) -> Result<CmpOp, LogicalWireError> {
    let tag = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = &cur[1..];
    Ok(match tag {
        1 => CmpOp::Eq,
        2 => CmpOp::NotEq,
        3 => CmpOp::Lt,
        4 => CmpOp::LtEq,
        5 => CmpOp::Gt,
        6 => CmpOp::GtEq,
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

pub fn encode_predicate(predicate: &Predicate, out: &mut Vec<u8>) {
    match predicate {
        Predicate::Compare { column, op, value } => {
            out.push(1);
            push_u32(out, *column);
            encode_cmp(*op, out);
            encode_literal(value, out);
        }
        Predicate::Like {
            column,
            pattern,
            negated,
        }
        | Predicate::Regex {
            column,
            pattern,
            negated,
        } => {
            out.push(match predicate {
                Predicate::Like { .. } => 4,
                _ => 8,
            });
            push_u32(out, *column);
            push_str(out, pattern);
            out.push(u8::from(*negated));
        }
        Predicate::In {
            column,
            values,
            negated,
        } => {
            out.push(5);
            push_u32(out, *column);
            out.push(u8::from(*negated));
            push_u32(out, values.len() as u32);
            for value in values {
                encode_literal(value, out);
            }
        }
        Predicate::IsNull { column, negated } => {
            out.push(6);
            push_u32(out, *column);
            out.push(u8::from(*negated));
        }
        Predicate::Or(branches) => {
            out.push(7);
            push_u32(out, branches.len() as u32);
            for branch in branches {
                push_u32(out, branch.len() as u32);
                for predicate in branch {
                    encode_predicate(predicate, out);
                }
            }
        }
    }
}

pub fn decode_predicate(cur: &mut &[u8]) -> Result<Predicate, LogicalWireError> {
    decode_nested(cur, MAX_OR_DEPTH)
}

/// A predicate whose ORs nest at most `depth` deep.
fn decode_nested(cur: &mut &[u8], depth: usize) -> Result<Predicate, LogicalWireError> {
    let tag = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = &cur[1..];
    Ok(match tag {
        1 => Predicate::Compare {
            column: read_u32(cur)?,
            op: decode_cmp(cur)?,
            value: decode_literal(cur)?,
        },
        // LIKE, and a regular expression: a column, a pattern and whether it is negated.
        4 | 8 => {
            let column = read_u32(cur)?;
            let pattern = read_str(cur)?;
            let negated = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
            *cur = &cur[1..];
            match tag {
                4 => Predicate::Like {
                    column,
                    pattern,
                    negated,
                },
                _ => Predicate::Regex {
                    column,
                    pattern,
                    negated,
                },
            }
        }
        5 => {
            let column = read_u32(cur)?;
            let negated = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
            *cur = &cur[1..];
            let values = read_list(cur, decode_literal)?;
            Predicate::In {
                column,
                values,
                negated,
            }
        }
        6 => {
            let column = read_u32(cur)?;
            let negated = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
            *cur = &cur[1..];
            Predicate::IsNull { column, negated }
        }
        7 => {
            let depth = depth.checked_sub(1).ok_or(LogicalWireError::TooDeep)?;
            let branch = |cur: &mut &[u8]| read_list(cur, |cur| decode_nested(cur, depth));
            Predicate::Or(read_list(cur, branch)?)
        }
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

pub fn encode_agg_kind(kind: AggKind, out: &mut Vec<u8>) {
    out.push(match kind {
        AggKind::CountStar => 1,
        AggKind::Count => 2,
        AggKind::Sum => 3,
        AggKind::Avg => 4,
        AggKind::Min => 5,
        AggKind::Max => 6,
        AggKind::CountDistinct => 7,
        AggKind::ApproxDistinct => 8,
        AggKind::Spread(Spread::VarPop) => 9,
        AggKind::Spread(Spread::VarSamp) => 10,
        AggKind::Spread(Spread::StddevPop) => 11,
        AggKind::Spread(Spread::StddevSamp) => 12,
    });
}

pub fn decode_agg_kind(cur: &mut &[u8]) -> Result<AggKind, LogicalWireError> {
    let tag = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = &cur[1..];
    Ok(match tag {
        1 => AggKind::CountStar,
        2 => AggKind::Count,
        3 => AggKind::Sum,
        4 => AggKind::Avg,
        5 => AggKind::Min,
        6 => AggKind::Max,
        7 => AggKind::CountDistinct,
        8 => AggKind::ApproxDistinct,
        9 => AggKind::Spread(Spread::VarPop),
        10 => AggKind::Spread(Spread::VarSamp),
        11 => AggKind::Spread(Spread::StddevPop),
        12 => AggKind::Spread(Spread::StddevSamp),
        _ => return Err(LogicalWireError::UnknownTag),
    })
}

pub fn encode_agg(agg: &AggExpr, out: &mut Vec<u8>) {
    encode_agg_kind(agg.kind, out);
    out.push(agg.column.is_some() as u8);
    if let Some(column) = agg.column {
        push_u32(out, column);
    }
    out.push(agg.offset as u8);
}

pub fn decode_agg(cur: &mut &[u8]) -> Result<AggExpr, LogicalWireError> {
    let kind = decode_agg_kind(cur)?;
    let has_column = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
    *cur = &cur[1..];
    let column = if has_column {
        Some(read_u32(cur)?)
    } else {
        None
    };
    let offset = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? as i8;
    *cur = &cur[1..];
    Ok(AggExpr {
        kind,
        column,
        offset,
    })
}

pub fn encode_sort_key(key: &SortKey, out: &mut Vec<u8>) {
    match key.target {
        SortTarget::Column(column) => {
            out.push(1);
            push_u32(out, column);
        }
        SortTarget::Aggregate(index) => {
            out.push(2);
            push_u32(out, index);
        }
    }
    out.push(u8::from(key.descending));
    out.push(u8::from(key.nulls_first));
}

pub fn decode_sort_key(cur: &mut &[u8]) -> Result<SortKey, LogicalWireError> {
    let tag = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)?;
    *cur = &cur[1..];
    let target = match tag {
        1 => SortTarget::Column(read_u32(cur)?),
        2 => SortTarget::Aggregate(read_u32(cur)?),
        _ => return Err(LogicalWireError::UnknownTag),
    };
    let descending = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
    *cur = &cur[1..];
    let nulls_first = *cur.first().ok_or(LogicalWireError::UnexpectedEnd)? != 0;
    *cur = &cur[1..];
    Ok(SortKey {
        target,
        descending,
        nulls_first,
    })
}

pub fn encode_window(window: &Window, out: &mut Vec<u8>) {
    push_u32(out, window.column);
    match window.function {
        WindowFunction::RowNumber => out.push(1),
        WindowFunction::Rank => out.push(2),
        WindowFunction::DenseRank => out.push(3),
        WindowFunction::Aggregate {
            kind,
            column,
            frame,
        } => {
            out.push(4);
            encode_agg_kind(kind, out);
            out.push(u8::from(column.is_some()));
            push_u32(out, column.unwrap_or(0));
            encode_frame(frame, out);
        }
        WindowFunction::Shift {
            column,
            by,
            default,
        } => {
            out.push(5);
            push_u32(out, column);
            push_u64(out, by as u64);
            out.push(u8::from(default.is_some()));
            push_u32(out, default.unwrap_or(0));
        }
        WindowFunction::Pick { column, row, frame } => {
            out.push(6);
            push_u32(out, column);
            out.push(match row {
                Pick::First => 1,
                Pick::Last => 2,
                Pick::Least => 3,
                Pick::Greatest => 4,
            });
            encode_frame(frame, out);
        }
    }
    push_u32(out, window.partition.len() as u32);
    for column in &window.partition {
        push_u32(out, *column);
    }
    push_u32(out, window.order.len() as u32);
    for key in &window.order {
        encode_sort_key(key, out);
    }
    out.push(u8::from(window.at_most.is_some()));
    push_u64(out, window.at_most.unwrap_or(0));
}

fn encode_frame(frame: Frame, out: &mut Vec<u8>) {
    match frame {
        Frame::Peers => out.push(2),
        Frame::Rows { start, end } => {
            out.push(4);
            for bound in [start, end] {
                out.push(u8::from(bound.is_some()));
                push_u64(out, bound.unwrap_or(0) as u64);
            }
        }
    }
}

fn decode_frame(cur: &mut &[u8]) -> Result<Frame, LogicalWireError> {
    match read_u8(cur)? {
        2 => Ok(Frame::Peers),
        4 => {
            let mut bound = || -> Result<_, LogicalWireError> {
                let bounded = read_u8(cur)? != 0;
                Ok(Some(read_u64(cur)? as i64).filter(|_| bounded))
            };
            Ok(Frame::Rows {
                start: bound()?,
                end: bound()?,
            })
        }
        _ => Err(LogicalWireError::UnknownTag),
    }
}

pub fn decode_window(cur: &mut &[u8]) -> Result<Window, LogicalWireError> {
    let column = read_u32(cur)?;
    let function = match read_u8(cur)? {
        1 => WindowFunction::RowNumber,
        2 => WindowFunction::Rank,
        3 => WindowFunction::DenseRank,
        4 => {
            let kind = decode_agg_kind(cur)?;
            let present = read_u8(cur)? != 0;
            let column = read_u32(cur)?;
            WindowFunction::Aggregate {
                kind,
                column: present.then_some(column),
                frame: decode_frame(cur)?,
            }
        }
        5 => WindowFunction::Shift {
            column: read_u32(cur)?,
            by: read_u64(cur)? as i64,
            default: {
                let present = read_u8(cur)? != 0;
                Some(read_u32(cur)?).filter(|_| present)
            },
        },
        6 => WindowFunction::Pick {
            column: read_u32(cur)?,
            row: match read_u8(cur)? {
                1 => Pick::First,
                2 => Pick::Last,
                3 => Pick::Least,
                4 => Pick::Greatest,
                _ => return Err(LogicalWireError::UnknownTag),
            },
            frame: decode_frame(cur)?,
        },
        _ => return Err(LogicalWireError::UnknownTag),
    };
    Ok(Window {
        column,
        function,
        partition: read_list(cur, read_u32)?,
        order: read_list(cur, decode_sort_key)?,
        at_most: {
            let limited = read_u8(cur)? != 0;
            Some(read_u64(cur)?).filter(|_| limited)
        },
    })
}

pub fn encode_literal_list(values: &[Literal], out: &mut Vec<u8>) {
    push_u32(out, values.len() as u32);
    for value in values {
        encode_literal(value, out);
    }
}

pub fn decode_literal_list(cur: &mut &[u8]) -> Result<Vec<Literal>, LogicalWireError> {
    read_list(cur, decode_literal)
}

#[cfg(test)]
mod varint_tests {
    use super::*;

    #[test]
    fn varints_round_trip_at_the_edges() {
        let mut out = Vec::new();
        let unsigned = [
            0,
            1,
            127,
            128,
            16_383,
            16_384,
            u64::from(u32::MAX),
            u64::MAX,
        ];
        let signed = [0, -1, 1, -64, 64, i64::MIN, i64::MAX];
        unsigned.iter().for_each(|v| push_var(&mut out, *v));
        signed.iter().for_each(|v| push_var_signed(&mut out, *v));
        let mut cur = out.as_slice();
        assert!(unsigned.iter().all(|v| read_var(&mut cur) == Ok(*v)));
        assert!(signed.iter().all(|v| read_var_signed(&mut cur) == Ok(*v)));
        assert!(cur.is_empty());
        assert_eq!(
            read_var(&mut [0x80u8].as_slice()),
            Err(LogicalWireError::UnexpectedEnd)
        );
    }
}

#[cfg(test)]
mod predicate_tests {
    use super::*;

    /// ORs nest in a program as deep as its reader takes them, and no deeper.
    #[test]
    fn ors_round_trip_as_deep_as_a_program_may_nest_them() {
        let null = |column| Predicate::IsNull {
            column,
            negated: false,
        };
        let nested = |depth| {
            (0..depth).fold(null(0), |inner, _| {
                Predicate::Or(vec![vec![inner, null(1)], vec![null(2)]])
            })
        };
        let read = |depth| {
            let mut wire = Vec::new();
            encode_predicate(&nested(depth), &mut wire);
            let mut cur = wire.as_slice();
            decode_predicate(&mut cur).map(|predicate| (predicate, cur.len()))
        };
        for depth in [1, MAX_OR_DEPTH] {
            assert_eq!(read(depth), Ok((nested(depth), 0)));
        }
        assert_eq!(read(MAX_OR_DEPTH + 1), Err(LogicalWireError::TooDeep));
    }

    /// A regular expression and LIKE share a layout under their own tags, each read back as
    /// itself.
    #[test]
    fn a_regex_and_a_like_round_trip_as_themselves() {
        let like = |negated| Predicate::Like {
            column: 3,
            pattern: "%é%".into(),
            negated,
        };
        let regex = |negated| Predicate::Regex {
            column: 3,
            pattern: "(?i)^(?:é+)$".into(),
            negated,
        };
        for predicate in [like(false), like(true), regex(false), regex(true)] {
            let mut wire = Vec::new();
            encode_predicate(&predicate, &mut wire);
            let mut cur = wire.as_slice();
            assert_eq!(decode_predicate(&mut cur), Ok(predicate));
            assert!(cur.is_empty());
        }
    }
}

#[cfg(test)]
mod list_tests {
    use super::*;

    #[test]
    fn a_list_count_beyond_the_input_is_rejected_before_allocating() {
        let mut wire = u32::MAX.to_le_bytes().to_vec();
        wire.extend_from_slice(&[0; 8]);
        assert_eq!(
            read_list(&mut &wire[..], read_u32),
            Err(LogicalWireError::UnexpectedEnd)
        );
        assert!(PlanCursor::new(&wire).list(PlanCursor::u32).is_err());
        assert!(PlanCursor::new(&wire).catalog().is_err());
    }

    #[test]
    fn a_list_reads_its_items() {
        let mut wire = Vec::new();
        push_u32(&mut wire, 2);
        push_u32(&mut wire, 7);
        push_u32(&mut wire, 9);
        assert_eq!(read_list(&mut &wire[..], read_u32), Ok(vec![7, 9]));
    }
}

/// What a partials' schema is derived from: the catalog, the group by and the aggregates. Hash
/// reducer programs and the programs carry them the same way.
pub fn encode_schema_inputs(
    out: &mut Vec<u8>,
    catalog: &[CatalogColumn],
    group_by: &[u32],
    aggregates: &[AggExpr],
) {
    encode_catalog(out, catalog);
    push_u32(out, group_by.len() as u32);
    for column in group_by {
        push_u32(out, *column);
    }
    let mut encoded_aggs = Vec::new();
    push_u32(&mut encoded_aggs, aggregates.len() as u32);
    for agg in aggregates {
        encode_agg(agg, &mut encoded_aggs);
    }
    push_u32(out, encoded_aggs.len() as u32);
    out.extend_from_slice(&encoded_aggs);
}

/// The schema inputs [`encode_schema_inputs`] wrote.
pub fn decode_schema_inputs(
    cur: &mut PlanCursor<'_>,
) -> WcolResult<(Vec<CatalogColumn>, Vec<u32>, Vec<AggExpr>)> {
    let catalog = cur.catalog()?;
    let group_by = cur.list(PlanCursor::u32)?;
    let agg_bytes = cur.u32()? as usize;
    let mut agg_cur = cur.bytes(agg_bytes)?;
    let aggregates = read_list(&mut agg_cur, decode_agg)
        .map_err(|err| WcolError::from(format!("aggregate: {err:?}")))?;
    if !agg_cur.is_empty() {
        return Err(WcolError::from("trailing bytes in aggregates"));
    }
    Ok((catalog, group_by, aggregates))
}

/// A HAVING's count bound, or none: a reducer's and a merging finaliser's.
pub fn encode_count_bound(out: &mut Vec<u8>, having: Option<CountBound>) {
    match having {
        None => out.push(0),
        Some(CountBound {
            aggregate,
            min,
            max,
        }) => {
            out.push(1);
            push_u32(out, aggregate as u32);
            push_u64(out, min);
            push_u64(out, max);
        }
    }
}

/// The count bound [`encode_count_bound`] wrote.
pub fn decode_count_bound(cur: &mut PlanCursor<'_>) -> WcolResult<Option<CountBound>> {
    Ok(match cur.u8()? {
        0 => None,
        1 => Some(CountBound {
            aggregate: cur.u32()? as usize,
            min: cur.u64()?,
            max: cur.u64()?,
        }),
        tag => return Err(WcolError::from(format!("count bound tag {tag}"))),
    })
}
