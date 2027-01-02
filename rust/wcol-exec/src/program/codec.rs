//! Binary codecs for predicates, aggregates, sort keys and a partials' schema inputs, and the
//! byte helpers they share.
//!
//! Logical-plan framing stays in the planner. Fragment codecs call these functions so a
//! predicate has one encoding.

use std::num::NonZeroU64;

use super::cursor::Cursor;
use super::error::{unknown, Malformed};
use super::stream_program::{decode_catalog, encode_catalog};
use super::tagged;
use super::types::{
    AggExpr, AggKind, Frame, KeyOrder, Pick, Rank, SortKey, SortTarget, Window, WindowAggregate,
    WindowFunction,
};
use wcol_aggregate::Bound;
use wcol_data::catalog::CatalogColumn;
use wcol_predicate::{Bits, CmpOp, Literal, Predicate};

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

/// The next `N` bytes of `cur`, which moves past them; `None`, and `cur` as it was, if it holds
/// fewer.
pub fn take<const N: usize>(cur: &mut &[u8]) -> Option<[u8; N]> {
    let (bytes, rest) = cur.split_first_chunk()?;
    *cur = rest;
    Some(*bytes)
}

/// LEB128: small values (ids, counts, lengths) take one or two bytes.
pub fn push_var(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Signed values as varints: small magnitudes either side of zero stay short.
pub fn push_var_signed(out: &mut Vec<u8>, value: i64) {
    push_var(out, ((value << 1) ^ (value >> 63)) as u64);
}

/// A `u32` length, then `bytes`: what [`Cursor::bytes`] reads.
pub fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    push_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

pub fn push_str(out: &mut Vec<u8>, text: &str) {
    push_bytes(out, text.as_bytes());
}

/// A flag, then `value` as `push` writes it if there is one: what [`Cursor::option`] reads.
pub fn push_option<T>(out: &mut Vec<u8>, value: Option<T>, push: impl FnOnce(&mut Vec<u8>, T)) {
    out.push(u8::from(value.is_some()));
    if let Some(value) = value {
        push(out, value);
    }
}

/// A `u32` count, then `items` as `encode` writes each: what [`Cursor::list`] reads.
pub fn push_list<T>(out: &mut Vec<u8>, items: &[T], mut encode: impl FnMut(&T, &mut Vec<u8>)) {
    push_u32(out, items.len() as u32);
    items.iter().for_each(|item| encode(item, out));
}

pub fn push_u32_list(out: &mut Vec<u8>, values: &[u32]) {
    push_list(out, values, |&value, out| push_u32(out, value));
}

/// A varint count, then `items` as `encode` writes each: what [`Cursor::var_list`] reads.
pub fn push_var_list<T>(out: &mut Vec<u8>, items: &[T], mut encode: impl FnMut(&T, &mut Vec<u8>)) {
    push_var(out, items.len() as u64);
    items.iter().for_each(|item| encode(item, out));
}

pub fn push_var_ids(out: &mut Vec<u8>, ids: &[u32]) {
    push_var_list(out, ids, |&id, out| push_var(out, u64::from(id)));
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
        Literal::Ints(Bits { least, words }) => {
            out.push(4);
            out.extend_from_slice(&least.to_le_bytes());
            push_var(out, words.len() as u64);
            out.extend(words.iter().flat_map(|word| word.to_le_bytes()));
        }
    }
}

pub fn decode_literal(cur: &mut Cursor<'_>) -> Result<Literal, Malformed> {
    Ok(match cur.u8()? {
        1 => Literal::Int(cur.i64()?),
        2 => Literal::Float(cur.u64()?),
        3 => Literal::Text(cur.text()?),
        4 => Literal::Ints(Bits {
            least: cur.i64()?,
            words: cur.var_shared(Cursor::u64)?,
        }),
        tag => return unknown("literal", tag),
    })
}

tagged!(pub push_cmp, read_cmp: CmpOp, "comparison" {
    1 => CmpOp::Eq,
    2 => CmpOp::NotEq,
    3 => CmpOp::Lt,
    4 => CmpOp::LtEq,
    5 => CmpOp::Gt,
    6 => CmpOp::GtEq,
});

pub fn encode_predicate(predicate: &Predicate, out: &mut Vec<u8>) {
    match predicate {
        Predicate::Compare { column, op, value } => {
            out.push(1);
            push_u32(out, *column);
            push_cmp(out, *op);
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
            encode_literal_list(values, out);
        }
        Predicate::IsNull { column, negated } => {
            out.push(6);
            push_u32(out, *column);
            out.push(u8::from(*negated));
        }
        Predicate::Or(branches) => {
            out.push(7);
            push_list(out, branches, |branch, out| {
                push_list(out, branch, encode_predicate);
            });
        }
    }
}

pub fn decode_predicate(cur: &mut Cursor<'_>) -> Result<Predicate, Malformed> {
    decode_nested(cur, MAX_OR_DEPTH)
}

/// A predicate whose ORs nest at most `depth` deep.
fn decode_nested(cur: &mut Cursor<'_>, depth: usize) -> Result<Predicate, Malformed> {
    let tag = cur.u8()?;
    Ok(match tag {
        1 => Predicate::Compare {
            column: cur.u32()?,
            op: read_cmp(cur)?,
            value: decode_literal(cur)?,
        },
        // LIKE, and a regular expression: a column, a pattern and whether it is negated.
        4 | 8 => {
            let column = cur.u32()?;
            let pattern = cur.text()?;
            let negated = cur.flag("negation's flag")?;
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
            let column = cur.u32()?;
            let negated = cur.flag("negation's flag")?;
            let values = cur.list(decode_literal)?;
            Predicate::In {
                column,
                values,
                negated,
            }
        }
        6 => {
            let column = cur.u32()?;
            let negated = cur.flag("negation's flag")?;
            Predicate::IsNull { column, negated }
        }
        7 => {
            let depth = depth.checked_sub(1).ok_or(Malformed::TooDeep)?;
            let branch = |cur: &mut Cursor<'_>| cur.list(|cur| decode_nested(cur, depth));
            Predicate::Or(cur.list(branch)?)
        }
        tag => return unknown("predicate", tag),
    })
}

// The kind of an aggregate, or `COUNT(*)`, which is of no column.
tagged!(push_agg_kind, read_agg_kind: Option<AggKind>, "aggregate" {
    1 => None,
    2 => Some(AggKind::Count),
    3 => Some(AggKind::Sum),
    4 => Some(AggKind::Avg),
    5 => Some(AggKind::Min),
    6 => Some(AggKind::Max),
    7 => Some(AggKind::CountDistinct),
    8 => Some(AggKind::ApproxDistinct),
    9 => Some(AggKind::VarPop),
    10 => Some(AggKind::VarSamp),
});

pub fn encode_agg(agg: &AggExpr, out: &mut Vec<u8>) {
    let offset = match *agg {
        AggExpr::CountStar => 0,
        AggExpr::Of { offset, .. } => offset,
    };
    push_agg_kind(out, agg.kind());
    push_option(out, agg.column(), push_u32);
    out.push(offset as u8);
}

pub fn decode_agg(cur: &mut Cursor<'_>) -> Result<AggExpr, Malformed> {
    let kind = read_agg_kind(cur)?;
    let column = cur.option("option's flag", Cursor::u32)?;
    let offset = cur.u8()? as i8;
    match (kind, column) {
        (None, None) if offset == 0 => Ok(AggExpr::CountStar),
        (Some(kind), Some(column)) => Ok(AggExpr::Of {
            kind,
            column,
            offset,
        }),
        _ => Err(Malformed::Invalid(
            "COUNT(*) of a column or constant, or another aggregate of no column",
        )),
    }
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
    out.push(u8::from(key.order.descending));
    out.push(u8::from(key.order.nulls_first));
}

pub fn decode_sort_key(cur: &mut Cursor<'_>) -> Result<SortKey, Malformed> {
    let target = match cur.u8()? {
        1 => SortTarget::Column(cur.u32()?),
        2 => SortTarget::Aggregate(cur.u32()?),
        tag => return unknown("sort key", tag),
    };
    let descending = cur.flag("sort order's flag")?;
    let nulls_first = cur.flag("sort order's flag")?;
    Ok(SortKey {
        target,
        order: KeyOrder {
            descending,
            nulls_first,
        },
    })
}

tagged!(push_pick, read_pick: Pick, "row of a window's frame" {
    1 => Pick::First,
    2 => Pick::Last,
    3 => Pick::Least,
    4 => Pick::Greatest,
    5 => Pick::FirstPresent,
    6 => Pick::LastPresent,
});

pub fn encode_window(window: &Window, out: &mut Vec<u8>) {
    push_u32(out, window.column);
    match window.function {
        // Its limit is the window's last bytes.
        WindowFunction::Rank { rank, at_most: _ } => out.push(match rank {
            Rank::RowNumber => 1,
            Rank::Rank => 2,
            Rank::DenseRank => 3,
        }),
        WindowFunction::PercentRank => out.push(7),
        WindowFunction::CumeDist => out.push(8),
        WindowFunction::Ntile { buckets } => {
            out.push(9);
            push_u64(out, buckets.get());
        }
        // An AVG of a DECIMAL has its scale last, and a tag of its own.
        WindowFunction::Aggregate { of, frame } => {
            let scale = match of {
                WindowAggregate::Avg { scale, .. } if scale > 0 => Some(scale),
                _ => None,
            };
            out.push(if scale.is_some() { 10 } else { 4 });
            push_agg_kind(out, of.kind());
            out.push(u8::from(of.column().is_some()));
            push_u32(out, of.column().unwrap_or(0));
            encode_frame(frame, out);
            out.extend(scale);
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
            push_pick(out, row);
            encode_frame(frame, out);
        }
    }
    push_u32_list(out, &window.partition);
    push_list(out, &window.order, encode_sort_key);
    out.push(u8::from(window.at_most().is_some()));
    push_u64(out, window.at_most().unwrap_or(0));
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

fn decode_frame(cur: &mut Cursor<'_>) -> Result<Frame, Malformed> {
    match cur.u8()? {
        2 => Ok(Frame::Peers),
        4 => {
            let mut bound = || -> Result<_, Malformed> {
                let bounded = cur.flag("frame bound's flag")?;
                Ok(Some(cur.i64()?).filter(|_| bounded))
            };
            Ok(Frame::Rows {
                start: bound()?,
                end: bound()?,
            })
        }
        tag => unknown("window frame", tag),
    }
}

pub fn decode_window(cur: &mut Cursor<'_>) -> Result<Window, Malformed> {
    let column = cur.u32()?;
    let ranked = |rank| WindowFunction::Rank {
        rank,
        at_most: None,
    };
    let mut function = match cur.u8()? {
        1 => ranked(Rank::RowNumber),
        2 => ranked(Rank::Rank),
        3 => ranked(Rank::DenseRank),
        7 => WindowFunction::PercentRank,
        8 => WindowFunction::CumeDist,
        9 => WindowFunction::Ntile {
            buckets: NonZeroU64::new(cur.u64()?)
                .ok_or(Malformed::Invalid("NTILE of no buckets"))?,
        },
        tag @ (4 | 10) => {
            let kind = read_agg_kind(cur)?;
            let present = cur.flag("window's flag")?;
            let column = cur.u32()?;
            let mut of = WindowAggregate::new(kind, present.then_some(column))
                .ok_or(Malformed::Invalid("an aggregate no window has"))?;
            let frame = decode_frame(cur)?;
            if tag == 10 {
                let WindowAggregate::Avg { scale, .. } = &mut of else {
                    return Err(Malformed::Invalid(
                        "a scale of a window's aggregate but AVG",
                    ));
                };
                // The most a DECIMAL of 64 bits has.
                *scale = Some(cur.u8()?)
                    .filter(|scale| (1..=18).contains(scale))
                    .ok_or(Malformed::Invalid("a DECIMAL's scale is 1 to 18"))?;
            }
            WindowFunction::Aggregate { of, frame }
        }
        5 => WindowFunction::Shift {
            column: cur.u32()?,
            by: cur.i64()?,
            default: {
                let present = cur.flag("window's flag")?;
                Some(cur.u32()?).filter(|_| present)
            },
        },
        6 => WindowFunction::Pick {
            column: cur.u32()?,
            row: read_pick(cur)?,
            frame: decode_frame(cur)?,
        },
        tag => return unknown("window function", tag),
    };
    let partition = cur.list(Cursor::u32)?;
    let order = cur.list(decode_sort_key)?;
    let limited = cur.flag("window's flag")?;
    let limit = Some(cur.u64()?).filter(|_| limited);
    match &mut function {
        WindowFunction::Rank { at_most, .. } => *at_most = limit,
        _ if limited => return Err(Malformed::Invalid("a limit on a window that is not a rank")),
        _ => {}
    }
    Ok(Window {
        column,
        function,
        partition,
        order,
    })
}

pub fn encode_literal_list(values: &[Literal], out: &mut Vec<u8>) {
    push_list(out, values, encode_literal);
}

pub fn decode_literal_list(cur: &mut Cursor<'_>) -> Result<Vec<Literal>, Malformed> {
    cur.list(decode_literal)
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
    push_u32_list(out, group_by);
    encode_aggregates(out, aggregates);
}

/// Aggregates led by the bytes they take.
pub fn encode_aggregates(out: &mut Vec<u8>, aggregates: &[AggExpr]) {
    let mut encoded = Vec::new();
    push_list(&mut encoded, aggregates, encode_agg);
    push_bytes(out, &encoded);
}

/// A catalog, the columns grouped by and the aggregates.
pub type SchemaInputs = (Vec<CatalogColumn>, Vec<u32>, Vec<AggExpr>);

/// The schema inputs [`encode_schema_inputs`] wrote.
pub fn decode_schema_inputs(cur: &mut Cursor<'_>) -> Result<SchemaInputs, Malformed> {
    let catalog = decode_catalog(cur)?;
    let group_by = cur.list(Cursor::u32)?;
    let aggregates = decode_aggregates(cur)?;
    Ok((catalog, group_by, aggregates))
}

/// The aggregates [`encode_aggregates`] wrote.
pub fn decode_aggregates(cur: &mut Cursor<'_>) -> Result<Vec<AggExpr>, Malformed> {
    let mut cur = Cursor::new(cur.bytes()?);
    let aggregates = cur.list(decode_agg)?;
    if !cur.exhausted() {
        return Err(Malformed::Invalid("trailing bytes in aggregates"));
    }
    Ok(aggregates)
}

/// A HAVING's bound, or none: a reducer's and a merging finaliser's.
pub fn encode_bound(out: &mut Vec<u8>, having: Option<Bound>) {
    push_option(out, having, |out, bound| {
        push_u32(out, bound.aggregate as u32);
        out.extend_from_slice(&bound.min.to_le_bytes());
        out.extend_from_slice(&bound.max.to_le_bytes());
    });
}

/// The bound [`encode_bound`] wrote.
pub fn decode_bound(cur: &mut Cursor<'_>) -> Result<Option<Bound>, Malformed> {
    cur.option("bound", |cur| {
        Ok(Bound {
            aggregate: cur.u32()? as usize,
            min: cur.i128()?,
            max: cur.i128()?,
        })
    })
}

#[cfg(test)]
mod tests;
