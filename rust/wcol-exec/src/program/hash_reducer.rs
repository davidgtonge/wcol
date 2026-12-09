//! The hash reducer program's wire, and the partials' schema inputs it shares with the v2
//! host's programs.

use crate::program::codec::{decode_agg, encode_agg, push_u32, push_u64, read_list};
use crate::program::stream_program::{encode_catalog, PlanCursor};
use crate::program::types::AggExpr;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};

/// The body of a hash reducer program, after its opcode, as [`decode_hash_reducer_program`]
/// reads it: the same for both reducers.
pub fn encode_hash_reducer_body(program: &HashReducerProgram, out: &mut Vec<u8>) {
    let HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        rank,
        group_budget,
        spill,
        emit_aggregates,
    } = program;
    push_u32(out, *producer_count);
    encode_schema_inputs(out, catalog, group_by, aggregates);
    push_u64(out, *skip);
    match fetch {
        Some(fetch) => {
            out.push(1);
            push_u64(out, *fetch);
        }
        None => out.push(0),
    }
    push_u32(out, rank.unwrap_or(u32::MAX));
    push_u64(out, *group_budget);
    match spill {
        Some((target, partition)) => {
            out.push(1);
            push_u64(out, *target);
            push_u32(out, *partition);
        }
        None => out.push(0),
    }
    if let Some(aggs) = emit_aggregates {
        out.push(1);
        let mut encoded = Vec::new();
        push_u32(&mut encoded, aggs.len() as u32);
        for agg in aggs {
            encode_agg(agg, &mut encoded);
        }
        push_u32(out, encoded.len() as u32);
        out.extend_from_slice(&encoded);
    }
}

/// What a partials' schema is derived from: the catalog, the group by and the aggregates. Hash
/// reducer programs and the v2 host's programs carry them the same way.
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
        .map_err(|err| WcolError::msg(format!("aggregate: {err:?}")))?;
    if !agg_cur.is_empty() {
        return Err(WcolError::from("trailing bytes in aggregates"));
    }
    Ok((catalog, group_by, aggregates))
}

/// A hash reducer's settings, as [`encode_hash_reducer_body`] writes them.
#[derive(Clone, Debug, PartialEq)]
pub struct HashReducerProgram {
    pub producer_count: u32,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    pub skip: u64,
    pub fetch: Option<u64>,
    pub rank: Option<u32>,
    pub group_budget: u64,
    /// The spill target and the partition, when spill is on.
    pub spill: Option<(u64, u32)>,
    /// When set, output frames are projected onto this aggregate list (the query's union
    /// schema) so complementary producers merge at the finaliser. `None` emits `aggregates`
    /// as `Schema::output` does today.
    pub emit_aggregates: Option<Vec<AggExpr>>,
}

/// The body of a hash reducer program, after its opcode: the same for both reducers.
pub fn decode_hash_reducer_program(cur: &mut PlanCursor<'_>) -> WcolResult<HashReducerProgram> {
    let producer_count = cur.u32()?;
    if producer_count == 0 {
        return Err(WcolError::from("hash reducer has no scan producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(cur)?;
    let skip = cur.u64()?;
    let fetch = match cur.u8()? {
        0 => None,
        _ => Some(cur.u64()?),
    };
    let rank = match cur.u32()? {
        u32::MAX => None,
        rank => Some(rank),
    };
    let group_budget = cur.u64()?;
    let spill = match cur.u8()? {
        0 => None,
        _ => Some((cur.u64()?, cur.u32()?)),
    };
    let emit_aggregates = match cur.optional_u8()? {
        None => None,
        Some(1) => {
            let agg_bytes = cur.u32()? as usize;
            let mut agg_cur = cur.bytes(agg_bytes)?;
            let aggs = read_list(&mut agg_cur, decode_agg)
                .map_err(|err| WcolError::msg(format!("emit aggregate: {err:?}")))?;
            if !agg_cur.is_empty() {
                return Err(WcolError::from("trailing bytes in emit aggregates"));
            }
            Some(aggs)
        }
        Some(_) => return Err(WcolError::from("unknown hash reducer emit tag")),
    };
    if !cur.exhausted() {
        return Err(WcolError::from("trailing bytes after hash reducer"));
    }
    Ok(HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        rank,
        group_budget,
        spill,
        emit_aggregates,
    })
}
