//! The hash reducer program's wire.

use crate::program::codec::{
    decode_aggregates, decode_count_bound, decode_schema_inputs, encode_agg, encode_count_bound,
    encode_schema_inputs, push_u32, push_u64,
};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed, ProgramKind, WireError};
use crate::program::types::AggExpr;
use wcol_aggregate::{CountBound, Cut};
use wcol_data::catalog::CatalogColumn;

/// The body's first byte, which its layout's every change bumps: a host refuses a program of a
/// planner that lays it out otherwise.
const REDUCER_WIRE_VERSION: u8 = 1;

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
        cut,
        ties,
        having,
        spill,
        emit_aggregates,
    } = program;
    out.push(REDUCER_WIRE_VERSION);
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
    push_u32(out, encode_cut(*cut));
    push_u32(out, ties.len() as u32);
    for &part in ties {
        push_u32(out, part);
    }
    encode_count_bound(out, *having);
    let (target, partition) = *spill;
    encode_target(out, target);
    push_u32(out, partition);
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

/// A hash reducer's settings, as [`encode_hash_reducer_body`] writes them.
#[derive(Clone, Debug, PartialEq)]
pub struct HashReducerProgram {
    pub producer_count: u32,
    pub catalog: Vec<CatalogColumn>,
    pub group_by: Vec<u32>,
    pub aggregates: Vec<AggExpr>,
    pub skip: u64,
    pub fetch: Option<u64>,
    /// Which groups it outputs under the LIMIT: a cut only where its groups are whole.
    pub cut: Cut,
    /// The group-by positions that order groups tied on the rank's count, each ascending with
    /// NULLs last ([`wcol_aggregate::Limit::ties`]).
    pub ties: Vec<u32>,
    /// The HAVING it applies to its groups, which are whole ([`wcol_aggregate::Limit`]).
    pub having: Option<CountBound>,
    /// How large its table grows before it spills, and the partition whose session its runs are
    /// of. The planner refuses a job whose reducers may not spill.
    pub spill: (SpillTarget, u32),
    /// When set, output frames are padded to this aggregate list, folded (the query's union
    /// schema), so complementary producers merge at the finaliser. Each of `aggregates` takes
    /// the next of it alike, unfolded, so a COUNT(DISTINCT c) and a COUNT(c) keep their places.
    /// `None` emits `aggregates` as `Schema::output` does today.
    pub emit_aggregates: Option<Vec<AggExpr>>,
}

/// The body of a hash reducer program, after its opcode: the same for both reducers.
pub fn decode_hash_reducer_program(cur: &mut Cursor<'_>) -> Result<HashReducerProgram, WireError> {
    read_program(cur).map_err(|why| ProgramKind::Reduce.malformed(why))
}

fn read_program(cur: &mut Cursor<'_>) -> Result<HashReducerProgram, Malformed> {
    cur.version(REDUCER_WIRE_VERSION)?;
    let producer_count = cur.u32()?;
    if producer_count == 0 {
        return Err(Malformed::Invalid("no scan producers"));
    }
    let (catalog, group_by, aggregates) = decode_schema_inputs(cur)?;
    let skip = cur.u64()?;
    let fetch = match cur.u8()? {
        0 => None,
        _ => Some(cur.u64()?),
    };
    let cut = decode_cut(cur.u32()?);
    let ties = cur.list(Cursor::u32)?;
    let having = decode_count_bound(cur)?;
    let spill = (decode_target(cur)?, cur.u32()?);
    let emit_aggregates = match cur.exhausted() {
        true => None,
        false => match cur.u8()? {
            1 => Some(decode_aggregates(cur)?),
            tag => return unknown("flag of the aggregates sent", tag),
        },
    };
    cur.end()?;
    Ok(HashReducerProgram {
        producer_count,
        catalog,
        group_by,
        aggregates,
        skip,
        fetch,
        cut,
        ties,
        having,
        spill,
        emit_aggregates,
    })
}

/// A cut is one `u32` on the wire, as a rank alone was: the rank's aggregate, or one of these,
/// which no aggregate's index is.
const CUT_NONE: u32 = u32::MAX;
const CUT_ANY: u32 = u32::MAX - 1;
const CUT_LEAST: u32 = u32::MAX - 2;

fn encode_cut(cut: Cut) -> u32 {
    match cut {
        Cut::None => CUT_NONE,
        Cut::Any => CUT_ANY,
        Cut::Least => CUT_LEAST,
        Cut::Rank(aggregate) => aggregate as u32,
    }
}

fn decode_cut(word: u32) -> Cut {
    match word {
        CUT_NONE => Cut::None,
        CUT_ANY => Cut::Any,
        CUT_LEAST => Cut::Least,
        aggregate => Cut::Rank(aggregate as usize),
    }
}

/// A table's spill target: bytes the plan fixed, or none of the plan's own, the host sizing the
/// table to its share of the memory it runs the graph in before it opens the task
/// (`docs/native-host.md` section 6). A task whose target its host did not size does not open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillTarget {
    Bytes(u64),
    HostShare,
}

const TARGET_BYTES: u8 = 0;
const TARGET_HOST_SHARE: u8 = 1;

/// A target is its tag and 8 bytes, none of them a host share's (zero): a program its host
/// sizes encodes as long as its planned one, so what the host holds of it is known before.
pub(crate) fn encode_target(out: &mut Vec<u8>, target: SpillTarget) {
    let (tag, bytes) = match target {
        SpillTarget::Bytes(bytes) => (TARGET_BYTES, bytes),
        SpillTarget::HostShare => (TARGET_HOST_SHARE, 0),
    };
    out.push(tag);
    push_u64(out, bytes);
}

pub(crate) fn decode_target(cur: &mut Cursor<'_>) -> Result<SpillTarget, Malformed> {
    match (cur.u8()?, cur.u64()?) {
        (TARGET_BYTES, bytes) => Ok(SpillTarget::Bytes(bytes)),
        (TARGET_HOST_SHARE, 0) => Ok(SpillTarget::HostShare),
        (TARGET_HOST_SHARE, _) => Err(Malformed::Invalid("a host's share with bytes of its own")),
        (tag, _) => unknown("spill target", tag),
    }
}
