//! V2 byte-stream operator program: opcodes, cursor, catalog encoding.

use crate::error::{WcolError, WcolResult};
use crate::ir::CatalogColumn;

pub const PLAN_V2: u8 = 0xFF;
/// Physical page-copy compaction into one Parquet object (ReadAt + WritePort).
pub const OP_PAGE_COMPACT: u8 = 11;
/// One node's [`crate::program::NodeFragment`] from the physical planner: plan fetches, decode,
/// operators built from plan structures. No SQL. WCS1 partial on the host edge.
pub const OP_NODE_FRAGMENT: u8 = 12;
/// Coordinator row fragment: concatenated node row frames in, sort/limit/project, typed frames out.
pub const OP_COORDINATOR_FRAGMENT: u8 = 13;
/// One hash-partition reducer: row batches in, a final partial for that key range out.
pub const OP_HASH_REDUCER: u8 = 16;
/// [`OP_HASH_REDUCER`]'s program run by reducer v2 (`wcol_engine_v2::reducer_v2`): partials only.
pub const OP_HASH_REDUCER_V2: u8 = 18;
/// The v2 host's finaliser (`wcol_engine_v2::finalise`): reducers' or scans' v2 frames in, the
/// row tail out. 19 is the v2 host's scan task.
pub const OP_FINALISE_V2: u8 = 20;
/// One scan of the v2 host (`docs/scan-task.md`): a [`crate::program::ScanProgram`].
pub const OP_SCAN_V2: u8 = 19;

pub struct PlanCursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> PlanCursor<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    pub fn u8(&mut self) -> WcolResult<u8> {
        let b = *self
            .bytes
            .get(self.at)
            .ok_or_else(|| WcolError::from("truncated plan"))?;
        self.at += 1;
        Ok(b)
    }

    pub fn u32(&mut self) -> WcolResult<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub fn u64(&mut self) -> WcolResult<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub fn i64(&mut self) -> WcolResult<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    pub fn u16(&mut self) -> WcolResult<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    pub fn array<const N: usize>(&mut self) -> WcolResult<[u8; N]> {
        let end = self
            .at
            .checked_add(N)
            .ok_or_else(|| WcolError::from("truncated plan"))?;
        let slice = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| WcolError::from("truncated plan"))?;
        let mut out = [0u8; N];
        out.copy_from_slice(slice);
        self.at = end;
        Ok(out)
    }

    pub fn bytes(&mut self, len: usize) -> WcolResult<&'a [u8]> {
        let end = self
            .at
            .checked_add(len)
            .ok_or_else(|| WcolError::from("truncated plan"))?;
        let slice = self
            .bytes
            .get(self.at..end)
            .ok_or_else(|| WcolError::from("truncated plan"))?;
        self.at = end;
        Ok(slice)
    }

    pub fn str(&mut self) -> WcolResult<&'a str> {
        let len = self.u32()? as usize;
        std::str::from_utf8(self.bytes(len)?).map_err(|_| WcolError::from("sql is not utf-8"))
    }

    pub fn optional_u8(&mut self) -> WcolResult<Option<u8>> {
        if self.at >= self.bytes.len() {
            return Ok(None);
        }
        Ok(Some(self.u8()?))
    }

    pub fn exhausted(&self) -> bool {
        self.at >= self.bytes.len()
    }

    /// A `u32` count, then that many items. Every item is at least one byte, so a count
    /// beyond the remaining input is a corrupt plan, rejected before allocating for it.
    pub fn list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> WcolResult<T>,
    ) -> WcolResult<Vec<T>> {
        let count = self.u32()? as usize;
        if count > self.bytes.len().saturating_sub(self.at) {
            return Err(WcolError::from("truncated plan"));
        }
        (0..count).map(|_| item(self)).collect()
    }

    pub fn catalog(&mut self) -> WcolResult<Vec<CatalogColumn>> {
        use crate::ir::ColumnKind;
        self.list(|cur| {
            let kind = match cur.u8()? {
                0 => ColumnKind::Number,
                1 => ColumnKind::Text,
                _ => return Err(WcolError::from("column kind is invalid")),
            };
            let physical = i32::from_le_bytes(cur.array()?);
            let type_length = i32::from_le_bytes(cur.array()?);
            let max_def = cur.u8()?;
            let max_rep = cur.u8()?;
            let name_len = u16::from_le_bytes(cur.array()?) as usize;
            let name_bytes = cur.bytes(name_len)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| WcolError::from("column name is not utf-8"))?
                .to_string();
            Ok(CatalogColumn {
                name,
                kind,
                physical,
                type_length,
                max_def,
                max_rep,
            })
        })
    }
}

pub fn encode_catalog(out: &mut Vec<u8>, catalog: &[CatalogColumn]) {
    out.extend_from_slice(&(catalog.len() as u32).to_le_bytes());
    for column in catalog {
        let kind = match column.kind {
            crate::ir::ColumnKind::Number => 0u8,
            crate::ir::ColumnKind::Text => 1u8,
        };
        out.push(kind);
        out.extend_from_slice(&column.physical.to_le_bytes());
        out.extend_from_slice(&column.type_length.to_le_bytes());
        out.push(column.max_def);
        out.push(column.max_rep);
        let name = column.name.as_bytes();
        out.extend_from_slice(&(name.len() as u16).to_le_bytes());
        out.extend_from_slice(name);
    }
}

/// A `PLAN_V2` program's one operator: its opcode, and a cursor at its body.
pub fn plan_operator(program: &[u8]) -> WcolResult<(u8, PlanCursor<'_>)> {
    if program.first() != Some(&PLAN_V2) {
        return Err(WcolError::from("a program must start with PLAN_V2"));
    }
    let mut cur = PlanCursor::new(&program[1..]);
    if cur.u32()? != 1 {
        return Err(WcolError::from("a program has exactly one operator"));
    }
    let op = cur.u8()?;
    Ok((op, cur))
}

/// The header of a single-operator v2 program, as `plan_operator` reads it; the operator's body
/// follows.
pub fn plan_header(op: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.push(PLAN_V2);
    out.extend_from_slice(&1u32.to_le_bytes());
    out.push(op);
    out
}
