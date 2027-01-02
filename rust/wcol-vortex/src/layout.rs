//! A column's layout tree, flattened to its chunks in row order: which segment holds each, and
//! which holds the dictionary its array's codes are of.

use std::mem;

use wcol_data::catalog::Logical;
use wcol_data::error::WcolResult;

use crate::flat::Table;
use crate::proto::Message;
use crate::types::{PType, Type};
use crate::zones::Zones;
use crate::{damaged, refused};

/// Deeper than a writer nests a column's layouts.
const MAX_DEPTH: u32 = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    /// Its place among the file's columns.
    pub id: u32,
    pub name: String,
    pub ty: Type,
    /// What they mean beyond that, as Parquet has it of the same values.
    pub logical: Logical,
    pub nullable: bool,
    /// All of its rows, in order.
    pub chunks: Vec<Chunk>,
    pub dictionaries: Vec<Dictionary>,
    /// Of all its rows, if the file has one that is read.
    pub zones: Option<Zones>,
}

/// A segment's bytes in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub offset: u64,
    pub len: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub rows: u64,
    pub segment: Span,
    /// The dictionary of [`Column::dictionaries`] whose codes the segment holds.
    pub dictionary: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dictionary {
    pub segment: Span,
    /// Its entries.
    pub len: u64,
    pub codes: PType,
}

pub(crate) struct Layouts<'a> {
    /// The file's layout IDs, which a node names by index.
    pub ids: Vec<&'a str>,
    pub segments: Vec<Span>,
    /// Which of the segments a chunk or a dictionary holds. Layout nodes may be shared (the writer shares
    /// those of no rows), but a segment with rows is one layout's, so there are no more chunks
    /// and dictionaries than segments however the nodes are shared.
    pub claimed: Vec<bool>,
    /// The nodes that may still be visited.
    pub budget: usize,
}

impl<'a> Layouts<'a> {
    pub fn id(&mut self, node: Table<'a>) -> WcolResult<&'a str> {
        self.budget = self
            .budget
            .checked_sub(1)
            .ok_or_else(|| damaged("a layout of too many nodes"))?;
        let index = usize::from(node.u16(0)?);
        self.ids
            .get(index)
            .copied()
            .ok_or_else(|| damaged("a layout of an unlisted ID"))
    }

    fn segment(&self, node: Table<'a>) -> WcolResult<usize> {
        let segments = node.vector(4, 4)?;
        if segments.len != 1 || node.vector(3, 4)?.len != 0 {
            return Err(damaged("a flat layout of other than one segment"));
        }
        let segment = u32::from_le_bytes(segments.record(0)?) as usize;
        if segment >= self.claimed.len() {
            return Err(damaged("a layout of an unlisted segment"));
        }
        // An array's tree held here and not in its segment is a writer's experiment.
        if !node.bytes(2)?.is_empty() {
            return Err(refused("a flat layout with an array tree of its own"));
        }
        Ok(segment)
    }

    fn claim(&mut self, segment: usize) -> WcolResult<Span> {
        if mem::replace(&mut self.claimed[segment], true) {
            return Err(damaged("a segment in two layouts"));
        }
        Ok(self.segments[segment])
    }

    /// The zone map of `rows` rows whose table `table` is, if it is one that is read.
    fn zones(
        &mut self,
        metadata: &[u8],
        table: Table<'a>,
        rows: u64,
        ty: Type,
    ) -> WcolResult<Option<Zones>> {
        if self.id(table)? != "vortex.flat" || !table.bytes(2)?.is_empty() {
            return Ok(None);
        }
        let segment = self.segment(table)?;
        let zones = Zones::of(metadata, ty, self.segments[segment])?;
        // One zone more or less, and a row's zone is not known.
        let held = table.u64(1)?;
        let Some(zones) = zones.filter(|zones| rows.div_ceil(u64::from(zones.rows)) == held) else {
            return Ok(None);
        };
        // Not claimed: nothing is made of it until a filter asks, and then once.
        Ok(Some(zones))
    }

    /// Adds `node`'s chunks to `column`. Returns its rows.
    pub fn chunks(
        &mut self,
        node: Table<'a>,
        column: &mut Column,
        dictionary: Option<u32>,
        depth: u32,
    ) -> WcolResult<u64> {
        if depth > MAX_DEPTH {
            return Err(damaged("layouts nested too deep"));
        }
        let id = self.id(node)?;
        let rows = node.u64(1)?;
        let children = node.vector(3, 4)?;
        let child = |i: usize| {
            if i < children.len {
                children.table(i)
            } else {
                Err(damaged("a layout lacks a child"))
            }
        };
        let held = match id {
            "vortex.flat" => {
                let segment = self.segment(node)?;
                if rows > 0 {
                    column.chunks.push(Chunk {
                        rows,
                        segment: self.claim(segment)?,
                        dictionary,
                    });
                }
                rows
            }
            "vortex.chunked" => {
                let mut held = 0u64;
                for i in 0..children.len {
                    let of = self.chunks(child(i)?, column, dictionary, depth + 1)?;
                    held = held
                        .checked_add(of)
                        .ok_or_else(|| damaged("too many rows"))?;
                }
                held
            }
            // The data, then its zone map.
            "vortex.zoned" => {
                if depth == 0 && children.len == 2 {
                    column.zones = self.zones(node.bytes(2)?, child(1)?, rows, column.ty)?;
                }
                self.chunks(child(0)?, column, dictionary, depth + 1)?
            }
            // The older ID of the same, whose zone map is another.
            "vortex.stats" => self.chunks(child(0)?, column, dictionary, depth + 1)?,
            "vortex.dict" => {
                if dictionary.is_some() {
                    return Err(refused("a dictionary layout within another"));
                }
                let codes = PType::from_code(Message(node.bytes(2)?).uint(1)?)?;
                if !codes.is_unsigned() {
                    return Err(refused("a dictionary layout of signed codes"));
                }
                let values = child(0)?;
                if self.id(values)? != "vortex.flat" {
                    return Err(refused("a dictionary in more than one segment"));
                }
                let segment = self.segment(values)?;
                column.dictionaries.push(Dictionary {
                    segment: self.claim(segment)?,
                    len: values.u64(1)?,
                    codes,
                });
                // No more than the segment map's entries, whose bytes are bounded.
                let of = column.dictionaries.len() as u32 - 1;
                self.chunks(child(1)?, column, Some(of), depth + 1)?
            }
            _ => return Err(refused(format_args!("the layout {id}"))),
        };
        if held != rows {
            return Err(damaged("a layout's children do not hold its rows"));
        }
        Ok(rows)
    }
}
