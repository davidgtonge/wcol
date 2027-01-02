//! Zone maps: of each so many rows of a column, a table in a segment of its own says between what
//! their values lie, so that those no value of which can pass a filter are neither read nor decoded.
//!
//! They only ever spare work: a zone without both its bounds may hold anything, and a table that
//! is of a shape not read, or takes more than its room, says nothing of any.

use std::ops::Range;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolResult};
use wcol_predicate::Predicate;

use crate::damaged;
use crate::encoding::{numbers, text, Cache, Decoder, Keep, Out, Room, Shape, Text};
use crate::layout::{Column, Span};
use crate::proto::{Field, Message};
use crate::segment::{ArrayId, Encoding, Node, Segment};
use crate::types::{PType, Type};

/// The fewest rows of a zone that is looked at: the writer's have 8,192. Each is looked at once, and
/// ends a batch.
const LEAST_ROWS: u32 = 1024;
/// The zones whose bounds are held at once.
const WINDOW: u64 = 256;
/// What a bound of text takes: the writer cuts them to 64 bytes. Twice, as a dictionary's entries
/// are held with the values made of them, and an offset and a presence of each.
const TEXT_BYTES: usize = 2 * (64 + 5);

/// Where a column's zone map lies. Its table has a row for each zone, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Zones {
    pub segment: Span,
    /// The rows of each zone but the last.
    pub rows: u32,
    /// The table's columns, and the places among them of the least and the greatest value.
    pub columns: u8,
    pub min: u8,
    pub max: u8,
}

/// What the bounds of a window's zones of a column of `ty` take, at most.
fn bounds_bytes(ty: Type) -> usize {
    let bound = match ty {
        Type::Utf8 | Type::Binary => TEXT_BYTES,
        Type::Bool | Type::Number(_) => 2 * (size_of::<i64>() + 1),
    };
    2 * bound * WINDOW as usize
}

impl Zones {
    /// What a scan of a column of `ty` holds of its zone map, at most: its segment, and some zones'
    /// bounds.
    pub fn held_bytes(&self, ty: Type) -> usize {
        bounds_bytes(ty).saturating_add(self.segment.len as usize)
    }

    /// What the `metadata` of a `vortex.zoned` layout says of its table, or `None` if the table is
    /// not one that is read.
    pub(crate) fn of(metadata: &[u8], ty: Type, segment: Span) -> WcolResult<Option<Self>> {
        match Self::read(metadata, ty, segment) {
            Err(why) if unread(&why) => Ok(None),
            zones => zones,
        }
    }

    fn read(metadata: &[u8], ty: Type, segment: Span) -> WcolResult<Option<Self>> {
        // A version, and the message.
        let Some((1, message)) = metadata.split_first() else {
            return Ok(None);
        };
        let message = Message(message);
        let (min, max): (&[u8], &[u8]) = match ty {
            Type::Utf8 | Type::Binary => (b"vortex.bounded_min", b"vortex.bounded_max"),
            Type::Bool | Type::Number(_) => (b"vortex.min", b"vortex.max"),
        };
        let (mut columns, mut min_at, mut max_at) = (0, None, None);
        message.each(2, |aggregate| {
            if let Field::Bytes(aggregate) = aggregate {
                let id = Message(aggregate).message(1)?;
                let is = |name| id.is_some_and(|id| id.0 == name);
                min_at = min_at.or(is(min).then_some(columns));
                max_at = max_at.or(is(max).then_some(columns));
            }
            // No more than a message's fields.
            columns += 1;
            Ok(())
        })?;
        let rows = u32::try_from(message.uint(1)?).unwrap_or(0);
        let (Some(min), Some(max), LEAST_ROWS..) = (min_at, max_at, rows) else {
            return Ok(None);
        };
        Ok(Some(Self {
            segment,
            rows,
            columns,
            min,
            max,
        }))
    }
}

/// The bounds of the zones of a window.
enum Bounds {
    Ints { min: Out<i64>, max: Out<i64> },
    Texts { min: Text, max: Text },
}

/// A column's zone map, as it is read.
pub(crate) struct ZoneMap {
    zones: Zones,
    ty: Type,
    logical: Logical,
    /// The zones there are, and those whose bounds are held.
    count: usize,
    window: Range<u64>,
    bounds: Bounds,
}

impl ZoneMap {
    /// That of `column`, of `rows` rows, if its filters can use it.
    pub fn of(column: &Column, rows: u64) -> Option<Self> {
        let zones = column.zones?;
        let bounds = match column.ty {
            Type::Utf8 | Type::Binary => Bounds::Texts {
                min: Text::default(),
                max: Text::default(),
            },
            // No predicate says of floats that none between two passes, and NaN is between none.
            Type::Number(PType::F16 | PType::F32 | PType::F64) => return None,
            Type::Bool | Type::Number(_) => Bounds::Ints {
                min: Out::default(),
                max: Out::default(),
            },
        };
        Some(Self {
            zones,
            ty: column.ty,
            logical: column.logical,
            count: usize::try_from(rows.div_ceil(u64::from(zones.rows))).ok()?,
            window: 0..0,
            bounds,
        })
    }

    pub fn segment(&self) -> Span {
        self.zones.segment
    }

    /// What it holds at most ([`Zones::held_bytes`]).
    pub fn held_bytes(&self) -> usize {
        self.zones.held_bytes(self.ty)
    }

    /// The rows from `row` to the end of its zone.
    pub fn rows_ahead(&self, row: u64) -> u64 {
        let rows = u64::from(self.zones.rows);
        rows - row % rows
    }

    /// Whether no row of `row`'s zone passes all of `predicates`, each of this column. An error of
    /// the class `Refused` says that the table is not one that is read.
    pub fn excludes<'p>(
        &mut self,
        segment: &Segment,
        ids: &[ArrayId],
        row: u64,
        mut predicates: impl Iterator<Item = &'p Predicate>,
    ) -> WcolResult<bool> {
        let zone = row / u64::from(self.zones.rows);
        if !self.window.contains(&zone) {
            self.load(segment, ids, zone)?;
        }
        let at = (zone - self.window.start) as usize;
        match &self.bounds {
            Bounds::Ints { min, max } => {
                if min.present[at] == 0 || max.present[at] == 0 {
                    return Ok(false);
                }
                let (min, max) = (min.values[at], max.values[at]);
                if min > max {
                    return Err(damaged("a zone whose bounds are the wrong way round"));
                }
                Ok(predicates.any(|p| !p.may_pass_int_range(min, max)))
            }
            Bounds::Texts { min, max } => {
                let (Some(min), Some(max)) = (min.row(at), max.row(at)) else {
                    return Ok(false);
                };
                if min > max {
                    return Err(damaged("a zone whose bounds are the wrong way round"));
                }
                Ok(predicates.any(|p| !p.may_pass_text_range(min, max)))
            }
        }
    }

    /// Decodes the bounds of the zones from `zone` on.
    fn load(&mut self, segment: &Segment, ids: &[ArrayId], zone: u64) -> WcolResult<()> {
        self.window = 0..0;
        let window = zone..(zone + WINDOW).min(self.count as u64);
        let rows = window.start as usize..window.end as usize;
        let room = Room::new(bounds_bytes(self.ty));
        let decoder = Decoder::new(segment, ids, &room).of(self.logical);
        let table = decoder.root()?;
        let columns = usize::from(self.zones.columns);
        let [min, max] = [self.zones.min, self.zones.max].map(usize::from);
        let min = decoder.field(table, min, columns)?;
        let max = decoder.field(table, max, columns)?;
        let shape = Shape {
            len: self.count,
            nullable: true,
        };
        match &mut self.bounds {
            Bounds::Ints {
                min: least,
                max: most,
            } => {
                let ptype = match self.ty {
                    Type::Number(ptype) => ptype,
                    _ => PType::U8,
                };
                for (node, out) in [(min, least), (max, most)] {
                    out.clear();
                    let cache = &mut Cache::new();
                    numbers(decoder, node, ptype, shape, rows.clone(), out, cache)?;
                }
            }
            Bounds::Texts {
                min: least,
                max: most,
            } => {
                least.clear();
                most.clear();
                let (rows, cache) = (rows.clone(), &mut Cache::new());
                text(decoder, min, shape, rows.clone(), Keep::ALL, least, cache)?;
                // The greatest is a struct that may be NULL, of a bound, NULL if none is known, and
                // whether it is unknown.
                let bound = decoder.field(max, 0, 2)?;
                let cache = &mut Cache::new();
                text(decoder, bound, shape, rows.clone(), Keep::ALL, most, cache)?;
                if let Some(valid) = decoder.struct_validity(max, 2, shape, rows)? {
                    for (present, valid) in most.present.iter_mut().zip(valid) {
                        *present &= valid;
                    }
                }
            }
        }
        self.window = window;
        Ok(())
    }
}

/// Whether `error` says that a zone map is not read, and not that it is damaged: its rows are then
/// read, as those of a column without one.
pub(crate) fn unread(error: &wcol_data::error::WcolError) -> bool {
    error.class() == ErrorClass::Refused
}

impl<'a> Decoder<'a> {
    /// Field `at` of `node`, a struct of `fields`: after its validity, if it has one.
    fn field(self, node: Node<'a>, at: usize, fields: usize) -> WcolResult<Node<'a>> {
        let validity = struct_children(node, fields)?;
        self.child(node, validity + at)
    }

    fn struct_validity(
        self,
        node: Node<'a>,
        fields: usize,
        shape: Shape,
        rows: Range<usize>,
    ) -> WcolResult<Option<Vec<u8>>> {
        match struct_children(node, fields)? {
            0 => Ok(None),
            _ => self.validity(node, 0, shape, rows),
        }
    }
}

/// How many children of `node`, a struct of `fields`, are its validity: one or none.
fn struct_children(node: Node<'_>, fields: usize) -> WcolResult<usize> {
    let validity = node.children().checked_sub(fields);
    match (node.encoding, validity) {
        (Encoding::Struct, Some(validity @ 0..=1)) => Ok(validity),
        _ => Err(crate::refused("a zone map of this shape")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `vortex.zoned` layout's metadata: of zones of `rows` rows, with `aggregates`.
    fn metadata(version: u8, rows: u16, aggregates: &[&str]) -> Vec<u8> {
        let mut out = vec![version, 8, rows as u8 | 0x80, (rows >> 7) as u8];
        for name in aggregates {
            let len = name.len() as u8;
            out.extend([18, len + 2, 10, len]);
            out.extend(name.bytes());
        }
        out
    }

    #[test]
    fn a_table_without_both_bounds_is_not_one() {
        let segment = Span { offset: 0, len: 1 };
        let of = |metadata: &[u8], ty| Zones::of(metadata, ty, segment).expect("metadata");
        let bounds = ["vortex.null_count", "vortex.max", "vortex.min"];
        let zones = of(&metadata(1, 8192, &bounds), Type::Bool).expect("zones");
        assert_eq!((zones.rows, zones.columns), (8192, 3));
        assert_eq!((zones.min, zones.max), (2, 1));
        assert_eq!(of(&metadata(1, 8192, &bounds[..2]), Type::Bool), None);
        assert_eq!(of(&metadata(1, 8192, &[]), Type::Bool), None);
        // Text has bounds of its own.
        assert_eq!(of(&metadata(1, 8192, &bounds), Type::Utf8), None);
        assert_eq!(of(&metadata(2, 8192, &bounds), Type::Bool), None);
        assert_eq!(of(&metadata(1, 1000, &bounds), Type::Bool), None);
        assert_eq!(of(&[], Type::Bool), None);
        // More aggregates than are read.
        assert_eq!(
            of(&metadata(1, 8192, &["vortex.min"; 40]), Type::Bool),
            None
        );
        let cut = &metadata(1, 8192, &bounds)[..20];
        let error = Zones::of(cut, Type::Bool, segment).expect_err("damage");
        assert!(!unread(&error));
    }
}
