//! The footer's schema: its tree of elements flattened to the leaves a scan can plan, each with
//! its path, physical type and logical type.

use compact_parquet_thrift::{Field, Reader, WireType};
use wcol_data::catalog::{Logical, PhysicalType, TimeUnit};

use super::{FooterError, Leaf};

/// The schema's leaves and their field ids, in order, from `FileMetaData.schema`: its `field` and value's bytes,
/// naming them within `budget` bytes ([`path_budget`]).
pub(super) fn schema(
    field: Field,
    value: &[u8],
    budget: usize,
) -> Result<(Vec<Leaf>, Vec<Option<i32>>), FooterError> {
    leaves(field, value, budget, |_| {})
}

/// For each of the leaves that [`schema`] gives, the definition level from which each group above
/// it, outermost first, is there rather than NULL; for a repeated one, from which it has an entry.
pub(crate) fn group_levels(
    field: Field,
    value: &[u8],
    budget: usize,
) -> Result<Vec<Vec<u8>>, FooterError> {
    let mut levels = Vec::new();
    // The root, a row, is always there.
    let below_root = |open: &[Group]| open.iter().skip(1).map(|group| group.def).collect();
    leaves(field, value, budget, |open| levels.push(below_root(open)))?;
    Ok(levels)
}

/// [`schema`], also giving `groups` those that each leaf is in, as the walk comes to it.
fn leaves(
    field: Field,
    value: &[u8],
    budget: usize,
    groups: impl FnMut(&[Group]),
) -> Result<(Vec<Leaf>, Vec<Option<i32>>), FooterError> {
    field.expect(WireType::List)?;
    let mut reader = Reader::new(value);
    let list = reader.list_header()?;
    if list.element != WireType::Struct {
        return Err(FooterError::Schema);
    }
    let leaves = flatten(&mut reader, list.len, budget, groups)?;
    if leaves.0.is_empty() {
        return Err(FooterError::Schema);
    }
    Ok(leaves)
}

/// The most bytes a schema's leaf paths may take together, for metadata of `len` bytes. Every
/// row group names each leaf's path again in its chunks' metadata, so a file's paths fit in
/// its metadata; a file of no row groups gets 1 MiB. Past that, a schema nesting many leaves
/// deep would cost the square of its size.
pub(crate) fn path_budget(len: usize) -> usize {
    len.max(1 << 20)
}

/// A group whose children are still to come.
struct Group {
    left: u32,
    /// Optional and repeated levels above and including the group, and of those the repeated
    /// ones. They saturate: only 0, 1 and more matter.
    def: u8,
    rep: u8,
    /// The length of the path before the group's name, which its last child cuts it back to.
    path: usize,
}

/// Walk the schema's elements, a depth-first tree, to its leaves, naming each by its path in
/// at most `budget` bytes in all. Iterative, so a hostile footer's deep nesting cannot overflow
/// the stack: the open groups are a vector that grows with the metadata's size.
fn flatten(
    reader: &mut Reader<'_>,
    elements: u32,
    budget: usize,
    mut groups: impl FnMut(&[Group]),
) -> Result<(Vec<Leaf>, Vec<Option<i32>>), FooterError> {
    let (mut leaves, mut field_ids) = (Vec::new(), Vec::new());
    let mut open: Vec<Group> = Vec::new();
    // The open groups' names below the root, joined by dots.
    let mut path = String::new();
    let mut named = 0usize;
    for index in 0..elements {
        let element = element(reader)?;
        let name = std::str::from_utf8(element.name).map_err(|_| FooterError::Schema)?;
        let children =
            u32::try_from(element.num_children.unwrap_or(0)).map_err(|_| FooterError::Schema)?;
        let (def, rep) = match open.last_mut() {
            // The root's repetition, if it has one, means nothing; it must have children.
            None if index == 0 && children > 0 => (0, 0),
            // A childless root, or elements after the tree ends.
            None => return Err(FooterError::Schema),
            Some(parent) => {
                parent.left -= 1;
                let (def, rep) = (parent.def, parent.rep);
                match element.repetition {
                    None | Some(0) => (def, rep),
                    Some(1) => (def.saturating_add(1), rep),
                    Some(2) => (def.saturating_add(1), rep.saturating_add(1)),
                    Some(_) => return Err(FooterError::Schema),
                }
            }
        };
        let before = path.len();
        if index > 0 {
            if !path.is_empty() {
                path.push('.');
            }
            path.push_str(name);
        }
        if children > 0 {
            open.push(Group {
                left: children,
                def,
                rep,
                path: before,
            });
        } else {
            named = named.saturating_add(path.len());
            if named > budget {
                return Err(FooterError::Schema);
            }
            leaves.push(leaf(&element, path.clone(), def, rep)?);
            field_ids.push(element.field_id);
            groups(&open);
            path.truncate(before);
        }
        while let Some(group) = open.pop_if(|group| group.left == 0) {
            path.truncate(group.path);
        }
    }
    if !open.is_empty() {
        return Err(FooterError::Schema);
    }
    Ok((leaves, field_ids))
}

fn leaf(
    element: &Element<'_>,
    name: String,
    max_def: u8,
    max_rep: u8,
) -> Result<Leaf, FooterError> {
    let logical = match element.logical {
        Some(logical) => logical,
        None => element.converted.map_or(Logical::None, |code| {
            converted(code, element.precision, element.scale)
        }),
    };
    Ok(Leaf {
        name,
        physical: (element.physical)
            .and_then(PhysicalType::from_code)
            .ok_or(FooterError::Schema)?,
        type_length: element.type_length,
        logical,
        max_def,
        max_rep,
    })
}

/// A `SchemaElement`'s fields that say where it sits and what it holds.
struct Element<'a> {
    name: &'a [u8],
    physical: Option<i32>,
    type_length: Option<i32>,
    repetition: Option<i32>,
    num_children: Option<i32>,
    /// Its `ConvertedType`, and a DECIMAL's scale and precision.
    converted: Option<i32>,
    scale: Option<i32>,
    precision: Option<i32>,
    field_id: Option<i32>,
    /// Its `LogicalType`, which readers take over the converted type.
    logical: Option<Logical>,
}

fn element<'a>(reader: &mut Reader<'a>) -> Result<Element<'a>, FooterError> {
    let mut fields = reader.structure()?;
    let mut element = Element {
        name: &[],
        physical: None,
        type_length: None,
        repetition: None,
        num_children: None,
        converted: None,
        scale: None,
        precision: None,
        field_id: None,
        logical: None,
    };
    while let Some(field) = fields.next_field()? {
        let slot = match field.id {
            1 => &mut element.physical,
            2 => &mut element.type_length,
            3 => &mut element.repetition,
            5 => &mut element.num_children,
            6 => &mut element.converted,
            7 => &mut element.scale,
            8 => &mut element.precision,
            9 => &mut element.field_id,
            4 => {
                field.expect(WireType::Binary)?;
                element.name = fields.binary()?;
                continue;
            }
            10 => {
                field.expect(WireType::Struct)?;
                element.logical = Some(logical_type(&mut fields)?);
                continue;
            }
            _ => {
                fields.skip(field.kind)?;
                continue;
            }
        };
        field.expect(WireType::I32)?;
        *slot = Some(fields.i32()?);
    }
    Ok(element)
}

/// A `ConvertedType` by its code, with a DECIMAL's precision and scale. Its TIME and TIMESTAMP
/// are local, as DuckDB reads them, though the format calls them adjusted to UTC: the same
/// values, printed without an offset.
fn converted(code: i32, precision: Option<i32>, scale: Option<i32>) -> Logical {
    let integer = |bits, signed| Logical::Integer { bits, signed };
    let time = |unit| Logical::Time { unit, utc: false };
    let timestamp = |unit| Logical::Timestamp { unit, utc: false };
    match code {
        0 => Logical::String,
        1 | 2 => Logical::Other(2),
        3 => Logical::Other(3),
        4 => Logical::Enum,
        // A missing precision is no precision a DECIMAL can have.
        5 => Logical::Decimal {
            precision: digits(precision.unwrap_or(0)),
            scale: digits(scale.unwrap_or(0)),
        },
        6 => Logical::Date,
        7 => time(TimeUnit::Millis),
        8 => time(TimeUnit::Micros),
        9 => timestamp(TimeUnit::Millis),
        10 => timestamp(TimeUnit::Micros),
        11 => integer(8, false),
        12 => integer(16, false),
        13 => integer(32, false),
        14 => integer(64, false),
        15 => integer(8, true),
        16 => integer(16, true),
        17 => integer(32, true),
        18 => integer(64, true),
        19 => Logical::Json,
        20 => Logical::Bson,
        21 => Logical::Interval,
        // Never the format's: parquet-cpp's for a column of NULLs, before UNKNOWN.
        24 => Logical::Null,
        _ => Logical::Other(0),
    }
}

/// A `LogicalType` union: its member, each a struct. A member WCOL does not know, or one
/// missing what it needs, is [`Logical::Other`]; a union of no member, malformed.
fn logical_type(reader: &mut Reader<'_>) -> Result<Logical, FooterError> {
    let mut union = reader.structure()?;
    let mut logical = None;
    while let Some(field) = union.next_field()? {
        field.expect(WireType::Struct)?;
        let member = match field.id {
            5 => decimal(&mut union)?,
            7 | 8 => time(&mut union)?.map(|(unit, utc)| match field.id {
                7 => Logical::Time { unit, utc },
                _ => Logical::Timestamp { unit, utc },
            }),
            10 => integer(&mut union)?,
            id => {
                union.skip(WireType::Struct)?;
                Some(match id {
                    1 => Logical::String,
                    4 => Logical::Enum,
                    6 => Logical::Date,
                    11 => Logical::Null,
                    12 => Logical::Json,
                    13 => Logical::Bson,
                    14 => Logical::Uuid,
                    15 => Logical::Float16,
                    _ => Logical::Other(id),
                })
            }
        };
        logical = Some(member.unwrap_or(Logical::Other(field.id)));
    }
    logical.ok_or(FooterError::Schema)
}

/// A DECIMAL's scale (1) and precision (2).
fn decimal(reader: &mut Reader<'_>) -> Result<Option<Logical>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut scale, mut precision) = (None, None);
    while let Some(field) = fields.next_field()? {
        let slot = match field.id {
            1 => &mut scale,
            2 => &mut precision,
            _ => {
                fields.skip(field.kind)?;
                continue;
            }
        };
        field.expect(WireType::I32)?;
        *slot = Some(fields.i32()?);
    }
    Ok(precision
        .zip(scale)
        .map(|(precision, scale)| Logical::Decimal {
            precision: digits(precision),
            scale: digits(scale),
        }))
}

/// A DECIMAL's precision or scale as [`Logical::Decimal`] keeps it: one past a byte, or below
/// 0, as `u8::MAX`, which no DECIMAL WCOL reads has.
fn digits(value: i32) -> u8 {
    u8::try_from(value).unwrap_or(u8::MAX)
}

/// A TIME's or TIMESTAMP's unit (2, a union of empty structs) and whether it is adjusted to
/// UTC (1).
fn time(reader: &mut Reader<'_>) -> Result<Option<(TimeUnit, bool)>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut unit, mut utc) = (None, None);
    while let Some(field) = fields.next_field()? {
        match field.id {
            1 => utc = Some(field.bool_value()?),
            2 => {
                field.expect(WireType::Struct)?;
                let mut units = fields.structure()?;
                while let Some(member) = units.next_field()? {
                    member.expect(WireType::Struct)?;
                    units.skip(WireType::Struct)?;
                    unit = match member.id {
                        1 => Some(TimeUnit::Millis),
                        2 => Some(TimeUnit::Micros),
                        3 => Some(TimeUnit::Nanos),
                        _ => None,
                    };
                }
            }
            _ => fields.skip(field.kind)?,
        }
    }
    Ok(unit.zip(utc))
}

/// An INTEGER's width in bits (1) and whether it is signed (2).
fn integer(reader: &mut Reader<'_>) -> Result<Option<Logical>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut bits, mut signed) = (None, None);
    while let Some(field) = fields.next_field()? {
        match field.id {
            1 => {
                field.expect(WireType::Byte)?;
                bits = u8::try_from(fields.i8()?).ok();
            }
            2 => signed = Some(field.bool_value()?),
            _ => fields.skip(field.kind)?,
        }
    }
    Ok(bits
        .zip(signed)
        .map(|(bits, signed)| Logical::Integer { bits, signed }))
}
