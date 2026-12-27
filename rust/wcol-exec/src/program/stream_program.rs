//! Task programs: opcodes, header, catalog encoding.

use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical, PhysicalType, TimeUnit};

use super::cursor::Cursor;
use super::error::{unknown, Malformed, ProgramKind, WireError};

/// The first byte of every task program.
pub const PROGRAM_TAG: u8 = 0xFF;
// Opcodes 12, 13 and 16 were the old engine's programs: do not give them to a new one.
/// Physical page-copy compaction into one Parquet object (ReadAt + WritePort).
pub const OP_PAGE_COMPACT: u8 = 11;
/// One hash partition's reducer (`crate::tasks::reduce`): partials in, its
/// key range's groups out.
pub const OP_HASH_REDUCER: u8 = 18;
/// The finaliser (`crate::tasks::finalise`): reducers' or scans' partial frames in, the
/// row tail out.
pub const OP_FINALISE: u8 = 20;
/// One scan task (`docs/scan-task.md`): a [`crate::program::ScanProgram`].
pub const OP_SCAN: u8 = 19;
/// One join task (`crate::tasks::join`): one partition of both sides' rows in, joined rows
/// through a scan's output stage out.
pub const OP_JOIN: u8 = 21;

/// The units of a time, each at its tag.
const UNITS: [TimeUnit; 4] = [
    TimeUnit::Millis,
    TimeUnit::Micros,
    TimeUnit::Nanos,
    TimeUnit::Seconds,
];

/// A column's logical type: a tag, then what its kind needs.
pub fn encode_logical(out: &mut Vec<u8>, logical: Logical) {
    let unit = |unit| match unit {
        TimeUnit::Millis => 0u8,
        TimeUnit::Micros => 1,
        TimeUnit::Nanos => 2,
        TimeUnit::Seconds => 3,
    };
    match logical {
        Logical::None => out.push(0),
        Logical::String => out.push(1),
        Logical::Enum => out.push(2),
        Logical::Json => out.push(3),
        Logical::Bson => out.push(4),
        Logical::Uuid => out.push(5),
        Logical::Float16 => out.push(6),
        Logical::Null => out.push(7),
        Logical::Interval => out.push(8),
        Logical::Date => out.push(9),
        Logical::Integer { bits, signed } => out.extend_from_slice(&[10, bits, u8::from(signed)]),
        Logical::Decimal { precision, scale } => out.extend_from_slice(&[11, precision, scale]),
        Logical::Time { unit: u, utc } => out.extend_from_slice(&[12, unit(u), u8::from(utc)]),
        Logical::Timestamp { unit: u, utc } => {
            out.extend_from_slice(&[13, unit(u), u8::from(utc)]);
        }
        Logical::Other(member) => {
            out.push(14);
            out.extend_from_slice(&member.to_le_bytes());
        }
    }
}

/// A logical type as [`encode_logical`] writes it.
pub fn decode_logical(cur: &mut Cursor<'_>) -> Result<Logical, Malformed> {
    let flag = |cur: &mut Cursor<'_>| cur.flag("logical type's flag");
    let unit = |cur: &mut Cursor<'_>| cur.tag(&UNITS, "time unit");
    Ok(match cur.u8()? {
        0 => Logical::None,
        1 => Logical::String,
        2 => Logical::Enum,
        3 => Logical::Json,
        4 => Logical::Bson,
        5 => Logical::Uuid,
        6 => Logical::Float16,
        7 => Logical::Null,
        8 => Logical::Interval,
        9 => Logical::Date,
        10 => Logical::Integer {
            bits: cur.u8()?,
            signed: flag(cur)?,
        },
        11 => Logical::Decimal {
            precision: cur.u8()?,
            scale: cur.u8()?,
        },
        12 => Logical::Time {
            unit: unit(cur)?,
            utc: flag(cur)?,
        },
        13 => Logical::Timestamp {
            unit: unit(cur)?,
            utc: flag(cur)?,
        },
        14 => Logical::Other(cur.u16()? as i16),
        tag => return unknown("logical type", tag),
    })
}

pub fn encode_catalog(out: &mut Vec<u8>, catalog: &[CatalogColumn]) {
    out.extend_from_slice(&(catalog.len() as u32).to_le_bytes());
    for column in catalog {
        let kind = match column.kind {
            ColumnKind::Number => 0u8,
            ColumnKind::Text => 1u8,
        };
        out.push(kind);
        out.extend_from_slice(&column.physical.code().to_le_bytes());
        out.extend_from_slice(&column.type_length.to_le_bytes());
        out.push(column.max_def);
        out.push(column.max_rep);
        out.push(u8::from(column.null_free));
        encode_logical(out, column.logical);
        let name = column.name.as_bytes();
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name);
    }
}

pub fn decode_catalog(cur: &mut Cursor<'_>) -> Result<Vec<CatalogColumn>, Malformed> {
    cur.list(|cur| {
        let kind = cur.tag(&[ColumnKind::Number, ColumnKind::Text], "column kind")?;
        let physical = PhysicalType::from_code(cur.i32()?)
            .ok_or(Malformed::Invalid("column physical type is invalid"))?;
        let type_length = cur.i32()?;
        let max_def = cur.u8()?;
        let max_rep = cur.u8()?;
        let null_free = cur.flag("column null proof")?;
        let logical = decode_logical(cur)?;
        let name = std::str::from_utf8(cur.bytes()?)
            .map_err(|_| Malformed::Invalid("column name is not utf-8"))?
            .to_string();
        Ok(CatalogColumn {
            name,
            kind,
            physical,
            type_length,
            logical,
            max_def,
            max_rep,
            null_free,
        })
    })
}

/// A `PROGRAM_TAG` program's one operator: its opcode, and a cursor at its body.
pub fn plan_operator(program: &[u8]) -> Result<(u8, Cursor<'_>), WireError> {
    let mut cur = Cursor::new(program);
    let op = read_header(&mut cur).map_err(|why| ProgramKind::Header.malformed(why))?;
    Ok((op, cur))
}

fn read_header(cur: &mut Cursor<'_>) -> Result<u8, Malformed> {
    if cur.u8()? != PROGRAM_TAG {
        return Err(Malformed::Invalid("a program must start with PROGRAM_TAG"));
    }
    if cur.u32()? != 1 {
        return Err(Malformed::Invalid("a program has exactly one operator"));
    }
    cur.u8()
}

/// The header of a single-operator program, as `plan_operator` reads it; the operator's body
/// follows.
pub fn plan_header(op: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.push(PROGRAM_TAG);
    out.extend_from_slice(&1u32.to_le_bytes());
    out.push(op);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_catalog_carries_every_logical_type() {
        let column = |logical| CatalogColumn {
            name: "a.b".into(),
            kind: ColumnKind::Number,
            physical: PhysicalType::Int32,
            type_length: 0,
            logical,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        };
        let catalog: Vec<_> = [
            Logical::None,
            Logical::String,
            Logical::Enum,
            Logical::Json,
            Logical::Bson,
            Logical::Uuid,
            Logical::Float16,
            Logical::Null,
            Logical::Interval,
            Logical::Date,
            Logical::Integer {
                bits: 32,
                signed: false,
            },
            Logical::Decimal {
                precision: 18,
                scale: u8::MAX,
            },
            Logical::Time {
                unit: TimeUnit::Nanos,
                utc: true,
            },
            Logical::Timestamp {
                unit: TimeUnit::Millis,
                utc: false,
            },
            Logical::Timestamp {
                unit: TimeUnit::Seconds,
                utc: false,
            },
            Logical::Other(-2),
        ]
        .into_iter()
        .map(column)
        .collect();
        let mut wire = Vec::new();
        encode_catalog(&mut wire, &catalog);
        assert_eq!(decode_catalog(&mut Cursor::new(&wire)).unwrap(), catalog);
        // A unit past SECONDS is no unit.
        let timestamp = [13, 0, 0, 3, 0, 0, 0, b'a'];
        let at = wire.windows(8).position(|w| w == timestamp).unwrap();
        wire[at + 1] = 4;
        assert!(decode_catalog(&mut Cursor::new(&wire)).is_err());
    }

    /// A CSV's first line may be one title of any length.
    #[test]
    fn the_catalog_carries_a_name_past_64_kib() {
        let column = |name: String| CatalogColumn {
            name,
            kind: ColumnKind::Text,
            physical: PhysicalType::ByteArray,
            type_length: 0,
            logical: Logical::String,
            max_def: 1,
            max_rep: 0,
            null_free: false,
        };
        let catalog = vec![column("a".repeat(70_000)), column("b".into())];
        let mut wire = Vec::new();
        encode_catalog(&mut wire, &catalog);
        assert_eq!(decode_catalog(&mut Cursor::new(&wire)).unwrap(), catalog);
    }
}
