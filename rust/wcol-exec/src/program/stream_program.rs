//! Task programs: opcodes, cursor, catalog encoding.

use wcol_data::catalog::{CatalogColumn, Logical, PhysicalType, TimeUnit};
use wcol_data::error::{WcolError, WcolResult};

use super::codec::{read_u8, LogicalWireError};

/// The first byte of every task program.
pub const PROGRAM_TAG: u8 = 0xFF;
/// Physical page-copy compaction into one Parquet object (ReadAt + WritePort).
pub const OP_PAGE_COMPACT: u8 = 11;
/// One hash partition's reducer (`crate::tasks::reduce`): partials in, its
/// key range's groups out. Opcodes 12, 13 and 16 were the old engine's node, coordinator and
/// reducer programs.
pub const OP_HASH_REDUCER: u8 = 18;
/// The finaliser (`crate::tasks::finalise`): reducers' or scans' partial frames in, the
/// row tail out. 19 is the scan task.
pub const OP_FINALISE: u8 = 20;
/// One scan task (`docs/scan-task.md`): a [`crate::program::ScanProgram`].
pub const OP_SCAN: u8 = 19;
/// One join task (`crate::tasks::join`): one partition of both sides' rows in, joined rows
/// through a scan's output stage out.
pub const OP_JOIN: u8 = 21;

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

    /// The bytes not yet read.
    pub fn rest(&self) -> &'a [u8] {
        &self.bytes[self.at..]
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
        crate::program::codec::exact(count, || item(self))
    }

    /// A logical type as [`encode_logical`] writes it.
    pub fn logical(&mut self) -> WcolResult<Logical> {
        let mut rest = self.rest();
        let logical = read_logical(&mut rest);
        self.at = self.bytes.len() - rest.len();
        logical.map_err(|err| match err {
            LogicalWireError::Invalid(why) => why.into(),
            // It reads bytes and checks them, so its only other failure is their end.
            _ => "truncated plan".into(),
        })
    }

    pub fn catalog(&mut self) -> WcolResult<Vec<CatalogColumn>> {
        use wcol_data::catalog::ColumnKind;
        self.list(|cur| {
            let kind = match cur.u8()? {
                0 => ColumnKind::Number,
                1 => ColumnKind::Text,
                _ => return Err(WcolError::from("column kind is invalid")),
            };
            let physical = PhysicalType::from_code(i32::from_le_bytes(cur.array()?))
                .ok_or_else(|| WcolError::from("column physical type is invalid"))?;
            let type_length = i32::from_le_bytes(cur.array()?);
            let max_def = cur.u8()?;
            let max_rep = cur.u8()?;
            let null_free = match cur.u8()? {
                0 => false,
                1 => true,
                _ => return Err(WcolError::from("column null proof is invalid")),
            };
            let logical = cur.logical()?;
            let name_len = cur.u32()? as usize;
            let name_bytes = cur.bytes(name_len)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| WcolError::from("column name is not utf-8"))?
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
}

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

/// A logical type as [`encode_logical`] writes it, off the front of `cur`.
pub fn read_logical(cur: &mut &[u8]) -> Result<Logical, LogicalWireError> {
    let flag = |byte: u8| match byte {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(LogicalWireError::Invalid("logical type flag is invalid")),
    };
    let unit = |byte: u8| match byte {
        0 => Ok(TimeUnit::Millis),
        1 => Ok(TimeUnit::Micros),
        2 => Ok(TimeUnit::Nanos),
        3 => Ok(TimeUnit::Seconds),
        _ => Err(LogicalWireError::Invalid("time unit is invalid")),
    };
    Ok(match read_u8(cur)? {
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
            bits: read_u8(cur)?,
            signed: flag(read_u8(cur)?)?,
        },
        11 => Logical::Decimal {
            precision: read_u8(cur)?,
            scale: read_u8(cur)?,
        },
        12 => Logical::Time {
            unit: unit(read_u8(cur)?)?,
            utc: flag(read_u8(cur)?)?,
        },
        13 => Logical::Timestamp {
            unit: unit(read_u8(cur)?)?,
            utc: flag(read_u8(cur)?)?,
        },
        14 => Logical::Other(i16::from_le_bytes([read_u8(cur)?, read_u8(cur)?])),
        _ => return Err(LogicalWireError::Invalid("logical type is invalid")),
    })
}

pub fn encode_catalog(out: &mut Vec<u8>, catalog: &[CatalogColumn]) {
    out.extend_from_slice(&(catalog.len() as u32).to_le_bytes());
    for column in catalog {
        let kind = match column.kind {
            wcol_data::catalog::ColumnKind::Number => 0u8,
            wcol_data::catalog::ColumnKind::Text => 1u8,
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

/// A `PROGRAM_TAG` program's one operator: its opcode, and a cursor at its body.
pub fn plan_operator(program: &[u8]) -> WcolResult<(u8, PlanCursor<'_>)> {
    if program.first() != Some(&PROGRAM_TAG) {
        return Err(WcolError::from("a program must start with PROGRAM_TAG"));
    }
    let mut cur = PlanCursor::new(&program[1..]);
    if cur.u32()? != 1 {
        return Err(WcolError::from("a program has exactly one operator"));
    }
    let op = cur.u8()?;
    Ok((op, cur))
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
    use wcol_data::catalog::ColumnKind;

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
        assert_eq!(PlanCursor::new(&wire).catalog().unwrap(), catalog);
        // A unit past SECONDS is no unit.
        let timestamp = [13, 0, 0, 3, 0, 0, 0, b'a'];
        let at = wire.windows(8).position(|w| w == timestamp).unwrap();
        wire[at + 1] = 4;
        assert!(PlanCursor::new(&wire).catalog().is_err());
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
        assert_eq!(PlanCursor::new(&wire).catalog().unwrap(), catalog);
    }
}
