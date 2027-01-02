//! What a scan reads of a Vortex file: where the rows of its columns lie, and the rows it may claim.

use std::ops::Range;
use std::sync::Arc;

use wcol_data::catalog::PhysicalType;
use wcol_parquet::{Budgets, FusionPlan};
use wcol_predicate::Predicate;
use wcol_vortex::{Chunk, Column, Dictionary, Footer, PType, Span, Type, Zones};

use super::vec_bytes;
use crate::program::codec::{push_option, push_str, push_var, push_var_list};
use crate::program::cursor::Cursor;
use crate::program::error::{unknown, Malformed};
use crate::program::stream_program::{decode_logical, encode_logical};
use crate::program::tagged;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VortexInput {
    /// The job source (object) it is.
    pub source: u16,
    /// The columns it lends, ascending, and no others of the file's.
    pub file: Arc<Footer>,
    /// All of the file's rows, in order. A claim unit names splits by their place here.
    pub splits: Vec<Range<u64>>,
    /// The most its scanner may hold.
    pub memory_bytes: u64,
}

/// The most text a batch holds in one column, and so the longest value read.
pub const TEXT_BYTES: usize = 2 << 20;

/// A batch's text is its own. Of a dictionary larger than this the values are lent: the default
/// writer's are seldom as large.
pub const BUDGETS: Budgets = Budgets {
    page_bytes: TEXT_BYTES,
    dictionary_bytes: 2 << 20,
    string_bytes: 1 << 20,
};

/// The rows a batch has room for, unless its columns are many: a writer's chunks are multiples of
/// as many, and halves of it divide them too, so few batches are cut short by a chunk's end.
const BATCH_ROWS: u32 = 8192;
const FEWEST_ROWS: u32 = 1024;
/// About the most a batch's values take. More would leave the cache before they are used.
const BATCH_BYTES: usize = 2 << 20;
const VALUE_BYTES: usize = size_of::<i64>() + size_of::<u8>();

/// The rows of a batch of `columns` columns, at most `most`.
pub fn batch_rows(columns: usize, most: u32) -> u32 {
    let mut rows = BATCH_ROWS;
    while rows > FEWEST_ROWS && rows as usize * columns * VALUE_BYTES > BATCH_BYTES {
        rows /= 2;
    }
    most.min(rows)
}

/// The room a scan of `file` is given for what its footer does not tell: in each text column a
/// batch's text and a dictionary's, and in each of numbers the dictionary that a segment may hold,
/// of as many values as its rows or its type have. And for its zone maps twice what they take, as
/// the scanner gives them half of its room at most.
pub fn values_room(file: &Footer) -> usize {
    const MOST_TEXT: usize = 32 << 20;
    let (mut text, mut numbers) = (0, 0_usize);
    for column in &file.columns {
        let zones = column.zones.map_or(0, |zones| zones.held_bytes(column.ty));
        numbers = numbers.saturating_add(zones.saturating_mul(2));
        match column.ty {
            Type::Utf8 | Type::Binary => text += text_room(column),
            Type::Number(ptype) => {
                let rows = column.chunks.iter().map(|chunk| chunk.rows).max();
                let values = 1_u64.checked_shl(8 * ptype.width() as u32);
                let values = rows.unwrap_or(0).min(values.unwrap_or(u64::MAX));
                let values = usize::try_from(values).unwrap_or(usize::MAX);
                numbers = numbers.saturating_add(values.saturating_mul(VALUE_BYTES));
            }
            Type::Bool => {}
        }
    }
    numbers.saturating_add(text.min(MOST_TEXT))
}

/// A segment's text is seldom over 16 times its size, and where it is, as in a run of one long
/// value, a batch has fewer rows.
fn text_room(column: &Column) -> usize {
    const LEAST: usize = 1 << 20;
    const MOST: usize = 4 * TEXT_BYTES;
    let chunks = column.chunks.iter().map(|chunk| chunk.segment.len);
    let dictionaries = column.dictionaries.iter().map(|of| of.segment.len);
    let segment = chunks.chain(dictionaries).max().unwrap_or(0) as usize;
    segment.saturating_mul(16).clamp(LEAST, MOST)
}

/// A Vortex scanner runs every predicate that a kernel tests.
pub fn plan_fusion(specs: &[Predicate], physical: &[PhysicalType]) -> FusionPlan {
    let mut plan = FusionPlan::default();
    for (i, spec) in specs.iter().enumerate() {
        match wcol_predicate::compile([spec], physical) {
            Some(_) => plan.accepted.push(spec.clone()),
            None => plan.residual.push(i),
        }
    }
    plan
}

pub fn is_text(ty: Type) -> bool {
    matches!(ty, Type::Utf8 | Type::Binary)
}

tagged!(push_ptype, read_ptype: PType, "Vortex number type" {
    0 => PType::U8,
    1 => PType::U16,
    2 => PType::U32,
    3 => PType::U64,
    4 => PType::I8,
    5 => PType::I16,
    6 => PType::I32,
    7 => PType::I64,
    8 => PType::F16,
    9 => PType::F32,
    10 => PType::F64,
});

fn push_span(out: &mut Vec<u8>, span: Span) {
    push_var(out, span.offset);
    push_var(out, u64::from(span.len));
}

fn read_span(cur: &mut Cursor<'_>) -> Result<Span, Malformed> {
    Ok(Span {
        offset: cur.var()?,
        len: cur.var_u32()?,
    })
}

fn push_column(out: &mut Vec<u8>, column: &Column) {
    push_var(out, u64::from(column.id));
    push_str(out, &column.name);
    match column.ty {
        Type::Bool => out.push(0),
        Type::Utf8 => out.push(1),
        Type::Binary => out.push(2),
        Type::Number(ptype) => {
            out.push(3);
            push_ptype(out, ptype);
        }
    }
    encode_logical(out, column.logical);
    out.push(u8::from(column.nullable));
    push_var_list(out, &column.chunks, |chunk, out| {
        push_var(out, chunk.rows);
        push_span(out, chunk.segment);
        push_option(out, chunk.dictionary, |out, of| {
            push_var(out, u64::from(of))
        });
    });
    push_var_list(out, &column.dictionaries, |dictionary, out| {
        push_span(out, dictionary.segment);
        push_var(out, dictionary.len);
        push_ptype(out, dictionary.codes);
    });
    push_option(out, column.zones, |out, zones| {
        push_span(out, zones.segment);
        push_var(out, u64::from(zones.rows));
        out.extend([zones.columns, zones.min, zones.max]);
    });
}

fn read_zones(cur: &mut Cursor<'_>) -> Result<Zones, Malformed> {
    Ok(Zones {
        segment: read_span(cur)?,
        rows: cur.var_u32()?,
        columns: cur.u8()?,
        min: cur.u8()?,
        max: cur.u8()?,
    })
}

fn read_column(cur: &mut Cursor<'_>) -> Result<Column, Malformed> {
    Ok(Column {
        id: cur.var_u32()?,
        name: cur.text()?,
        ty: match cur.u8()? {
            0 => Type::Bool,
            1 => Type::Utf8,
            2 => Type::Binary,
            3 => Type::Number(read_ptype(cur)?),
            tag => return unknown("Vortex column type", tag),
        },
        logical: decode_logical(cur)?,
        nullable: cur.flag("whether a Vortex column has NULLs")?,
        chunks: cur.var_list(|cur| {
            Ok(Chunk {
                rows: cur.var()?,
                segment: read_span(cur)?,
                dictionary: cur
                    .option("whether a Vortex chunk has a dictionary", Cursor::var_u32)?,
            })
        })?,
        dictionaries: cur.var_list(|cur| {
            Ok(Dictionary {
                segment: read_span(cur)?,
                len: cur.var()?,
                codes: read_ptype(cur)?,
            })
        })?,
        zones: cur.option("whether a Vortex column has a zone map", read_zones)?,
    })
}

impl VortexInput {
    pub fn columns(&self) -> Vec<u32> {
        self.file.columns.iter().map(|column| column.id).collect()
    }

    pub(super) fn heap_bytes(&self) -> usize {
        let column = |column: &Column| {
            column.name.len() + vec_bytes(&column.chunks) + vec_bytes(&column.dictionaries)
        };
        size_of::<Footer>()
            + vec_bytes(&self.file.columns)
            + self.file.columns.iter().map(column).sum::<usize>()
            + vec_bytes(&self.file.arrays)
            + self.file.arrays.iter().map(String::len).sum::<usize>()
            + vec_bytes(&self.splits)
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        push_var(out, u64::from(self.source));
        push_var(out, self.file.rows);
        push_var_list(out, &self.file.columns, |column, out| {
            push_column(out, column)
        });
        push_var_list(out, &self.file.arrays, |id, out| push_str(out, id));
        push_var_list(out, &self.splits, |split, out| {
            push_var(out, split.start);
            push_var(out, split.end);
        });
        push_var(out, self.memory_bytes);
    }

    pub(super) fn decode(cur: &mut Cursor<'_>) -> Result<Self, Malformed> {
        Ok(Self {
            source: super::read_source(cur)?,
            file: Arc::new(Footer {
                rows: cur.var()?,
                columns: cur.var_list(read_column)?,
                arrays: cur.var_list(Cursor::text)?,
            }),
            splits: cur.var_list(|cur| Ok(cur.var()?..cur.var()?))?,
            memory_bytes: cur.var()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::catalog::Logical;

    #[test]
    fn an_input_reads_back_as_it_was_written() {
        let segment = |offset, len| Span { offset, len };
        let column = |id, ty| Column {
            id,
            name: format!("c{id}"),
            ty,
            logical: match id % 2 {
                0 => Logical::Decimal {
                    precision: 9,
                    scale: 2,
                },
                _ => Logical::None,
            },
            nullable: id % 2 == 0,
            chunks: vec![
                Chunk {
                    rows: 8192,
                    segment: segment(4, 1 << 20),
                    dictionary: None,
                },
                Chunk {
                    rows: u64::MAX,
                    segment: segment(u64::MAX, u32::MAX),
                    dictionary: Some(1),
                },
            ],
            dictionaries: vec![Dictionary {
                segment: segment(9, 0),
                len: 70_000,
                codes: PType::U16,
            }],
            zones: (id % 3 == 0).then_some(Zones {
                segment: segment(700, 2332),
                rows: 8192,
                columns: 3,
                min: 1,
                max: 0,
            }),
        };
        let numbers = (0..11).map(|tag| read_ptype(&mut Cursor::new(&[tag])).unwrap());
        let types = [Type::Bool, Type::Utf8, Type::Binary];
        let columns = types.into_iter().chain(numbers.map(Type::Number)).zip(0..);
        let input = VortexInput {
            source: 3,
            file: Arc::new(Footer {
                rows: 1 << 40,
                columns: columns.map(|(ty, id)| column(id, ty)).collect(),
                arrays: vec!["vortex.dict".to_owned(), String::new()],
            }),
            splits: vec![0..131_072, 131_072..1 << 40],
            memory_bytes: 60 << 20,
        };
        let mut wire = Vec::new();
        input.encode(&mut wire);
        let mut left = Cursor::new(&wire);
        assert_eq!(VortexInput::decode(&mut left).unwrap(), input);
        assert!(left.exhausted());
        for cut in 0..wire.len() {
            let short = VortexInput::decode(&mut Cursor::new(&wire[..cut]));
            assert!(short.is_err(), "{cut}");
        }
    }

    #[test]
    fn a_batch_of_many_columns_has_fewer_rows() {
        assert_eq!(batch_rows(0, 32_768), 8192);
        assert_eq!(batch_rows(28, 32_768), 8192);
        assert_eq!(batch_rows(105, 32_768), 2048);
        assert_eq!(batch_rows(10_000, 32_768), 1024);
        assert_eq!(batch_rows(1, 100), 100);
    }

    /// A segment's dictionary is in no footer: its size is that of its rows, or of its type.
    #[test]
    fn numbers_have_room_for_a_dictionary() {
        let column = |ty, rows| Column {
            id: 0,
            name: "c".to_owned(),
            ty,
            logical: Logical::None,
            nullable: false,
            chunks: vec![Chunk {
                rows,
                segment: Span { offset: 0, len: 1 },
                dictionary: None,
            }],
            dictionaries: Vec::new(),
            zones: None,
        };
        let room = |columns| {
            values_room(&Footer {
                rows: 1 << 17,
                columns,
                arrays: Vec::new(),
            })
        };
        let long = column(Type::Number(PType::I64), 1 << 17);
        let short = column(Type::Number(PType::U16), 1 << 17);
        let text = column(Type::Utf8, 1 << 17);
        assert_eq!(room(vec![long.clone()]), (1 << 17) * VALUE_BYTES);
        assert_eq!(room(vec![short]), (1 << 16) * VALUE_BYTES);
        assert_eq!(
            room(vec![text.clone(), long]),
            room(vec![text]) + (1 << 17) * VALUE_BYTES
        );
        assert_eq!(room(vec![column(Type::Bool, 9)]), 0);
    }
}
