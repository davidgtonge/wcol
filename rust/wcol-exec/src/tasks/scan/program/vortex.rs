//! What a scan reads of a Vortex file: where the rows of its columns lie, and the rows it may claim.

use std::ops::Range;
use std::sync::Arc;

use wcol_parquet::Budgets;
use wcol_vortex::{Chunk, Column, Dictionary, Footer, PType, Span, Type};

use super::vec_bytes;
use crate::program::codec::{push_u32, push_var};
use crate::program::cursor::Cursor;
use crate::program::error::Malformed;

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

/// A batch's text is its own, and there are no dictionaries: a scanner lends their values.
pub const BUDGETS: Budgets = Budgets {
    page_bytes: TEXT_BYTES,
    dictionary_bytes: 0,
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
/// of as many values as its rows or its type have.
pub fn values_room(file: &Footer) -> usize {
    const MOST_TEXT: usize = 32 << 20;
    let texts = file.columns.iter().filter(|column| is_text(column.ty));
    let numbers = file.columns.iter().filter_map(|column| {
        let Type::Number(ptype) = column.ty else {
            return None;
        };
        let rows = column.chunks.iter().map(|chunk| chunk.rows).max()?;
        let values = 1_u64.checked_shl(8 * ptype.width() as u32);
        let values = rows.min(values.unwrap_or(u64::MAX));
        Some(usize::try_from(values).map_or(usize::MAX, |n| n.saturating_mul(VALUE_BYTES)))
    });
    let text = (texts.count() * 4 * TEXT_BYTES).min(MOST_TEXT);
    numbers.fold(text, usize::saturating_add)
}

pub fn is_text(ty: Type) -> bool {
    matches!(ty, Type::Utf8 | Type::Binary)
}

const PTYPES: [PType; 11] = [
    PType::U8,
    PType::U16,
    PType::U32,
    PType::U64,
    PType::I8,
    PType::I16,
    PType::I32,
    PType::I64,
    PType::F16,
    PType::F32,
    PType::F64,
];

fn push_ptype(out: &mut Vec<u8>, ptype: PType) {
    out.push(ptype as u8);
}

fn read_ptype(cur: &mut Cursor<'_>) -> Result<PType, Malformed> {
    cur.tag(&PTYPES, "Vortex number type")
}

fn push_text(out: &mut Vec<u8>, text: &str) {
    push_u32(out, text.len() as u32);
    out.extend_from_slice(text.as_bytes());
}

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
    push_text(out, &column.name);
    match column.ty {
        Type::Bool => out.push(0),
        Type::Utf8 => out.push(1),
        Type::Binary => out.push(2),
        Type::Number(ptype) => {
            out.push(3);
            push_ptype(out, ptype);
        }
    }
    out.push(u8::from(column.nullable));
    push_var(out, column.chunks.len() as u64);
    for chunk in &column.chunks {
        push_var(out, chunk.rows);
        push_span(out, chunk.segment);
        // One more than its place, and 0 for none.
        push_var(out, chunk.dictionary.map_or(0, |of| u64::from(of) + 1));
    }
    push_var(out, column.dictionaries.len() as u64);
    for dictionary in &column.dictionaries {
        push_span(out, dictionary.segment);
        push_var(out, dictionary.len);
        push_ptype(out, dictionary.codes);
    }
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
            tag => return crate::program::error::unknown("Vortex column type", tag),
        },
        nullable: cur.flag("whether a Vortex column has NULLs")?,
        chunks: cur.var_list(|cur| {
            Ok(Chunk {
                rows: cur.var()?,
                segment: read_span(cur)?,
                dictionary: cur.var_u32()?.checked_sub(1),
            })
        })?,
        dictionaries: cur.var_list(|cur| {
            Ok(Dictionary {
                segment: read_span(cur)?,
                len: cur.var()?,
                codes: read_ptype(cur)?,
            })
        })?,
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
        push_var(out, self.file.columns.len() as u64);
        for column in &self.file.columns {
            push_column(out, column);
        }
        push_var(out, self.file.arrays.len() as u64);
        for id in &self.file.arrays {
            push_text(out, id);
        }
        push_var(out, self.splits.len() as u64);
        for split in &self.splits {
            push_var(out, split.start);
            push_var(out, split.end);
        }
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

    #[test]
    fn an_input_reads_back_as_it_was_written() {
        let segment = |offset, len| Span { offset, len };
        let column = |id, ty| Column {
            id,
            name: format!("c{id}"),
            ty,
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
        };
        let numbers = PTYPES.map(Type::Number);
        let types = [Type::Bool, Type::Utf8, Type::Binary];
        let columns = types.into_iter().chain(numbers).zip(0..);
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
}
