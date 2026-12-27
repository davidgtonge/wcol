//! The Parquet concat's page-copy program ([`OP_PAGE_COMPACT`]): which column chunks to copy,
//! from which input, in output order. The planner encodes it; the page-copy task
//! (`crate::tasks::page_copy`) decodes and runs it.

use crate::program::cursor::Cursor;
use crate::program::error::{Malformed, ProgramKind};
use crate::program::stream_program::{
    decode_catalog, encode_catalog, plan_header, OP_PAGE_COMPACT,
};
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_parquet::codec::Codec;

/// The most inputs one copy reads: the host opens a reader for each.
pub const MAX_COPY_INPUTS: usize = 256;

/// Every input's row groups, copied whole into one file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageCopyProgram {
    /// The files read; a row group's `input` is the host's read source for one of them.
    pub inputs: usize,
    /// The schema's leaves, which every input shares.
    pub columns: Vec<CatalogColumn>,
    /// What every chunk's pages are compressed with.
    pub codec: Codec,
    /// The output's row groups, in order.
    pub row_groups: Vec<CopiedRowGroup>,
}

/// One input row group: a chunk per column, in schema order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopiedRowGroup {
    pub input: u16,
    pub rows: i64,
    pub chunks: Vec<CopiedChunk>,
}

/// Where a column chunk's pages lie in its input, and their sizes for the footer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CopiedChunk {
    pub start: u64,
    /// The bytes its dictionary page takes before its data pages, or 0 where it has none.
    pub dictionary: u64,
    pub compressed: u64,
    /// 0 where its input's footer does not say, as the copy's then does not either.
    pub uncompressed: u64,
}

const PAGE_COPY_WIRE_VERSION: u8 = 1;

pub fn encode_page_copy(program: &PageCopyProgram) -> WcolResult<Vec<u8>> {
    check(program)?;
    let mut out = plan_header(OP_PAGE_COMPACT, PAGE_COPY_WIRE_VERSION);
    out.extend_from_slice(&(program.inputs as u32).to_le_bytes());
    encode_catalog(&mut out, &program.columns);
    out.extend_from_slice(&(program.codec.code() as u32).to_le_bytes());
    out.extend_from_slice(&(program.row_groups.len() as u32).to_le_bytes());
    for group in &program.row_groups {
        out.extend_from_slice(&group.input.to_le_bytes());
        out.extend_from_slice(&group.rows.to_le_bytes());
        for chunk in &group.chunks {
            let sizes = [chunk.dictionary, chunk.compressed, chunk.uncompressed];
            for value in [chunk.start].into_iter().chain(sizes) {
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
    }
    Ok(out)
}

/// The program after its opcode, checked as [`encode_page_copy`] checks it.
pub fn decode_page_copy(cur: &mut Cursor<'_>) -> WcolResult<PageCopyProgram> {
    let program = read_program(cur).map_err(|why| ProgramKind::PageCopy.malformed(why))?;
    check(&program)?;
    Ok(program)
}

fn read_program(cur: &mut Cursor<'_>) -> Result<PageCopyProgram, Malformed> {
    cur.version(PAGE_COPY_WIRE_VERSION)?;
    let inputs = cur.u32()? as usize;
    let columns = decode_catalog(cur)?;
    let codec = Codec::from_code(cur.i32()?).ok_or(Malformed::Invalid("codec is unknown"))?;
    let row_groups = cur.list(|cur| {
        let input = cur.u16()?;
        let rows = cur.i64()?;
        let chunks = (0..columns.len())
            .map(|_| {
                Ok(CopiedChunk {
                    start: cur.u64()?,
                    dictionary: cur.u64()?,
                    compressed: cur.u64()?,
                    uncompressed: cur.u64()?,
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(CopiedRowGroup {
            input,
            rows,
            chunks,
        })
    })?;
    cur.end()?;
    Ok(PageCopyProgram {
        inputs,
        columns,
        codec,
        row_groups,
    })
}

/// What the copy relies on: inputs the host can open, a schema, and row groups that each name
/// an input, hold a chunk per column, and end where a `u64` can say, past their dictionaries.
fn check(program: &PageCopyProgram) -> WcolResult<()> {
    if !(1..=MAX_COPY_INPUTS).contains(&program.inputs) {
        return Err(WcolError::from(format!(
            "a page copy reads 1 to {MAX_COPY_INPUTS} inputs, not {}",
            program.inputs
        )));
    }
    // Inputs of no rows may have no row groups: neither then has the copy.
    if program.columns.is_empty() {
        return Err(WcolError::from("a page copy needs columns"));
    }
    let ends = |chunk: &CopiedChunk| {
        chunk.start.checked_add(chunk.compressed).is_some() && chunk.dictionary <= chunk.compressed
    };
    let malformed = |group: &CopiedRowGroup| {
        usize::from(group.input) >= program.inputs
            || group.rows < 0
            || group.chunks.len() != program.columns.len()
            || !group.chunks.iter().all(ends)
    };
    match program.row_groups.iter().position(malformed) {
        Some(at) => Err(WcolError::from(format!(
            "page copy row group {at} is malformed"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::program::error::tests::{assert_refuses_damage, assert_refuses_version};
    use crate::program::stream_program::plan_operator;

    fn program(inputs: usize, input: u16) -> PageCopyProgram {
        PageCopyProgram {
            inputs,
            columns: vec![CatalogColumn {
                name: "v".into(),
                physical: wcol_data::catalog::PhysicalType::Int64,
                type_length: 0,
                logical: wcol_data::catalog::Logical::None,
                max_def: 0,
                max_rep: 0,
                null_free: false,
            }],
            codec: Codec::Uncompressed,
            row_groups: vec![CopiedRowGroup {
                input,
                rows: 4,
                chunks: vec![CopiedChunk {
                    start: 4,
                    dictionary: 20,
                    compressed: 60,
                    uncompressed: 60,
                }],
            }],
        }
    }

    #[test]
    fn a_page_copy_decodes_as_it_was_encoded() {
        let program = program(2, 1);
        let wire = encode_page_copy(&program).unwrap();
        let decoded = decode_page_copy(&mut Cursor::new(&wire[6..])).unwrap();
        assert_eq!(decoded, program);
        let decode = |bytes: &[u8]| decode_page_copy(&mut plan_operator(bytes)?.1);
        assert_refuses_damage("page copy", &wire, decode);
        assert_refuses_version("page copy program", &wire, decode);
    }

    #[test]
    fn a_row_group_must_name_an_input() {
        assert!(encode_page_copy(&program(1, 1)).is_err());
        assert!(encode_page_copy(&program(MAX_COPY_INPUTS + 1, 0)).is_err());
    }
}
