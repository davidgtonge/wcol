//! A file as its row groups end: its bytes, and where each chunk is in it.

use compact_parquet_thrift::encode::{ChunkPlace, MAGIC_LEN};

use wcol_data::error::WcolResult;

use super::footer::FileFooter;
use super::pages::Pages;
use super::ParquetSinkColumn;
use crate::codec::Codec;

/// A file's bytes: those encoded and not yet taken, and what its footer needs of the rest.
#[derive(Default)]
pub(super) struct FileOut {
    pub pending: Vec<Vec<u8>>,
    /// Bytes encoded so far.
    len: u64,
    pub footer: FileFooter,
    pub written: Written,
}

/// How much of a file is encoded.
#[derive(Default, PartialEq, Eq)]
pub(super) enum Written {
    #[default]
    Nothing,
    /// The magic, and the row groups so far.
    RowGroups,
    Footer,
}

impl FileOut {
    /// Write the magic, once. A file that has its footer takes no more rows: its sink's
    /// owner ended it, so giving it more is that owner's fault.
    pub fn begin(&mut self) -> WcolResult<()> {
        match self.written {
            Written::Nothing => {
                self.written = Written::RowGroups;
                self.pending.push(b"PAR1".to_vec());
                self.advance(MAGIC_LEN as u64)
            }
            Written::RowGroups => Ok(()),
            Written::Footer => Err("rows after the parquet file's footer".into()),
        }
    }

    fn advance(&mut self, len: u64) -> WcolResult<()> {
        self.len = self.len.checked_add(len).ok_or("file size overflow")?;
        Ok(())
    }

    /// Write a row group of `rows` rows: a chunk of each column's `pages`.
    pub fn write_group(
        &mut self,
        schema: &[ParquetSinkColumn],
        pages: impl Iterator<Item = Pages>,
        rows: usize,
        codec: Codec,
    ) -> WcolResult<()> {
        let mut places = Vec::with_capacity(schema.len());
        for pages in pages {
            // Each column has the rows of the row group, all encoded.
            let Pages::Encoded { pages, place } = pages else {
                return Err("a column of a row group has no pages".into());
            };
            let start = self.len;
            self.advance(place.compressed_size)?;
            // Each is within the chunk, whose end was just checked.
            places.push(ChunkPlace {
                offset: start + place.offset,
                data_page_offset: start + place.data_page_offset,
                dictionary_page_offset: place.dictionary_page_offset.map(|at| start + at),
                ..place
            });
            self.pending.extend(pages);
        }
        let rows = i64::try_from(rows).map_err(|_| "row count overflow")?;
        self.footer.push(schema, codec.code(), rows, &places)
    }

    /// Write the footer.
    pub fn finish(&mut self, schema: &[ParquetSinkColumn]) -> WcolResult<()> {
        for piece in std::mem::take(&mut self.footer).finish(schema)? {
            self.advance(piece.len() as u64)?;
            self.pending.push(piece);
        }
        self.written = Written::Footer;
        Ok(())
    }
}
