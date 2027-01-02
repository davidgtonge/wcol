//! The row groups and column chunks a node's scan reads, from its fragment.

use std::num::NonZeroU64;
use std::sync::Arc;
use wcol_parquet::footer::{Chunk, PageRanges};
use wcol_parquet::footer_plan::Constants;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroupChunk {
    pub column: u32,
    pub offset: u64,
    pub codec: i32,
    pub length: u32,
    /// The column chunk's pages once decompressed, headers included, if its footer says
    /// ([`Chunk::uncompressed`]): the same on every read of the chunk. The scanner sizes its page
    /// arena from it.
    pub uncompressed: Option<NonZeroU64>,
    /// The encodings the chunk's data pages may use, as the scanner's footer has them
    /// (`wcol_parquet::footer::Chunk::encodings`): the same on every read of the chunk.
    pub encodings: Option<u64>,
    /// Its chunk's dictionary page's bytes on disk, header included: from the chunk's start to
    /// its first data page; `None` without one. The same on every read of the chunk.
    pub dictionary_bytes: Option<u64>,
    /// As its footer's reader decided ([`Chunk::page_ranges`]).
    pub page_ranges: PageRanges,
    /// The footer's integer `(min, max)` of the chunk's values, where its scan may skip the
    /// row group by them: a top-k's first key's, which its bound tests
    /// (`ParquetScan::bound`). `None` elsewhere.
    pub int_range: Option<(i64, i64)>,
}

impl IngestGroupChunk {
    /// The read of a column its file lacks ([`wcol_parquet::footer::Chunk::ABSENT`]): the scan
    /// makes its rows, of its group's constant or NULL.
    pub fn absent(column: u32) -> Self {
        let pages = Chunk::ABSENT;
        Self {
            column,
            offset: pages.start,
            codec: pages.codec,
            length: 0,
            uncompressed: pages.uncompressed,
            encodings: pages.encodings,
            dictionary_bytes: pages.dictionary,
            page_ranges: pages.page_ranges,
            int_range: None,
        }
    }

    pub fn is_absent(&self) -> bool {
        self.length == 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroup {
    /// The job source (object) it is in.
    pub source: u16,
    pub row_group: u32,
    pub rows: u64,
    pub chunks: Vec<IngestGroupChunk>,
    /// The rows its table has deleted, by index, ascending: the scan drops them.
    pub deleted: Arc<[u32]>,
    /// What its rows have of the columns its file lacks.
    pub constants: Constants,
}
