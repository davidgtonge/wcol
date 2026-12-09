//! The row groups and column chunks a node's scan reads, from its fragment.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroupChunk {
    pub column: u32,
    pub offset: u64,
    pub codec: i32,
    pub length: u32,
    /// Parquet column chunk includes a dictionary page (preserve `DictId` in decode).
    pub dict_encoded: bool,
    /// The column chunk's pages once decompressed, headers included: the same on every read of
    /// the chunk. Scanner v2 sizes its page arena from it.
    pub uncompressed: u64,
    /// The encodings the chunk's data pages may use, as scanner v2's footer has them
    /// (`wcol_scanner_v2::footer::Chunk::encodings`): the same on every read of the chunk.
    pub encodings: Option<u64>,
    /// Its chunk's dictionary page's bytes on disk, header included: from the chunk's start to
    /// its first data page; `None` without one. The same on every read of the chunk.
    pub dictionary_bytes: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestGroup {
    pub row_group: u32,
    pub rows: u64,
    pub chunks: Vec<IngestGroupChunk>,
}
