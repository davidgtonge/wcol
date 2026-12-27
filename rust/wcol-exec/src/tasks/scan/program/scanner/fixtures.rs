//! A small scan and catalog for tests of the scanner's sizing and of the scan task: three
//! columns, two row groups read in the order 5, 3.

use crate::tasks::scan::program::ingest::{IngestGroup, IngestGroupChunk};
use wcol_data::catalog::{CatalogColumn, ColumnKind, PhysicalType};
use wcol_parquet::footer::PageRanges;

const SNAPPY: i32 = 1;

pub fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical, max_def| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        logical: wcol_data::catalog::Logical::None,
        max_def,
        max_rep: 0,
        null_free: false,
    };
    vec![
        column("id", ColumnKind::Number, PhysicalType::Int64, 0),
        column("score", ColumnKind::Number, PhysicalType::Double, 1),
        column("url", ColumnKind::Text, PhysicalType::ByteArray, 1),
    ]
}

/// Row groups 5 then 3 (decode order), each reading `url`, whose chunk begins with a
/// dictionary page of 100 bytes, then `id`.
pub fn two_row_groups() -> Vec<IngestGroup> {
    let chunk = |row_group: u32, column: u32, offset: u64, length: u32| IngestGroupChunk {
        column,
        offset,
        codec: SNAPPY,
        length,
        dict_encoded: column == 2,
        uncompressed: std::num::NonZeroU64::new(u64::from(row_group) * 1000 + u64::from(column)),
        encodings: Some(1),
        page_ranges: PageRanges::Believed,
        dictionary_bytes: (column == 2).then_some(100),
        int_range: None,
    };
    vec![
        IngestGroup {
            source: 7,
            row_group: 5,
            rows: 50,
            chunks: vec![chunk(5, 2, 5000, 1000), chunk(5, 0, 4000, 800)],
            deleted: Default::default(),
        },
        IngestGroup {
            source: 7,
            row_group: 3,
            rows: 30,
            chunks: vec![chunk(3, 2, 3000, 800), chunk(3, 0, 2000, 600)],
            deleted: Default::default(),
        },
    ]
}
