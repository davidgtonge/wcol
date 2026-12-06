//! A small fragment and catalog for tests of scanner v2's sizing and of the v2 scan task:
//! three columns, two row groups read in the order 5, 3.

use super::Scan;
use crate::ir::{CatalogColumn, ColumnKind};
use crate::program::types::{DecodeGroup, FetchPiece, LogicalRead, NodeId};
use crate::program::{FragmentTail, NodeFragment};

const SNAPPY: i32 = 1;

pub fn catalog() -> Vec<CatalogColumn> {
    let column = |name: &str, kind, physical, max_def| CatalogColumn {
        name: name.into(),
        kind,
        physical,
        type_length: 0,
        max_def,
        max_rep: 0,
    };
    vec![
        column("id", ColumnKind::Number, 2, 0),
        column("score", ColumnKind::Number, 5, 1),
        column("url", ColumnKind::Text, 6, 1),
    ]
}

fn read(id: u32, row_group: u32, column: u32, offset: u64, length: u64) -> LogicalRead {
    LogicalRead {
        id,
        scan: 0,
        node: NodeId(0),
        object_id: "t".into(),
        row_group,
        column,
        offset,
        length,
        dictionary: false,
        codec: SNAPPY,
        // The same on each of a chunk's reads.
        uncompressed: u64::from(row_group) * 1000 + u64::from(column),
        encodings: Some(1),
        // `url`'s chunks begin with a dictionary page of 100 bytes.
        dictionary_bytes: (column == 2).then_some(100),
        fetch_id: 0,
        pieces: vec![FetchPiece {
            fetch_id: 0,
            fetch_offset: offset,
            read_offset: 0,
            length,
        }],
    }
}

fn group(row_group: u32, rows: u64, reads: &[&LogicalRead]) -> DecodeGroup {
    DecodeGroup {
        object_id: "t".into(),
        row_group,
        rows,
        columns: reads.iter().map(|read| read.column).collect(),
        reads: reads.iter().map(|read| read.id).collect(),
    }
}

fn fragment(decode: Vec<DecodeGroup>, logical_reads: Vec<LogicalRead>) -> NodeFragment {
    NodeFragment {
        node: NodeId(0),
        decode,
        logical_reads,
        fetches: Vec::new(),
        steps: Vec::new(),
        output_op: 0,
        tail: FragmentTail::default(),
        fetch_depth: 8,
        source: 0,
        row_id: None,
        scan: Scan::Engine,
        claim_units: Vec::new(),
        own_units: Vec::new(),
    }
}

/// Row groups 5 then 3 (decode order), each reading `url` as a dictionary read and a data read,
/// and `id`, in that order.
pub fn two_row_groups() -> NodeFragment {
    let dictionary = |id, row_group, offset| LogicalRead {
        dictionary: true,
        ..read(id, row_group, 2, offset, 100)
    };
    let reads = vec![
        dictionary(0, 5, 5000),
        read(1, 5, 2, 5100, 900),
        read(2, 5, 0, 4000, 800),
        dictionary(3, 3, 3000),
        read(4, 3, 2, 3100, 700),
        read(5, 3, 0, 2000, 600),
    ];
    let decode = vec![
        group(5, 50, &[&reads[0], &reads[1], &reads[2]]),
        group(3, 30, &[&reads[3], &reads[4], &reads[5]]),
    ];
    fragment(decode, reads)
}
