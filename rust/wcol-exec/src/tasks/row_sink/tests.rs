use std::sync::Arc;

use super::*;
use crate::program::native::NativeHost;
use crate::program::types::{KeyOrder, SortKey, SortTarget};
use crate::tasks::scan::program::told::Integers;
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::OwnedColumn;
use wcol_parquet::ParquetSinkColumn;
use wcol_predicate::Literal;

/// A sink holding one Parquet file of ten rows in row groups of four.
fn ended_file() -> RowSink {
    let column = ParquetSinkColumn {
        name: "v".into(),
        optional: false,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    let mut sink = RowSink::parquet(vec![column], ExportFormat::plain(4)).unwrap();
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, (0..10).collect(), vec![1; 10])])
            .unwrap();
    sink.push(batch).unwrap();
    sink.end().unwrap();
    sink
}

/// Every byte the sink holds, its `i`-th write given a port of `room(i)` bytes.
fn drain(sink: &mut RowSink, room: impl Fn(usize) -> usize) -> Vec<u8> {
    let mut file = Vec::new();
    let mut out = vec![0u8; 1 << 16];
    let mut writes = 0;
    while let Some(port) = sink.pending_port() {
        let n = sink.write(port, &mut out[..room(writes)]).unwrap();
        file.extend_from_slice(&out[..n]);
        writes += 1;
        assert!(writes < 100_000, "the file never finished leaving");
    }
    file
}

#[test]
fn a_file_leaves_whole_through_a_port_smaller_than_its_footer() {
    let whole = drain(&mut ended_file(), |_| 1 << 16);
    assert!(whole.starts_with(b"PAR1") && whole.ends_with(b"PAR1"));
    assert_eq!(drain(&mut ended_file(), |_| 16), whole);
}

#[test]
fn a_port_with_no_room_keeps_the_bytes_for_the_next_write() {
    let whole = drain(&mut ended_file(), |_| 1 << 16);
    let mut sink = ended_file();
    assert_eq!(sink.write(0, &mut []).unwrap(), 0);
    assert_eq!(sink.pending_port(), Some(0));
    assert_eq!(drain(&mut sink, |i| if i % 2 == 0 { 0 } else { 64 }), whole);
}

/// A row no frame of the coordinator's slot holds fails the same way on every attempt: the sink
/// keeps the egress's class, not a bare message's.
#[test]
fn a_row_no_frame_holds_keeps_its_class() {
    let long = vec![b'x'; 4096];
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::utf8(
        0,
        vec![0, long.len() as u32],
        long,
        vec![1],
    )])
    .unwrap();
    let mut sink = RowSink::rows(1024);
    let error = sink.push(batch).unwrap_err();
    assert!(
        error.as_str().contains("WCOL can send in one frame"),
        "{error}"
    );
    assert_eq!(error.class(), wcol_data::error::ErrorClass::Refused);
}

#[test]
fn a_partition_column_wcol_cannot_split_on_is_refused() {
    let column = |name: &str, physical: PhysicalType| ParquetSinkColumn {
        name: name.into(),
        optional: false,
        physical,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    };
    // `p` is a DOUBLE, `v` an INT64.
    let columns = vec![
        column("p", PhysicalType::Double),
        column("v", PhysicalType::Int64),
    ];
    let file =
        PartitionedParquetEncode::open(columns, &[0, 1], &[0], config(ExportFormat::plain(4)))
            .unwrap();
    let mut sink = RowSink::Parquet {
        file: ParquetFile::Partitioned(file),
        pieces: VecDeque::new(),
        sent: 0,
    };
    let batch = OwnedWcolBatch::of_columns(vec![
        OwnedColumn::f64(0, vec![1.5], vec![1]),
        OwnedColumn::i64(1, vec![7], vec![1]),
    ])
    .unwrap();
    let error = sink.push(batch).unwrap_err();
    assert!(error.as_str().contains("floating-point"), "{error}");
    assert_eq!(error.class(), wcol_data::error::ErrorClass::Refused);
}

/// The Parquet writer's failures reach the task with the class the writer gave them, from
/// opening the sink and from its rows: a codec it does not write is refused, and a NULL where a
/// table requires a value is the rows' fault.
#[test]
fn a_parquet_sink_keeps_the_writers_class() {
    use crate::tasks::finalise::coordinator::ExportColumn;
    use wcol_data::error::ErrorClass;
    use wcol_parquet::Codec;
    let send = |codec| RowSend::Parquet {
        format: ExportFormat {
            codec,
            ..ExportFormat::plain(4)
        },
        columns: vec![ExportColumn {
            name: "n".into(),
            optional: false,
            physical: PhysicalType::Int64,
            type_length: 0,
            logical: Logical::None,
            field_id: Some(1),
        }],
        partition_columns: Vec::new(),
    };
    let Err(error) = RowSink::open(&send(Codec::Gzip), &[0], &[], 1024) else {
        panic!("the writer has no gzip");
    };
    assert_eq!(
        (error.class(), error.as_str()),
        (
            ErrorClass::Refused,
            "WCOL does not write files compressed with gzip"
        )
    );

    let mut sink = RowSink::open(&send(Codec::Snappy), &[0], &[], 1024).unwrap();
    let batch = OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, vec![0], vec![0])]).unwrap();
    let error = sink.push(batch).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (ErrorClass::BadInput, "null in required column n")
    );
}

/// A hash split sends each row to the partition its key hashes to, every row of a key to one
/// partition.
#[test]
fn a_hash_split_sends_each_key_to_one_partition() {
    use wcol_data::WcolColumn;
    let catalog = vec![CatalogColumn {
        name: "k".into(),
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }];
    let keys: Vec<i64> = (0..200).map(|row| row % 37).collect();
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, keys.clone(), vec![1; 200])]).unwrap();
    let odd = [0xaaaa_aaaa; 7];
    for (selected, rows) in [(None, 200), (Some(&odd[..]), 100)] {
        let send = RowSend::Hash {
            keys: vec![0],
            partitions: 4,
            tells: None,
        };
        let mut sink = RowSink::open(&send, &[0], &catalog, 1 << 16).unwrap();
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        // The last word's rows past the batch are none of its.
        let selected = selected.map(|words| {
            let mut words = words.to_vec();
            mask::clear_tail(&mut words, 200);
            words
        });
        assert_eq!(
            sink.push_selected(&view, selected.as_deref()).unwrap(),
            rows
        );
        sink.end().unwrap();
        let RowSink::Hash { ports, .. } = &mut sink else {
            panic!("a sink by hash");
        };
        let mut seen = Vec::new();
        for (part, port) in ports.iter_mut().enumerate() {
            let mut reader = wcol_data::RowBatchWcsIngress::new();
            reader.feed(&port.egress.drain_to_vec().unwrap()).unwrap();
            for batch in reader.take_batches() {
                let mut columns = Vec::new();
                let view = batch.view_with(&mut columns);
                let WcolColumn::I64 { values, .. } = view.columns[0] else {
                    panic!("an integer column");
                };
                let all: Vec<u32> = (0..batch.row_count() as u32).collect();
                let mut hashes = RowHashes::new(&[0], &catalog).unwrap();
                for &hash in hashes.hash(&view, &all).unwrap() {
                    assert_eq!(route(hash, 4) as usize, part);
                }
                seen.extend(values.iter().map(|key| (key, part)));
            }
        }
        assert_eq!(seen.len(), rows);
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), 37, "each key in one partition: {seen:?}");
    }
}

/// A sink tells of the key of each row it sends, and of none that it was not given to send, or that
/// is NULL.
#[test]
fn a_hash_split_tells_of_the_keys_it_sends() {
    let catalog = [CatalogColumn {
        name: "k".into(),
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }];
    // Its key is its place, and the third's is NULL.
    let present = (0..40).map(|row| u8::from(row != 2)).collect();
    let keys = OwnedColumn::i64(0, (0..40).collect(), present);
    let batch = OwnedWcolBatch::of_columns(vec![keys]).unwrap();
    for (selected, told) in [
        (None, 39),
        (Some([0b1111, 0b1]), 4),
        (Some([0b100, 0]), 0),
        (Some([0, 0]), 0),
    ] {
        let integers = Arc::new(Integers::within(0, 40));
        let send = RowSend::Hash {
            keys: vec![0],
            partitions: 4,
            tells: Some(Told {
                column: 0,
                integers: Arc::clone(&integers),
                host: NativeHost::HERE.unwrap(),
            }),
        };
        let mut sink = RowSink::open(&send, &[0], &catalog, 1 << 16).unwrap();
        let mut columns = Vec::new();
        let view = batch.view_with(&mut columns);
        let selected = selected.as_ref().map(|words| &words[..]);
        sink.push_selected(&view, selected).unwrap();
        assert_eq!(integers.all().count(), told, "{selected:?}");
    }
}

/// Every frame of a part's stream, its end too, names the part: a reader takes a data frame's
/// partition for its source.
#[test]
fn every_frame_of_a_part_names_it() {
    let catalog = [CatalogColumn {
        name: "k".into(),
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        max_def: 1,
        max_rep: 0,
        null_free: false,
    }];
    let by_hash = RowSend::Hash {
        keys: vec![0],
        partitions: 3,
        tells: None,
    };
    let by_range = RowSend::Ranges {
        keys: vec![SortKey {
            target: SortTarget::Column(0),
            order: KeyOrder::ASCENDING,
        }],
        splits: [30, 60].map(|at| vec![Literal::Int(at)]).to_vec(),
    };
    for send in [by_hash, by_range] {
        let mut sink = RowSink::open(&send, &[0], &catalog, 1024).unwrap();
        let batch =
            OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, (0..100).collect(), vec![1; 100])])
                .unwrap();
        sink.push(batch).unwrap();
        sink.end().unwrap();
        let mut frames = vec![0; 3];
        let mut out = [0; 1024];
        while let Some(port) = sink.pending_port() {
            let written = sink.write(port, &mut out).unwrap();
            let mut wire = &out[..written];
            while let Some(header) = wire.first_chunk() {
                let header = wcol_data::wcs_frame::read_header(header).unwrap();
                assert_eq!(header.partition, port);
                frames[port as usize] += 1;
                wire = &wire[header.whole()..];
            }
        }
        assert!(frames.iter().all(|&count| count >= 2), "{frames:?}");
    }
}
