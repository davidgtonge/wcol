//! The scanner's footer of every fixture and the hits subset: its chunks list the encodings their
//! pages use, and the planner's footer plan keeps its chunks in order and each leaf's statistic
//! bounds. Then the same metadata damaged, truncated or with bytes changed, which must be an
//! error or a footer, never a panic.

use std::path::{Path, PathBuf};

use compact_parquet_thrift::parquet::scan_footer;
use wcol_parquet::footer::{self, PageRanges};
use wcol_parquet::footer_plan::{self, leaf_split_hints, plan_footer, Bounds, SplitHint};
use wcol_parquet::internals::page;
use wcol_parquet::internals::page::Kind;
use wcol_parquet::Encoding;

fn files() -> Vec<PathBuf> {
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files: Vec<PathBuf> = [
        here.join("../../tests/fixtures"),
        here.join("tests/fixtures"),
    ]
    .iter()
    .flat_map(|dir| std::fs::read_dir(dir).unwrap())
    .map(|entry| entry.unwrap().path())
    .filter(|path| path.extension().is_some_and(|e| e == "parquet"))
    .collect();
    assert_eq!(files.len(), 8);
    files.push(here.join("../../data/hits_subset_500k.parquet"));
    files
}

/// The file's metadata and where it starts.
fn metadata(bytes: &[u8]) -> (&[u8], u64) {
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    (
        &bytes[range.start as usize..range.end as usize],
        range.start,
    )
}

/// Every data page of every test file uses an encoding its chunk's footer lists, so a planner
/// can size budgets by the encodings the footer gives.
#[test]
fn every_page_uses_an_encoding_its_footer_lists() {
    let (mut pages, mut delta) = (0, 0);
    for path in files() {
        let bytes = std::fs::read(&path).unwrap();
        let (metadata, data_end) = metadata(&bytes);
        let footer = footer::read(metadata, data_end).unwrap();
        for g in 0..footer.row_groups().len() {
            for c in 0..footer.leaves().len() {
                let (chunk, name) = (footer.chunk(g, c), path.display());
                assert!(chunk.encodings.is_some(), "{name} {g} {c}");
                delta += usize::from(chunk.may_use(Encoding::DeltaByteArray));
                let Ok(column) = footer.column_type(g, c) else {
                    continue;
                };
                let (mut at, end) = (chunk.start as usize, (chunk.start + chunk.len) as usize);
                while at < end {
                    let (header, len) = page::header(&bytes[at..end], column).unwrap().unwrap();
                    if let Kind::Data(data) = header.kind {
                        assert!(chunk.may_use(data.encoding), "{name} {g} {c}: {data:?}");
                        pages += 1;
                    }
                    at += len + header.stored;
                }
            }
        }
    }
    assert!(
        pages > 500 && delta > 0,
        "{pages} pages, {delta} chunks with DELTA_BYTE_ARRAY"
    );
}

/// Damaged metadata gives an error or a footer, never a panic, and a footer only if it still
/// keeps every promise `read` makes. Says whether it gave a footer.
fn survives(metadata: &[u8], data_end: u64) -> bool {
    let Ok(footer) = footer::read(metadata, data_end) else {
        return false;
    };
    let columns = footer.leaves().len();
    assert!(columns > 0);
    for group in 0..footer.row_groups().len() {
        for column in 0..columns {
            let chunk = footer.chunk(group, column);
            assert!(chunk.start >= 4 && chunk.start + chunk.len <= data_end);
        }
    }
    footer.rows();
    true
}

/// A footer plan's chunks are in row group and then leaf order, which the planner searches by,
/// and each byte array's split hint is the least and greatest raw statistic of its chunks. A table's
/// over several footers spans theirs.
#[test]
fn footer_plans_keep_chunk_order_and_leaf_split_hints() {
    let mut bounded = 0;
    for path in files() {
        let bytes = std::fs::read(&path).unwrap();
        let (metadata, data_end) = metadata(&bytes);
        let plan = plan_footer(metadata, bytes.len() as u64).unwrap();
        let scanner = footer::read(metadata, data_end).unwrap();
        assert_eq!(plan.rows, scanner.rows());
        let (leaves, row_groups, chunks) = scanner.into_parts();
        assert_eq!(plan.leaves, leaves);
        assert_eq!(plan.row_groups, row_groups);
        assert!(plan.chunks.iter().map(|chunk| chunk.pages).eq(chunks));
        let place = |chunk: &footer_plan::Chunk| (chunk.row_group, chunk.leaf);
        assert!(plan.chunks.windows(2).all(|w| place(&w[0]) < place(&w[1])));
        let leaves = plan.leaves.len();
        let mut min: Vec<Option<&[u8]>> = vec![None; leaves];
        let mut max = min.clone();
        scan_footer(metadata, |info| {
            let leaf = info.index as usize;
            let (least, most) = (info.min_value.or(info.min), info.max_value.or(info.max));
            if let Some(value) = least.filter(|value| !value.is_empty()) {
                min[leaf] = Some(min[leaf].map_or(value, |least| least.min(value)));
            }
            if let Some(value) = most.filter(|value| !value.is_empty()) {
                max[leaf] = Some(max[leaf].map_or(value, |most| most.max(value)));
            }
            Ok(())
        })
        .unwrap();
        for (leaf, hint) in plan.split_hints.iter().enumerate() {
            let what = format!("{} {}", path.display(), plan.leaves[leaf].name);
            if plan.leaves[leaf].physical.is_bytes() {
                let expected = match (min[leaf], max[leaf]) {
                    (None, None) => SplitHint::Unknown,
                    (min, max) => SplitHint::Bytes(Bounds {
                        min: min.map(<[u8]>::to_vec),
                        max: max.map(<[u8]>::to_vec),
                    }),
                };
                assert_eq!(*hint, expected, "{what}");
            }
            bounded += usize::from(*hint != SplitHint::Unknown);
        }

        let mut wider = plan.clone();
        wider.split_hints = vec![
            SplitHint::Bytes(Bounds {
                min: Some(Vec::new()),
                max: None,
            });
            leaves
        ];
        let both = leaf_split_hints(leaves, &[&plan, &wider]);
        for (own, both) in plan.split_hints.iter().zip(&both) {
            if let (SplitHint::Bytes(own), SplitHint::Bytes(both)) = (own, both) {
                assert_eq!((&both.min, &both.max), (&Some(Vec::new()), &own.max));
            }
        }
    }
    assert!(bounded > 40, "{bounded} leaves with split hints");
}

#[test]
fn damaged_footers_are_errors_not_panics() {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for path in files() {
        let bytes = std::fs::read(&path).unwrap();
        let (metadata, data_end) = metadata(&bytes);
        // Every truncation of the fixtures; for the hits subset's larger footer, a sample.
        let step = metadata.len() / 2000 + 1;
        for len in (0..metadata.len()).step_by(step) {
            assert!(footer::read(&metadata[..len], data_end).is_err());
        }
        let (mut damaged, mut read) = (metadata.to_vec(), 0);
        for _ in 0..2000 {
            damaged.copy_from_slice(metadata);
            for _ in 0..1 + next() % 4 {
                let at = next() as usize % damaged.len();
                damaged[at] = next() as u8;
            }
            read += usize::from(survives(&damaged, data_end));
        }
        // Bytes in names and statistics change nothing that is checked: enough to show that
        // the checks on a footer that reads run.
        assert!(
            read > 100,
            "{}: {read} of 2000 damaged footers read",
            path.display()
        );
    }
}

/// Both columns of `corrupt_stats.parquet` are TIMESTAMPs by Parquet.Net, whose ranges are wrong:
/// its plan has none, and its scans are told to believe no page's. Its NULL counts stay. The same
/// footer by another writer is believed.
#[test]
fn a_footer_by_parquet_net_gives_no_timestamp_ranges() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/duckdb/parquet-testing/corrupt_stats.parquet");
    let bytes = std::fs::read(path).unwrap();
    let (metadata, data_end) = metadata(&bytes);
    let writer = |name: &[u8; 11]| {
        let at = metadata.windows(11).position(|w| w == b"Parquet.Net");
        let mut metadata = metadata.to_vec();
        metadata[at.unwrap()..][..11].copy_from_slice(name);
        metadata
    };
    let (other, own) = (writer(b"parquet-cpp"), writer(b"Parquet.Net"));
    for (metadata, believed) in [(own, false), (other, true)] {
        let plan = plan_footer(&metadata, bytes.len() as u64).unwrap();
        assert_eq!(plan.chunks.len(), 2);
        for chunk in &plan.chunks {
            assert_eq!(chunk.int_range.is_some(), believed);
            assert_eq!(chunk.pages.page_ranges == PageRanges::Believed, believed);
            assert!(chunk.null_count.is_some());
        }
        let (.., chunks) = footer::read(&metadata, data_end).unwrap().into_parts();
        assert!(plan.chunks.iter().map(|chunk| chunk.pages).eq(chunks));
    }
}
