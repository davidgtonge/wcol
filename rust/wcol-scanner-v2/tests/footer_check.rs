//! v2's footer against the engine's footer plan, on every fixture and the hits subset: the same
//! columns, row groups, rows and chunk ranges, and the same column types. Then the same
//! metadata damaged, truncated or with bytes changed, which must be an error or a footer, never
//! a panic.

// Only the file loader and its column types are used here; the rest serves the oracle tests.
#[allow(dead_code)]
#[path = "oracle/engine.rs"]
mod engine;

use std::path::{Path, PathBuf};

use wcol_scanner_v2::encoding::Encoding;
use wcol_scanner_v2::footer::{self, Footer};
use wcol_scanner_v2::page::{self, Kind};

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
    assert_eq!(files.len(), 7);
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

fn check(path: &Path) {
    let file = engine::open(path).unwrap();
    let (metadata, data_end) = metadata(&file.bytes);
    let footer: Footer = footer::read(metadata, data_end).unwrap();
    let plan = &file.plan;
    let name = path.display();
    let names: Vec<_> = footer.columns.iter().map(|c| c.name.as_str()).collect();
    let leaves: Vec<_> = plan.leaves.iter().map(|l| l.name.as_str()).collect();
    assert_eq!(names, leaves, "{name}");
    assert_eq!(footer.rows(), u64::try_from(plan.rows).unwrap(), "{name}");
    assert_eq!(
        plan.chunks.len(),
        footer.row_groups.len() * leaves.len(),
        "{name}"
    );
    for chunk in &plan.chunks {
        let (group, column) = (chunk.row_group as usize, chunk.leaf as usize);
        let ours = footer.chunk(group, column);
        let theirs = (chunk.start, chunk.compressed_size, chunk.uncompressed_size);
        assert_eq!(
            (ours.start, ours.len, ours.uncompressed),
            theirs,
            "{name} {group} {column}"
        );
        assert_eq!(
            footer.row_groups[group], chunk.rows as u64,
            "{name} {group}"
        );
        let column_type = footer.column_type(group, column);
        assert_eq!(
            column_type,
            Ok(file.column_type(chunk)),
            "{name} {group} {column}"
        );
    }
}

#[test]
fn every_footer_matches_the_engine() {
    for path in files() {
        check(&path);
    }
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
        for g in 0..footer.row_groups.len() {
            for c in 0..footer.columns.len() {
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
    let columns = footer.columns.len();
    assert!(columns > 0);
    for group in 0..footer.row_groups.len() {
        for column in 0..columns {
            let chunk = footer.chunk(group, column);
            assert!(chunk.start >= 4 && chunk.start + chunk.len <= data_end);
        }
    }
    footer.rows();
    true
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
