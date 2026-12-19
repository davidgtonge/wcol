//! gzip chunks decode only with the `gzip` feature. The footer and the sizing functions accept
//! them in every build, so a planner without gzip can size a scan; without the feature, the
//! scan is refused when it starts, naming the column, row group and codec. Runs in both builds.

use std::path::PathBuf;

use wcol_parquet::codec::Codec;
use wcol_parquet::footer;
use wcol_parquet::footer::Unsupported;
use wcol_parquet::{bytes_for, footer_budgets, Config, Error, Scanner, HEADER_BYTES};

#[test]
fn gzip_chunks_are_sized_in_every_build_and_scanned_exactly_with_the_feature() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/nulls_gzip.parquet");
    let bytes = std::fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let footer = footer::read(metadata, range.start).unwrap();

    assert_eq!(footer.chunk(0, 0).codec, Codec::Gzip.code());
    let budgets = footer_budgets(&footer, &[0]).unwrap();
    let config = Config {
        columns: vec![0],
        batch_rows: 1024,
        page_bytes: budgets.page_bytes,
        dictionary_bytes: budgets.dictionary_bytes,
        string_bytes: budgets.string_bytes,
        window: 2,
        ahead: 1,
        read_bytes: 1 << 16,
        gap_bytes: 0,
        header_bytes: HEADER_BYTES,
        queued_row_groups: 2,
    };
    assert!(bytes_for(&footer, &config).is_ok());
    let scan = Scanner::new(footer, config);
    if cfg!(feature = "gzip") {
        assert!(scan.is_ok());
    } else {
        let refused = Error::Unsupported {
            column: 0,
            row_group: Some(0),
            why: Unsupported::NotBuilt(Codec::Gzip),
        };
        assert_eq!(scan.err(), Some(refused));
    }
}
