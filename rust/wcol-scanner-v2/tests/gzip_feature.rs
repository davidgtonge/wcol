//! gzip chunks decode only with the `gzip` feature: without it, a scan of one is refused when
//! it opens, naming the column, row group and codec. Runs in both builds.

use std::path::PathBuf;

use wcol_scanner_v2::codec::Codec;
use wcol_scanner_v2::footer::{self, Unsupported};
use wcol_scanner_v2::{footer_budgets, Error};

#[test]
fn gzip_chunks_are_supported_exactly_with_the_feature() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/nulls_gzip.parquet");
    let bytes = std::fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let footer = footer::read(metadata, range.start).unwrap();

    let (codec, budgets) = (footer.chunk(0, 0).codec, footer_budgets(&footer, &[0]));
    // GZIP's code: `Some(Codec::Gzip)` with the feature, `None` without it.
    assert_eq!(codec.ok(), Codec::from_code(2));
    if cfg!(feature = "gzip") {
        assert!(budgets.is_ok());
    } else {
        assert_eq!(codec, Err(Unsupported::Codec(2)));
        let refused = Error::Unsupported {
            column: 0,
            row_group: Some(0),
            why: Unsupported::Codec(2),
        };
        assert_eq!(budgets, Err(refused));
    }
}
