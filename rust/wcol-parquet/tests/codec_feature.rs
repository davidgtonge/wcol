//! gzip and ZSTD chunks decode only with their features. The footer and the sizing functions
//! accept them in every build, so a planner without a decoder can size a scan; without its
//! feature, the scan is refused when it starts, naming the column, row group and codec. A ZSTD
//! chunk reserves the decompressor's stream in every build. Runs in every build.

use std::path::PathBuf;

use wcol_parquet::footer::{self, Footer, Unsupported};
use wcol_parquet::internals::codec::ZSTD_STREAM_BYTES;
use wcol_parquet::{
    footer_budgets, reservation, Codec, Config, Error, Fusion, Scanner, HEADER_BYTES,
};

fn read_footer(name: &str) -> Footer {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let bytes = std::fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    footer::read(metadata, range.start).unwrap()
}

#[test]
fn compressed_chunks_are_sized_in_every_build_and_scanned_with_their_feature() {
    for (name, codec, built, stream) in [
        ("nulls_gzip.parquet", Codec::Gzip, cfg!(feature = "gzip"), 0),
        (
            "nulls_zstd.parquet",
            Codec::Zstd,
            cfg!(feature = "zstd"),
            ZSTD_STREAM_BYTES,
        ),
    ] {
        let footer = read_footer(name);
        assert_eq!(footer.chunk(0, 0).codec, codec.code());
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
        let reserved = reservation(&footer, &config).unwrap();
        assert_eq!(reserved.decompressor, stream, "{codec:?}");
        let scan = Scanner::new(footer, config, Fusion::default());
        if built {
            assert!(scan.is_ok(), "{codec:?}");
        } else {
            let refused = Error::Unsupported {
                column: 0,
                row_group: Some(0),
                why: Unsupported::NotBuilt(codec),
            };
            assert_eq!(scan.err(), Some(refused));
        }
    }
}
