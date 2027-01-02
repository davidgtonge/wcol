//! Snappy pages for the files that tests write.

use compact_parquet_thrift::encode::{Codec, EncodeError, SNAPPY};

pub const CODEC: Codec<'static> = Codec::Compressed {
    code: SNAPPY,
    compress: &|body, out| {
        wcol_snappy::compress(body, out, &mut [0; 256]).map_err(|_| EncodeError::OutputFull)
    },
};
