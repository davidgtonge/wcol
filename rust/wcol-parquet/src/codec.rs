//! Page compression: the codecs the scanner decodes, and decompression into the caller's page
//! buffer. Snappy is `wcol-snappy`'s.
//!
//! A page's stored bytes may arrive in pieces of any size, as reads complete:
//! [`Decompressor::feed`] takes each in turn, keeping between pieces only a few bytes of an
//! element or header the piece cut. No compressed page is ever held whole.
//!
//! [`Codec`] holds only codecs the scanner decodes in some build, so a footer describes a gzip
//! or ZSTD chunk whatever the build, and a planner without their decoders can size its scan.
//! Every other codec is rejected where its code is read. gzip decodes only with the `gzip`
//! feature, and ZSTD only with `zstd`: without it, [`Codec::decodes`] is false, and a scan of
//! such a chunk is refused when it starts, so it never reaches a [`Decompressor`].

use wcol_snappy::DecompressError;

use crate::{Error, Malformed};

#[cfg(feature = "gzip")]
mod gzip;
#[cfg(feature = "zstd")]
mod zstd;

/// A column chunk's compression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Uncompressed,
    Snappy,
    Gzip,
    Zstd,
}

impl std::fmt::Display for Codec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Uncompressed => "no codec",
            Self::Snappy => "Snappy",
            Self::Gzip => "gzip",
            Self::Zstd => "ZSTD",
        })
    }
}

impl Codec {
    /// `None` for a code the scanner decodes in no build: LZO (3), BROTLI (4), LZ4 (5), LZ4_RAW
    /// (7), or none at all.
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Uncompressed),
            1 => Some(Self::Snappy),
            2 => Some(Self::Gzip),
            6 => Some(Self::Zstd),
            _ => None,
        }
    }

    /// Its Thrift code.
    pub fn code(self) -> i32 {
        match self {
            Self::Uncompressed => 0,
            Self::Snappy => 1,
            Self::Gzip => 2,
            Self::Zstd => 6,
        }
    }

    /// The most bytes `compressed` bytes of a page can decompress to, or `None` if no useful
    /// bound is known. Snappy's densest element is a copy of 64 bytes in 3; deflate's matches
    /// expand over a thousand times, and ZSTD's blocks of repeats more, so a bound would be no
    /// use.
    pub fn most_decompressed(self, compressed: u64) -> Option<u64> {
        match self {
            Self::Uncompressed => Some(compressed),
            Self::Snappy => Some(compressed.saturating_mul(64).div_ceil(3)),
            Self::Gzip | Self::Zstd => None,
        }
    }

    /// Whether this build decodes it: gzip only with the `gzip` feature, ZSTD with `zstd`.
    pub fn decodes(self) -> bool {
        match self {
            Self::Uncompressed | Self::Snappy => true,
            Self::Gzip => cfg!(feature = "gzip"),
            Self::Zstd => cfg!(feature = "zstd"),
        }
    }
}

/// A ZSTD stream's state, allocated once for a scan with ZSTD chunks: libzstd's decompression
/// context (95,968 bytes in libzstd 1.6.0, 95,808 on wasm32) and one block of input (128 KiB),
/// where a block cut between pieces is gathered, with room for the context to grow in later
/// versions. A test checks that libzstd needs no more.
pub const ZSTD_STREAM_BYTES: usize = 232 << 10;

/// A page being decompressed from its stored bytes, given in pieces of any size, in order:
/// what it keeps between pieces, and, with the `gzip` feature, the gzip decoder's tables
/// (10.5 KB), held by value so that decompressing never allocates; with `zstd`, for a scan of
/// ZSTD chunks, a ZSTD stream ([`ZSTD_STREAM_BYTES`]), allocated when it is made. One page at a
/// time. The default decompresses every codec but ZSTD.
#[derive(Default)]
pub struct Decompressor {
    #[cfg(feature = "gzip")]
    inflate: miniz_oxide::inflate::core::DecompressorOxide,
    #[cfg(feature = "zstd")]
    zstd: Option<zstd::Stream>,
    stage: Stage,
    /// Bytes of the page written. A Snappy block counts its own.
    written: usize,
    #[cfg(feature = "gzip")]
    held: gzip::Held,
}

/// Where decompression is in its page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Stage {
    /// No page started.
    #[default]
    Idle,
    Copy,
    Snappy(wcol_snappy::Decoder),
    #[cfg(feature = "gzip")]
    Gzip(gzip::Stage),
    #[cfg(feature = "zstd")]
    Zstd(zstd::Frame),
}

impl Decompressor {
    /// The bytes [`Self::new`] allocates for chunks of `codecs`: a ZSTD stream's if they include
    /// ZSTD, and none otherwise.
    pub fn bytes_for(codecs: impl IntoIterator<Item = Codec>) -> usize {
        match codecs.into_iter().any(|codec| codec == Codec::Zstd) {
            true => ZSTD_STREAM_BYTES,
            false => 0,
        }
    }

    /// One for chunks of `codecs`, which this build decodes ([`Codec::decodes`]), allocating
    /// exactly [`Self::bytes_for`] them.
    pub fn new(codecs: impl IntoIterator<Item = Codec>) -> Result<Self, Error> {
        let stream = Self::bytes_for(codecs) > 0;
        assert!(
            cfg!(feature = "zstd") || !stream,
            "a scan refuses ZSTD chunks without the zstd feature"
        );
        Ok(Self {
            #[cfg(feature = "zstd")]
            zstd: stream.then(zstd::Stream::new).transpose()?,
            ..Self::default()
        })
    }

    /// Begin a page of `codec`. Panics if this build does not decode it ([`Codec::decodes`]), or
    /// if it is ZSTD and this decompressor was not made for it.
    pub fn start(&mut self, codec: Codec) {
        self.stage = match codec {
            Codec::Uncompressed => Stage::Copy,
            Codec::Snappy => Stage::Snappy(wcol_snappy::Decoder::default()),
            #[cfg(feature = "gzip")]
            Codec::Gzip => {
                self.held = gzip::Held::default();
                Stage::Gzip(gzip::Stage::Header)
            }
            #[cfg(not(feature = "gzip"))]
            Codec::Gzip => unreachable!("a scan refuses gzip chunks without the gzip feature"),
            #[cfg(feature = "zstd")]
            Codec::Zstd => {
                let stream = self.zstd.as_mut();
                stream.expect("a decompressor for ZSTD chunks").start();
                Stage::Zstd(zstd::Frame::Open)
            }
            #[cfg(not(feature = "zstd"))]
            Codec::Zstd => unreachable!("a scan refuses ZSTD chunks without the zstd feature"),
        };
        self.written = 0;
    }

    /// Decompress the next piece of the page's stored bytes into `out`: the whole page, the
    /// header's uncompressed size, holding what earlier pieces wrote. Bytes past the page's
    /// end are an error.
    pub fn feed(&mut self, input: &[u8], out: &mut [u8]) -> Result<(), Malformed> {
        let written = &mut self.written;
        match &mut self.stage {
            Stage::Idle => unreachable!("a page is started before it is fed"),
            Stage::Copy => {
                let end = *written + input.len();
                let page = out.get_mut(*written..end).ok_or(Malformed::PageSize)?;
                page.copy_from_slice(input);
                *written = end;
                Ok(())
            }
            Stage::Snappy(block) => Ok(block.feed(input, out)?),
            #[cfg(feature = "gzip")]
            Stage::Gzip(stage) => {
                let (inflate, held) = (&mut self.inflate, &mut self.held);
                gzip::feed(stage, inflate, held, written, input, out)
            }
            #[cfg(feature = "zstd")]
            Stage::Zstd(frame) => {
                let stream = self.zstd.as_mut().expect("a page of ZSTD started");
                stream.feed(frame, written, input, out)
            }
        }
    }

    /// Check the page is whole: every byte of it written and, for gzip, its last member's trailer
    /// read; for ZSTD, its last frame ended.
    pub fn finish(&mut self, out: &[u8]) -> Result<(), Malformed> {
        let whole = match std::mem::take(&mut self.stage) {
            Stage::Idle => unreachable!("a page is started before it is finished"),
            Stage::Copy => self.written == out.len(),
            Stage::Snappy(block) => return Ok(block.finish(out)?),
            #[cfg(feature = "gzip")]
            Stage::Gzip(gzip::Stage::End) if self.written != out.len() => {
                return Err(Malformed::PageSize)
            }
            #[cfg(feature = "gzip")]
            Stage::Gzip(stage) => stage == gzip::Stage::End,
            #[cfg(feature = "zstd")]
            Stage::Zstd(zstd::Frame::Ended) if self.written != out.len() => {
                return Err(Malformed::PageSize)
            }
            #[cfg(feature = "zstd")]
            Stage::Zstd(frame) => frame == zstd::Frame::Ended,
        };
        whole.then_some(()).ok_or(Malformed::Truncated)
    }

    /// Decompress a page's stored bytes, all of `input`, into all of `out`: for tests, as a scan
    /// feeds a page its bytes as they arrive.
    #[cfg(any(test, feature = "test-support"))]
    pub fn decompress(
        &mut self,
        codec: Codec,
        input: &[u8],
        out: &mut [u8],
    ) -> Result<(), Malformed> {
        self.start(codec);
        self.feed(input, out)?;
        self.finish(out)
    }
}

impl From<DecompressError> for Malformed {
    fn from(error: DecompressError) -> Self {
        match error {
            DecompressError::Length => Self::Varint,
            DecompressError::OutputSize => Self::PageSize,
            DecompressError::Element => Self::Snappy,
            DecompressError::Truncated => Self::Truncated,
        }
    }
}

#[cfg(test)]
mod tests;
