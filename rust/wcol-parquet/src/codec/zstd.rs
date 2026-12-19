//! ZSTD pages (RFC 8878), decoded by libzstd's streaming decoder straight into the page.
//!
//! The stream's whole state is one workspace allocated when the scanner is built
//! ([`ZSTD_STREAM_BYTES`]): libzstd's static context, which never allocates, holding its tables
//! and room for one block of input. With a stable output buffer libzstd keeps no window of its
//! own: a frame's matches read back from the page. A frame that arrives whole in a piece is
//! decoded in one pass where it lies; one cut by pieces is decoded block by block, a block cut
//! by a piece's end gathered in the workspace (at most 128 KiB).
//!
//! A page must stay where it is from its first piece to its last, since libzstd keeps its
//! address between calls. It does: one page loads at a time, and only placing a page moves
//! others (`arena.rs`). libzstd checks the buffer at every call, so a moved page would be an
//! error, never a read of where it was.
//!
//! The crate's `unsafe` is otherwise confined to `zeroed`; here it is libzstd's interface, each
//! call's conditions stated where it is made.
#![allow(unsafe_code)]

use zstd_sys as sys;

use super::ZSTD_STREAM_BYTES;
use crate::{Error, Malformed};

/// The largest window the format allows, which libzstd accepts in every frame. libzstd's
/// default, 128 MiB, limits only frames decoded in more than one call, since its window is
/// memory it would allocate; here the window is the page, so a frame cut by a read must be
/// accepted exactly when the same frame whole is.
const WINDOW_LOG_MAX: i32 = match cfg!(target_pointer_width = "32") {
    true => sys::ZSTD_WINDOWLOG_MAX_32 as i32,
    false => sys::ZSTD_WINDOWLOG_MAX_64 as i32,
};

/// libzstd's decompression stream, laid out in a workspace the stream owns. The workspace is
/// 8-byte words, as libzstd requires, and its address is the stream's: no pointer is kept, so
/// the decompressor holding it stays `Send`.
pub(super) struct Stream {
    workspace: Box<[u64]>,
}

/// Where a page's frames are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Frame {
    /// Within a frame, or before the first.
    Open,
    /// At the end of a frame: the page may end here, or another frame begin.
    Ended,
    /// libzstd rejected the page. Its stream is then in no defined state until the next page
    /// starts, so it is not called again.
    Failed,
}

impl Stream {
    /// A stream, its workspace allocated and libzstd's context laid out in it.
    pub(super) fn new() -> Result<Self, Error> {
        let mut workspace = crate::zeroed::<u64>(ZSTD_STREAM_BYTES / 8)?.into_boxed_slice();
        let at = workspace.as_mut_ptr().cast();
        // SAFETY: `at` is 8-byte aligned, as libzstd requires, and is the start of the
        // workspace's `ZSTD_STREAM_BYTES` bytes, which the stream owns, and so outlive libzstd's
        // use of them.
        let context = unsafe { sys::ZSTD_initStaticDStream(at, ZSTD_STREAM_BYTES) };
        assert_eq!(context.cast(), at, "a ZSTD context fits its workspace");
        let mut stream = Self { workspace };
        for (parameter, value) in [
            (sys::ZSTD_dParameter::ZSTD_d_windowLogMax, WINDOW_LOG_MAX),
            // `ZSTD_d_stableOutBuffer`, a name the bindings do not export.
            (sys::ZSTD_dParameter::ZSTD_d_experimentalParam2, 1),
        ] {
            // SAFETY: the context is the one laid out in the workspace above.
            let result = unsafe { sys::ZSTD_DCtx_setParameter(stream.context(), parameter, value) };
            assert_eq!(error(result), None, "libzstd takes {parameter:?} = {value}");
        }
        Ok(stream)
    }

    /// Begin a page: whatever the last one left, libzstd starts afresh.
    pub(super) fn start(&mut self) {
        // SAFETY: the context is the one `new` laid out in the workspace. A session reset is
        // valid in any state, a failed one's included.
        let result = unsafe {
            sys::ZSTD_DCtx_reset(
                self.context(),
                sys::ZSTD_ResetDirective::ZSTD_reset_session_only,
            )
        };
        debug_assert_eq!(error(result), None);
    }

    /// Decode the next piece of the page's frames, `input`, into `out` after its first
    /// `*written` bytes.
    pub(super) fn feed(
        &mut self,
        frame: &mut Frame,
        written: &mut usize,
        input: &[u8],
        out: &mut [u8],
    ) -> Result<(), Malformed> {
        if *frame == Frame::Failed {
            return Err(Malformed::Zstd);
        }
        let mut source = sys::ZSTD_inBuffer {
            src: input.as_ptr().cast(),
            size: input.len(),
            pos: 0,
        };
        let mut sink = sys::ZSTD_outBuffer {
            dst: out.as_mut_ptr().cast(),
            size: out.len(),
            pos: *written,
        };
        while source.pos < source.size {
            let before = (source.pos, sink.pos);
            // SAFETY: the context is the one `new` laid out in the workspace, not failed since
            // its page started. `source` is `input` and `sink` is `out`, with `*written <=
            // out.len()` bytes of it written, both borrowed for the call: libzstd reads only
            // `input`, copying any block it cuts into the workspace, and writes only `out` past
            // `*written`. It keeps `out`'s address for the page's next call, which gives the
            // same page, unmoved (see the module's notes), or fails if it is not.
            let result =
                unsafe { sys::ZSTD_decompressStream(self.context(), &mut sink, &mut source) };
            *written = sink.pos;
            if let Some(code) = error(result) {
                *frame = Frame::Failed;
                return Err(malformed(code));
            }
            *frame = match result {
                0 => Frame::Ended,
                _ => Frame::Open,
            };
            if (source.pos, sink.pos) == before {
                *frame = Frame::Failed;
                return Err(Malformed::PageSize);
            }
        }
        Ok(())
    }

    /// The context `new` laid out at the workspace's start.
    fn context(&mut self) -> *mut sys::ZSTD_DCtx {
        self.workspace.as_mut_ptr().cast()
    }
}

/// The error a libzstd result is, if it is one.
fn error(result: usize) -> Option<sys::ZSTD_ErrorCode> {
    // SAFETY: both read only their argument.
    unsafe { (sys::ZSTD_isError(result) != 0).then(|| sys::ZSTD_getErrorCode(result)) }
}

fn malformed(code: sys::ZSTD_ErrorCode) -> Malformed {
    match code {
        sys::ZSTD_ErrorCode::ZSTD_error_dstSize_tooSmall => Malformed::PageSize,
        sys::ZSTD_ErrorCode::ZSTD_error_checksum_wrong => Malformed::Checksum,
        _ => Malformed::Zstd,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::in_pieces;
    use super::super::{Codec, Decompressor};
    use super::*;
    use sys::ZSTD_EndDirective::{ZSTD_e_continue, ZSTD_e_end};
    use zstd_safe::{CCtx, CParameter, InBuffer, OutBuffer};

    /// A frame header descriptor's flags.
    const SINGLE_SEGMENT: u8 = 0x20;
    /// Block types.
    const RAW: u8 = 0;
    const RLE: u8 = 1;
    const COMPRESSED: u8 = 2;

    /// `data` in one frame, compressed with `parameters`, the compressor told its size.
    fn compress(data: &[u8], parameters: &[CParameter]) -> Vec<u8> {
        let mut cctx = CCtx::create();
        for &parameter in parameters {
            cctx.set_parameter(parameter).unwrap();
        }
        let mut frame = Vec::with_capacity(zstd_safe::compress_bound(data.len()));
        cctx.compress2(&mut frame, data).unwrap();
        frame
    }

    /// `data` in one frame compressed as a stream whose size the compressor is not told, as
    /// streaming writers do: no content size, so not single-segment, and a window of its own.
    fn streamed(data: &[u8]) -> Vec<u8> {
        let mut cctx = CCtx::create();
        let mut frame = vec![0; zstd_safe::compress_bound(data.len()) + 64];
        let mut output = OutBuffer::around(&mut frame[..]);
        let mut input = InBuffer::around(data);
        while input.pos < data.len() {
            let continue_ = cctx.compress_stream2(&mut output, &mut input, ZSTD_e_continue);
            continue_.unwrap();
        }
        let mut end = InBuffer::around(&[]);
        while cctx
            .compress_stream2(&mut output, &mut end, ZSTD_e_end)
            .unwrap()
            > 0
        {}
        let len = output.pos();
        frame.truncate(len);
        assert_eq!(frame[4] & SINGLE_SEGMENT, 0);
        frame
    }

    /// `streamed`'s frame of `data` declaring a window of 2^`log` bytes and, in four bytes, its
    /// content size. With a content size and a page of it, libzstd decodes a frame whole in
    /// one call in a single pass, without checking its window; in more than one, it checks.
    fn with_window(data: &[u8], log: u8) -> Vec<u8> {
        let mut frame = streamed(data);
        assert_eq!(frame[4] >> 6, 0, "no content size");
        frame[4] |= 2 << 6;
        frame[5] = (log - 10) << 3;
        let size = u32::try_from(data.len()).unwrap().to_le_bytes();
        frame.splice(6..6, size);
        frame
    }

    /// A skippable frame of `len` bytes of content.
    fn skippable(len: u32) -> Vec<u8> {
        let mut frame = 0x184d_2a5a_u32.to_le_bytes().to_vec();
        frame.extend(len.to_le_bytes());
        frame.extend((0..len).map(|i| i as u8));
        frame
    }

    /// Bytes no compressor shrinks.
    fn noise(len: usize) -> Vec<u8> {
        let mut x = 0x9e37_79b9_7f4a_7c15_u64;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    /// The type of each of a frame's blocks.
    fn block_kinds(frame: &[u8]) -> Vec<u8> {
        let descriptor = frame[4];
        let single = descriptor & SINGLE_SEGMENT != 0;
        let content_size = [usize::from(single), 2, 4, 8][usize::from(descriptor >> 6)];
        let dictionary = [0, 1, 2, 4][usize::from(descriptor & 3)];
        let mut at = 5 + usize::from(!single) + dictionary + content_size;
        let mut kinds = Vec::new();
        loop {
            let header = u32::from_le_bytes([frame[at], frame[at + 1], frame[at + 2], 0]);
            let kind = ((header >> 1) & 3) as u8;
            kinds.push(kind);
            at += 3 + if kind == RLE { 1 } else { header as usize >> 3 };
            if header & 1 == 1 {
                return kinds;
            }
        }
    }

    /// A page and its frame, with a checksum and a block of each kind: windows of 1 KiB make
    /// blocks of 1 KiB, and the page is 1 KiB of repeats, 1 KiB of noise and 1 KiB of one byte.
    pub(in crate::codec) fn every_block_kind() -> (Vec<u8>, Vec<u8>) {
        let mut page: Vec<u8> = (0..1024u32).map(|i| (i * i / 7 % 13) as u8).collect();
        page.extend(noise(1024));
        page.extend([0x55; 1024]);
        let parameters = [CParameter::WindowLog(10), CParameter::ChecksumFlag(true)];
        let frame = compress(&page, &parameters);
        assert_eq!(block_kinds(&frame), [COMPRESSED, RAW, RLE]);
        (frame, page)
    }

    fn unzstd(frame: &[u8], len: usize) -> Result<Vec<u8>, Malformed> {
        in_pieces(Codec::Zstd, frame, &[], len)
    }

    #[test]
    fn frames_of_every_shape_decompress_whole_and_cut_anywhere() {
        let text: Vec<u8> = (0..300_000u32)
            .flat_map(|i| format!("row {} of {}\n", i % 977, i / 3).into_bytes())
            .take(300 << 10)
            .collect();
        let (a, b) = (&text[..5000], &text[5000..9000]);
        // Bytes of seven bits: Huffman-coded literals, no matches, so blocks of 128 KiB that
        // compress to 112 KiB, each cut by many pieces and gathered whole in the workspace.
        let literals: Vec<u8> = noise(300 << 10).iter().map(|byte| byte & 0x7f).collect();
        let literals_frame = compress(&literals, &[]);
        assert!(block_kinds(&literals_frame)
            .iter()
            .all(|&kind| kind == COMPRESSED));
        assert!(literals_frame.len() > 250 << 10);
        let (mixed, mixed_page) = every_block_kind();
        let shapes: Vec<(&str, Vec<u8>, Vec<u8>)> = vec![
            ("every block kind", mixed, mixed_page),
            ("text, with its size", compress(&text, &[]), text.clone()),
            ("text, streamed", streamed(&text), text.clone()),
            ("literals", literals_frame, literals),
            (
                "noise, in raw blocks",
                compress(&noise(300 << 10), &[]),
                noise(300 << 10),
            ),
            (
                "two frames",
                [compress(a, &[]), streamed(b)].concat(),
                text[..9000].to_vec(),
            ),
            (
                "skippable frames before, between and after",
                [
                    skippable(3),
                    compress(a, &[]),
                    skippable(0),
                    compress(b, &[]),
                    skippable(70),
                ]
                .concat(),
                text[..9000].to_vec(),
            ),
            ("an empty page", compress(&[], &[]), Vec::new()),
            ("only a skippable frame", skippable(9), Vec::new()),
            // Above libzstd's default limit, 2^27, accepted however a read cuts the frame.
            ("a window of 256 MiB", with_window(a, 28), a.to_vec()),
        ];
        for (shape, frame, page) in shapes {
            let n = frame.len();
            let decodes = |cuts: &[usize]| {
                let out = in_pieces(Codec::Zstd, &frame, cuts, page.len());
                out.map(|out| out == page)
            };
            assert_eq!(decodes(&[]), Ok(true), "{shape}, whole");
            let step = 1 + n / 2000;
            for cut in (0..=n).step_by(step).chain([1, n / 2, n - 1]) {
                assert_eq!(decodes(&[cut]), Ok(true), "{shape}, cut at {cut}");
            }
            let pieces: Vec<usize> = (1..n).step_by(step.min(997)).collect();
            assert_eq!(decodes(&pieces), Ok(true), "{shape}, in pieces");
        }
    }

    #[test]
    fn corrupt_frames_are_errors_or_their_page() {
        let (frame, page) = every_block_kind();
        let n = frame.len();
        for at in 0..n {
            for bit in [1, 0x80] {
                let mut corrupt = frame.clone();
                corrupt[at] ^= bit;
                if let Ok(out) = unzstd(&corrupt, page.len()) {
                    assert!(out == page, "byte {at} changed by {bit}");
                }
            }
        }
        let mut checksum = frame.clone();
        checksum[n - 1] ^= 1;
        assert_eq!(unzstd(&checksum, page.len()), Err(Malformed::Checksum));
        let mut magic = frame.clone();
        magic[0] ^= 1;
        assert_eq!(unzstd(&magic, page.len()), Err(Malformed::Zstd));
    }

    #[test]
    fn frames_of_other_sizes_than_the_page_are_errors() {
        let page: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        let n = page.len();
        for frame in [compress(&page, &[]), streamed(&page)] {
            assert_eq!(unzstd(&frame, n - 1), Err(Malformed::PageSize));
            assert_eq!(unzstd(&frame, n + 1), Err(Malformed::PageSize));
            assert_eq!(unzstd(&frame, n), Ok(page.clone()));
        }
        // The content size a frame declares, here in two bytes after the descriptor (less 256),
        // must be what its blocks hold.
        let frame = compress(&page, &[]);
        assert_eq!(frame[4] >> 6, 1);
        let declared = |len: u16| {
            let mut frame = frame.clone();
            frame[5..7].copy_from_slice(&(len - 256).to_le_bytes());
            frame
        };
        let n16 = n as u16;
        assert_eq!(unzstd(&declared(n16 - 1), n), Err(Malformed::Zstd));
        assert_eq!(unzstd(&declared(n16 + 1), n + 1), Err(Malformed::Zstd));
        assert_eq!(unzstd(&declared(n16 + 1), n), Err(Malformed::PageSize));
    }

    #[test]
    fn bytes_after_the_last_frame_are_errors() {
        let (frame, page) = every_block_kind();
        for after in [&[0][..], &[0; 8], &frame[..9]] {
            let trailing = [&frame[..], after].concat();
            assert!(unzstd(&trailing, page.len()).is_err(), "{after:?} after");
        }
    }

    /// libzstd keeps the page's address between pieces: a page moved between them is an
    /// error, not decoded from where it was.
    #[test]
    fn a_page_moved_between_pieces_is_an_error() {
        let (frame, page) = every_block_kind();
        let (first, rest) = frame.split_at(frame.len() / 2);
        let mut d = Decompressor::new([Codec::Zstd]).unwrap();
        let mut here = vec![0; page.len()];
        d.start(Codec::Zstd);
        d.feed(first, &mut here).unwrap();
        let mut moved = here.clone();
        assert_eq!(d.feed(rest, &mut moved), Err(Malformed::Zstd));
    }

    /// After an error libzstd's stream is in no defined state: it is not called again until
    /// the next page, which decodes.
    #[test]
    fn a_rejected_page_stays_rejected_and_the_next_decodes() {
        let (frame, page) = every_block_kind();
        let mut d = Decompressor::new([Codec::Zstd]).unwrap();
        let mut out = vec![0; page.len()];
        d.start(Codec::Zstd);
        assert_eq!(d.feed(&[0; 8], &mut out), Err(Malformed::Zstd));
        assert_eq!(d.feed(&frame, &mut out), Err(Malformed::Zstd));
        assert_eq!(d.decompress(Codec::Zstd, &frame, &mut out), Ok(()));
        assert_eq!(out, page);
    }

    /// The workspace holds libzstd's context and a block of input, which it needs to gather a
    /// block cut by a piece (as the noise above does).
    #[test]
    fn the_stream_fits_its_workspace() {
        // SAFETY: reads nothing.
        let context = unsafe { sys::ZSTD_estimateDCtxSize() };
        let block = sys::ZSTD_BLOCKSIZE_MAX as usize;
        assert!(
            context + block <= ZSTD_STREAM_BYTES,
            "{context} + {block} bytes"
        );
        assert_eq!(Decompressor::bytes_for([Codec::Zstd]), ZSTD_STREAM_BYTES);
        let none = [Codec::Uncompressed, Codec::Snappy, Codec::Gzip];
        assert_eq!(Decompressor::bytes_for(none), 0);
    }
}
