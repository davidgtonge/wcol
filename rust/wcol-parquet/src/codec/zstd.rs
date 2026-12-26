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
#![expect(unsafe_code, reason = "libzstd is C")]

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
        let mut workspace = crate::alloc::zeroed::<u64>(ZSTD_STREAM_BYTES / 8)?.into_boxed_slice();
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
pub(super) mod tests;
