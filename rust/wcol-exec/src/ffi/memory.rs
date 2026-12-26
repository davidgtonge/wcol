//! Allocation and last-error exports, which every build keeps, and the symbol type the export
//! tables hold.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory, a pointer passed to `wcs_dealloc` came from `wcs_alloc` with the same length, a
//! handle is null or live (not yet closed), and the host is single-threaded and never
//! calls in re-entrantly.

#![expect(
    clippy::missing_safety_doc,
    reason = "the shared contract above covers each `unsafe extern \"C\"` export"
)]

use std::alloc::{alloc, dealloc, handle_alloc_error, Layout};

use std::cell::RefCell;
use std::ptr;
use std::slice;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_alloc(len: u32) -> *mut u8 {
    if len == 0 {
        return ptr::null_mut();
    }
    // More than `isize::MAX` bytes, which only wasm32's `u32` can ask for, is no layout: it
    // traps, as out of memory does below.
    let layout = Layout::from_size_align(len as usize, 1).expect("at most isize::MAX bytes");
    // Hosts write through the pointer without checking it: out of memory must trap here,
    // not hand back null.
    // SAFETY: `len` is not 0.
    let p = unsafe { alloc(layout) };
    if p.is_null() {
        handle_alloc_error(layout);
    }
    p
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_dealloc(p: *mut u8, len: u32) {
    if p.is_null() || len == 0 {
        return;
    }
    let layout = Layout::from_size_align(len as usize, 1).expect("the layout `wcs_alloc` made");
    // SAFETY: `p` came from `wcs_alloc(len)`, which allocates with this layout.
    unsafe { dealloc(p, layout) };
}

/// The `len` bytes the host lends at `ptr`, or `None` for a null address with a length.
///
/// # Safety
///
/// `ptr` is null, or names `len` bytes that stay valid and unwritten while the slice is held.
pub unsafe fn bytes_at<'a>(ptr: *const u8, len: u32) -> Option<&'a [u8]> {
    match (len, ptr.is_null()) {
        (0, _) => Some(&[]),
        (_, true) => None,
        // SAFETY: the caller's promise.
        (_, false) => Some(unsafe { slice::from_raw_parts(ptr, len as usize) }),
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_last_error_ptr() -> *const u8 {
    last_error_bytes()
        .map(|(ptr, _)| ptr)
        .unwrap_or(ptr::null())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_last_error_len() -> u32 {
    last_error_bytes().map(|(_, len)| len).unwrap_or(0)
}

/// The last error's [`ErrorClass::code`]; 0 when there is none.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_last_error_class() -> u32 {
    LAST_ERROR.with_borrow(|last| last.as_ref().map_or(0, |(class, _)| class.code()))
}

// The last error a stateless call or a failed open left, for `wcs_last_error_*`.
const MAX_ERROR_LEN: usize = 4096;

thread_local! {
    // Per thread, as errno is: a caller reads the error its own call left, and no other
    // thread's call may replace it in between. The Wasm host has the one thread.
    static LAST_ERROR: RefCell<Option<(ErrorClass, String)>> = const { RefCell::new(None) };
}

fn truncate_message(mut msg: String) -> String {
    if msg.len() > MAX_ERROR_LEN {
        let mut end = MAX_ERROR_LEN;
        while !msg.is_char_boundary(end) {
            end -= 1;
        }
        msg.truncate(end);
        msg.push('…');
    }
    msg
}

/// Record the most recent error from a stateless FFI call or a failed open.
pub fn set_last_error(err: WcolError) {
    let class = err.class();
    let msg = truncate_message(err.to_string());
    LAST_ERROR.set(Some((class, msg)));
}

pub fn clear_last_error() {
    LAST_ERROR.set(None);
}

/// `result`'s value, the last error cleared; `None` for its error, recorded.
pub(crate) fn recorded<T>(result: WcolResult<T>) -> Option<T> {
    match result {
        Ok(value) => {
            clear_last_error();
            Some(value)
        }
        Err(err) => {
            set_last_error(err);
            None
        }
    }
}

/// Record `error`, a bare message a bug, and answer the failure of a call that returns a length.
#[cfg(feature = "coordinator")]
pub(crate) fn fail(error: impl Into<WcolError>) -> u32 {
    set_last_error(error.into());
    0
}

/// Pointer and length into this thread's last-error buffer (valid until its next
/// `set_last_error` / successful open).
pub fn last_error_bytes() -> Option<(*const u8, u32)> {
    LAST_ERROR.with_borrow(|last| last.as_ref().map(|(_, s)| (s.as_ptr(), s.len() as u32)))
}

/// Function address kept alive by the cdylib. `*const ()` is not `Sync`.
/// The pointer is intentionally unread; the relocation is the point.
#[expect(dead_code, reason = "the pointer is never read")]
#[derive(Clone, Copy)]
pub struct FfiSymbol(*const ());

impl FfiSymbol {
    /// For crates that keep their own exports alive (`crate::ffi::pool`).
    pub const fn of(symbol: *const ()) -> Self {
        Self(symbol)
    }
}

// SAFETY: the pointer is never read.
unsafe impl Sync for FfiSymbol {}

/// Node and coordinator cdylib exports: allocation and the last error. The stream pool's are
/// `crate::ffi::pool::STREAM_POOL_FFI`.
/// Length of [`NODE_EXPORTED_FFI`]; crates that keep the symbols alive size their copy by it.
pub const NODE_EXPORTED_FFI_LEN: usize = 5;

pub static NODE_EXPORTED_FFI: [FfiSymbol; NODE_EXPORTED_FFI_LEN] = [
    FfiSymbol(wcs_alloc as *const ()),
    FfiSymbol(wcs_dealloc as *const ()),
    FfiSymbol(wcs_last_error_ptr as *const ()),
    FfiSymbol(wcs_last_error_len as *const ()),
    FfiSymbol(wcs_last_error_class as *const ()),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncation_stops_on_a_char_boundary() {
        let msg = format!("a{}", "é".repeat(MAX_ERROR_LEN));
        let out = truncate_message(msg);
        assert!(out.len() <= MAX_ERROR_LEN + '…'.len_utf8());
        assert!(out.ends_with('…'));
    }

    #[test]
    fn a_call_reads_its_own_threads_error_not_anothers() {
        set_last_error(WcolError::new(ErrorClass::BadInput, "this thread's"));
        std::thread::spawn(|| {
            set_last_error(WcolError::new(ErrorClass::Retryable, "another thread's"))
        })
        .join()
        .unwrap();
        assert_eq!(wcs_last_error_class(), ErrorClass::BadInput.code());
        let (ptr, len) = last_error_bytes().unwrap();
        // SAFETY: the bytes stay put until this thread records or clears another error.
        let message = unsafe { std::slice::from_raw_parts(ptr, len as usize) };
        assert_eq!(message, b"this thread's");
    }
}
