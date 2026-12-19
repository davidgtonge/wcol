//! Allocation and last-error exports, which every build keeps, and the symbol type the export
//! tables hold.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory, a pointer passed to `wcs_dealloc` came from `wcs_alloc` with the same length, a
//! handle pointer is null or live (not yet closed), and the host is single-threaded and never
//! calls in re-entrantly.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::alloc::{alloc, dealloc, handle_alloc_error, Layout};

use std::ptr;

use std::sync::Mutex;

use wcol_data::error::{ErrorClass, WcolError};

#[no_mangle]
pub extern "C" fn wcs_alloc(len: u32) -> *mut u8 {
    if len == 0 {
        return ptr::null_mut();
    }
    let layout = Layout::from_size_align(len as usize, 1).unwrap();
    // Hosts write through the pointer without checking it: out of memory must trap here,
    // not hand back null.
    let p = unsafe { alloc(layout) };
    if p.is_null() {
        handle_alloc_error(layout);
    }
    p
}

#[no_mangle]
pub unsafe extern "C" fn wcs_dealloc(p: *mut u8, len: u32) {
    if p.is_null() || len == 0 {
        return;
    }
    let layout = Layout::from_size_align(len as usize, 1).unwrap();
    dealloc(p, layout);
}

#[no_mangle]
pub unsafe extern "C" fn wcs_last_error_ptr() -> *const u8 {
    last_error_bytes()
        .map(|(ptr, _)| ptr)
        .unwrap_or(ptr::null())
}

#[no_mangle]
pub unsafe extern "C" fn wcs_last_error_len() -> u32 {
    last_error_bytes().map(|(_, len)| len).unwrap_or(0)
}

/// The last error's [`ErrorClass::code`]; 0 when there is none.
#[no_mangle]
pub extern "C" fn wcs_last_error_class() -> u32 {
    LAST_ERROR
        .lock()
        .ok()
        .and_then(|guard| guard.as_ref().map(|(class, _)| class.code()))
        .unwrap_or(0)
}

// The last error a stateless call or a failed open left, for `wcs_last_error_*`.
const MAX_ERROR_LEN: usize = 4096;

static LAST_ERROR: Mutex<Option<(ErrorClass, String)>> = Mutex::new(None);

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
    if let Ok(mut guard) = LAST_ERROR.lock() {
        *guard = Some((class, msg));
    }
}

pub fn clear_last_error() {
    if let Ok(mut guard) = LAST_ERROR.lock() {
        *guard = None;
    }
}

/// Pointer and length into the last-error buffer (valid until the next `set_last_error` / successful open).
pub fn last_error_bytes() -> Option<(*const u8, u32)> {
    let guard = LAST_ERROR.lock().ok()?;
    guard.as_ref().map(|(_, s)| (s.as_ptr(), s.len() as u32))
}

/// Function address kept alive by the cdylib. `*const ()` is not `Sync`.
/// The pointer is intentionally unread; the relocation is the point.
#[allow(dead_code)]
#[derive(Clone, Copy)]
pub struct FfiSymbol(*const ());

impl FfiSymbol {
    /// For crates that keep their own exports alive (`crate::ffi::pool`).
    pub const fn of(symbol: *const ()) -> Self {
        Self(symbol)
    }
}

unsafe impl Sync for FfiSymbol {}

unsafe impl Send for FfiSymbol {}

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
}
