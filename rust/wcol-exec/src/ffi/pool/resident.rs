//! The resident k-means's stream-pool exports (`kmeans` feature): whether a graph keeps its
//! rows, the host's commands to it, and its answers.

// The shared contract in `super` covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::ptr;
use std::slice;

use super::{misused, StreamPoolHandle};
use crate::ffi::memory::{clear_last_error, set_last_error, FfiSymbol};

/// The planned graph retains its sink between explicit commands.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_is_resident(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    u32::from((*p).0.is_resident())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_command(
    p: *mut StreamPoolHandle,
    kind: u32,
    bytes: *const u8,
    len: u32,
) -> u32 {
    if p.is_null() || (bytes.is_null() && len != 0) {
        return misused("wcs_sp_command", 0);
    }
    let bytes = if len == 0 {
        &[]
    } else {
        slice::from_raw_parts(bytes, len as usize)
    };
    match (*p).0.resident_command(kind, bytes) {
        Ok(()) => {
            clear_last_error();
            1
        }
        Err(error) => {
            set_last_error(error);
            0
        }
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_response_ptr(p: *mut StreamPoolHandle) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    (*p).0.resident_response().as_ptr()
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_response_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.resident_response().len() as u32
}

/// The resident's exports, kept alive beside [`super::STREAM_POOL_FFI`] by both cdylibs.
pub static RESIDENT_FFI: [FfiSymbol; 4] = [
    FfiSymbol::of(wcs_sp_is_resident as *const ()),
    FfiSymbol::of(wcs_sp_command as *const ()),
    FfiSymbol::of(wcs_sp_response_ptr as *const ()),
    FfiSymbol::of(wcs_sp_response_len as *const ()),
];
