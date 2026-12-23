//! The resident k-means's stream-pool exports (`kmeans` feature): whether a graph keeps its
//! rows, the host's commands to it, and its answers.

// The shared contract in `super` covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::ptr;

use super::{misused, StreamPoolHandle};
use crate::ffi::memory::{bytes_at, clear_last_error, set_last_error, FfiSymbol};

/// The planned graph retains its sink between explicit commands.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_is_resident(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    u32::from(p.0.is_resident())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_command(
    p: Option<&mut StreamPoolHandle>,
    kind: u32,
    bytes: *const u8,
    len: u32,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let (Some(p), Some(bytes)) = (p, unsafe { bytes_at(bytes, len) }) else {
        return misused("wcs_sp_command", 0);
    };
    match p.0.resident_command(kind, bytes) {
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
pub extern "C" fn wcs_sp_response_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    p.0.resident_response().as_ptr()
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_response_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.resident_response().len() as u32
}

/// The resident's exports, kept alive beside [`super::STREAM_POOL_FFI`] by both cdylibs.
pub static RESIDENT_FFI: [FfiSymbol; 4] = [
    FfiSymbol::of(wcs_sp_is_resident as *const ()),
    FfiSymbol::of(wcs_sp_command as *const ()),
    FfiSymbol::of(wcs_sp_response_ptr as *const ()),
    FfiSymbol::of(wcs_sp_response_len as *const ()),
];
