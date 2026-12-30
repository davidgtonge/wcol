//! The resident k-means's stream-pool exports (`kmeans` feature): whether a graph keeps its
//! rows, the host's commands to it, and its answers.

#![expect(
    clippy::missing_safety_doc,
    reason = "the shared contract in `super` covers each `unsafe extern \"C\"` export"
)]

use std::ptr;

use super::{misused, StreamPoolHandle};
use crate::ffi::memory::{bytes_at, recorded, FfiSymbol};

/// The planned graph retains its sink between explicit commands.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_is_resident(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    u32::from(p.session.is_resident())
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
    recorded(p.session.resident_command(kind, bytes)).map_or(0, |()| 1)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_response_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    p.session.resident_response().as_ptr()
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_response_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.resident_response().len() as u32
}

/// The resident's exports, kept alive beside [`super::STREAM_POOL_FFI`] by both cdylibs.
pub static RESIDENT_FFI: [FfiSymbol; 4] = [
    FfiSymbol::of(wcs_sp_is_resident as *const ()),
    FfiSymbol::of(wcs_sp_command as *const ()),
    FfiSymbol::of(wcs_sp_response_ptr as *const ()),
    FfiSymbol::of(wcs_sp_response_len as *const ()),
];
