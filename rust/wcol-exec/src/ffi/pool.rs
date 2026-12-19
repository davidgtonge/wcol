//! Wasm FFI for stream-pool mailboxes (up to 128 ingress / 128 egress).
//!
//! # Safety
//!
//! Every export shares one contract: a `*mut StreamPoolHandle` is null or a live handle from
//! `wcs_sp_open_*` that has not been passed to `wcs_sp_close`, and every `(ptr, len)` pair
//! names `len` readable (or, for slots, writable) bytes in Wasm memory. The host is
//! single-threaded and never calls into a handle re-entrantly.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::ptr;
use std::slice;

use crate::ffi::memory::FfiSymbol;
use crate::ffi::memory::{clear_last_error, set_last_error};
use wcol_data::error::WcolError;

use crate::transport::spill::{RunParts, RUN_PART_BYTES};
use crate::transport::stream_pool::StreamPoolSession;

pub struct StreamPoolHandle(pub StreamPoolSession);

/// Input and output slot sizes in bytes, from the host's KiB counts.
fn slot_bytes(input_kib: u32, output_kib: u32) -> wcol_data::error::WcolResult<(u32, u32)> {
    let bytes = |kib: u32| {
        kib.checked_mul(1024)
            .ok_or_else(|| WcolError::from(format!("stream pool slot of {kib} KiB exceeds 4 GiB")))
    };
    Ok((bytes(input_kib)?, bytes(output_kib)?))
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_open_echo(
    input_ports: u32,
    output_ports: u32,
    input_kib: u32,
    output_kib: u32,
) -> *mut StreamPoolHandle {
    let opened = slot_bytes(input_kib, output_kib).and_then(|(input, output)| {
        StreamPoolSession::open_echo(input_ports, output_ports, input, output)
    });
    match opened {
        Ok(session) => {
            clear_last_error();
            Box::into_raw(Box::new(StreamPoolHandle(session)))
        }
        Err(err) => {
            set_last_error(err);
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_open_graph(
    program: *const u8,
    program_len: u32,
    input_ports: u32,
    output_ports: u32,
    input_kib: u32,
    output_kib: u32,
    budget_share: u32,
) -> *mut StreamPoolHandle {
    if program.is_null() || program_len == 0 {
        set_last_error(WcolError::from("wcs_sp_open_graph: empty program"));
        return ptr::null_mut();
    }
    let bytes = slice::from_raw_parts(program, program_len as usize);
    let opened = slot_bytes(input_kib, output_kib).and_then(|(input, output)| {
        StreamPoolSession::open_graph(
            bytes,
            input_ports,
            output_ports,
            input,
            output,
            budget_share,
            // Workers' runs are R2 objects.
            RunParts::Equal(RUN_PART_BYTES),
        )
    });
    match opened {
        Ok(session) => {
            clear_last_error();
            Box::into_raw(Box::new(StreamPoolHandle(session)))
        }
        Err(err) => {
            set_last_error(err);
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_close(p: *mut StreamPoolHandle) {
    if !p.is_null() {
        drop(Box::from_raw(p));
    }
}

/// What a call that records its failures answers for a null pool, or null bytes: `failed`,
/// with the host's bug recorded as any other failure is, so the host never reads an earlier
/// call's error as this one's.
fn misused<T>(call: &str, failed: T) -> T {
    set_last_error(WcolError::from(format!(
        "{call}: a null stream pool or null bytes"
    )));
    failed
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_step(p: *mut StreamPoolHandle, budget: u32) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.step(budget)
}

/// The planned graph retains its sink between explicit commands.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_is_resident(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    u32::from((*p).0.is_resident())
}

#[no_mangle]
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

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_response_ptr(p: *mut StreamPoolHandle) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    (*p).0.resident_response().as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_response_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.resident_response().len() as u32
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_in_ptr(p: *mut StreamPoolHandle, port: u32) -> *mut u8 {
    if p.is_null() {
        return ptr::null_mut();
    }
    (*p).0.input_ptr(port)
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_in_free(p: *mut StreamPoolHandle, port: u32) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.input_free(port)
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_in_commit(p: *mut StreamPoolHandle, port: u32, length: u32) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_in_commit", -1);
    }
    match (*p).0.input_commit(port, length) {
        Ok(()) => {
            clear_last_error();
            0
        }
        Err(err) => {
            set_last_error(err);
            -2
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_in_end(p: *mut StreamPoolHandle, port: u32) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_in_end", -1);
    }
    match (*p).0.input_end(port) {
        Ok(()) => {
            clear_last_error();
            0
        }
        Err(err) => {
            set_last_error(err);
            -2
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_in_absent(p: *mut StreamPoolHandle, port: u32) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_in_absent", -1);
    }
    match (*p).0.input_absent(port) {
        Ok(()) => {
            clear_last_error();
            0
        }
        Err(err) => {
            set_last_error(err);
            -2
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_out_len(p: *mut StreamPoolHandle, port: u32) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.output_len(port)
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_out_ptr(p: *mut StreamPoolHandle, port: u32) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    (*p).0.output_ptr(port)
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_out_release(p: *mut StreamPoolHandle, port: u32) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_out_release", -1);
    }
    match (*p).0.output_release(port) {
        Ok(()) => {
            clear_last_error();
            0
        }
        Err(err) => {
            set_last_error(err);
            -2
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_out_done(p: *mut StreamPoolHandle, port: u32) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.output_done(port)
}

/// The next output port with news, or -1 for none: the only ports whose waits the host checks
/// ([`StreamPoolSession::changed_output`]).
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_out_changed(p: *mut StreamPoolHandle) -> i32 {
    if p.is_null() {
        return -1;
    }
    (*p).0.changed_output().map_or(-1, |port| port as i32)
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_at_ticket(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.read_at().0
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_at_source(p: *mut StreamPoolHandle) -> u16 {
    if p.is_null() {
        return 0;
    }
    (*p).0.read_at().1
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_at_offset(p: *mut StreamPoolHandle) -> u64 {
    if p.is_null() {
        return 0;
    }
    (*p).0.read_at().2
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_at_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.read_at().3
}

/// Claim the exposed ReadAt so the next step can expose another.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_take_read_at(p: *mut StreamPoolHandle) {
    if !p.is_null() {
        (*p).0.take_read_at();
    }
}

/// Complete a claim's or a page copy's ReadAt with `len` bytes at `buf`, which must come from
/// `wcs_alloc(len)`. The pool takes the allocation over (the host must not free it), so a
/// fetch is kept without a second copy. A scan's read goes to `wcs_sp_read_room`.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_complete_read_at(
    p: *mut StreamPoolHandle,
    ticket: u32,
    buf: *mut u8,
    len: u32,
) -> i32 {
    let bytes = if len == 0 || buf.is_null() {
        Vec::new()
    } else {
        // `wcs_alloc` allocates with `Layout::from_size_align(len, 1)`, which is the layout
        // a `Vec<u8>` of capacity `len` frees with.
        Vec::from_raw_parts(buf, len as usize, len as usize)
    };
    if p.is_null() {
        return misused("wcs_sp_complete_read_at", 0);
    }
    match (*p).0.complete_read_at(ticket, bytes) {
        Ok(()) => {
            clear_last_error();
            1
        }
        Err(err) => {
            set_last_error(err);
            0
        }
    }
}

/// Where the host writes ReadAt `ticket`'s `len` bytes: the scan's own read buffer, so nothing
/// is copied after the host's write (copy 1). Write them, then say so with
/// `wcs_sp_read_landed`; the room stays the read's until then. Null with no error for a read
/// that has no room (a claim, a page copy), whose bytes go to `wcs_sp_complete_read_at`; null
/// with an error when the read has fewer than `len` bytes left.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_room(
    p: *mut StreamPoolHandle,
    ticket: u32,
    len: u32,
) -> *mut u8 {
    if p.is_null() {
        return misused("wcs_sp_read_room", ptr::null_mut());
    }
    match (*p).0.read_room(ticket, len as usize) {
        Ok(room) => {
            clear_last_error();
            room.map_or(ptr::null_mut(), <[u8]>::as_mut_ptr)
        }
        Err(err) => {
            set_last_error(err);
            ptr::null_mut()
        }
    }
}

/// The host wrote `len` of ReadAt `ticket`'s bytes where `wcs_sp_read_room` said.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_read_landed(
    p: *mut StreamPoolHandle,
    ticket: u32,
    len: u32,
) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_read_landed", 0);
    }
    match (*p).0.read_landed(ticket, len as usize) {
        Ok(()) => {
            clear_last_error();
            1
        }
        Err(err) => {
            set_last_error(err);
            0
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_error_ptr(p: *mut StreamPoolHandle) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    match (*p).0.error() {
        Some(err) => err.as_str().as_ptr(),
        None => ptr::null(),
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_error_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.error().map_or(0, |err| err.as_str().len() as u32)
}

/// The session's error's [`ErrorClass::code`](wcol_data::error::ErrorClass::code); 0 when it
/// has none.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_error_class(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.error().map_or(0, |err| err.class().code())
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_op(p: *mut StreamPoolHandle) -> u8 {
    if p.is_null() {
        return 0;
    }
    (*p).0.spill_op()
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_append_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.spill_append_bytes().len() as u32
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_append_ptr(p: *mut StreamPoolHandle) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    let slice = (*p).0.spill_append_bytes();
    if slice.is_empty() {
        ptr::null()
    } else {
        slice.as_ptr()
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_run_upload_len(p: *mut StreamPoolHandle) -> u32 {
    if p.is_null() {
        return 0;
    }
    (*p).0.spill_run_upload_body().len() as u32
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_run_upload_ptr(p: *mut StreamPoolHandle) -> *const u8 {
    if p.is_null() {
        return ptr::null();
    }
    let slice = (*p).0.spill_run_upload_body();
    if slice.is_empty() {
        ptr::null()
    } else {
        slice.as_ptr()
    }
}

/// Buffer for the pending run read; null on error. Fill it, then `wcs_sp_spill_complete`.
#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_read_slot(p: *mut StreamPoolHandle, len: u32) -> *mut u8 {
    if p.is_null() {
        return misused("wcs_sp_spill_read_slot", ptr::null_mut());
    }
    match (*p).0.spill_run_read_slot(len as usize) {
        Ok(slot) => {
            clear_last_error();
            slot
        }
        Err(err) => {
            set_last_error(err);
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn wcs_sp_spill_complete(p: *mut StreamPoolHandle, ok: u32) -> i32 {
    if p.is_null() {
        return misused("wcs_sp_spill_complete", -1);
    }
    match (*p).0.complete_spill(ok != 0) {
        Ok(()) => {
            clear_last_error();
            0
        }
        Err(err) => {
            set_last_error(err);
            -2
        }
    }
}

/// Length of [`STREAM_POOL_FFI`]; crates that keep the symbols alive size their copy by it.
pub const STREAM_POOL_FFI_LEN: usize = 36;

/// The stream pool's exports, kept alive by the node and coordinator cdylibs beside
/// `crate::ffi::memory::NODE_EXPORTED_FFI`.
pub static STREAM_POOL_FFI: [FfiSymbol; STREAM_POOL_FFI_LEN] = [
    FfiSymbol::of(wcs_sp_is_resident as *const ()),
    FfiSymbol::of(wcs_sp_command as *const ()),
    FfiSymbol::of(wcs_sp_response_ptr as *const ()),
    FfiSymbol::of(wcs_sp_response_len as *const ()),
    FfiSymbol::of(wcs_sp_open_echo as *const ()),
    FfiSymbol::of(wcs_sp_open_graph as *const ()),
    FfiSymbol::of(wcs_sp_close as *const ()),
    FfiSymbol::of(wcs_sp_step as *const ()),
    FfiSymbol::of(wcs_sp_in_ptr as *const ()),
    FfiSymbol::of(wcs_sp_in_free as *const ()),
    FfiSymbol::of(wcs_sp_in_commit as *const ()),
    FfiSymbol::of(wcs_sp_in_end as *const ()),
    FfiSymbol::of(wcs_sp_in_absent as *const ()),
    FfiSymbol::of(wcs_sp_out_len as *const ()),
    FfiSymbol::of(wcs_sp_out_ptr as *const ()),
    FfiSymbol::of(wcs_sp_out_release as *const ()),
    FfiSymbol::of(wcs_sp_out_done as *const ()),
    FfiSymbol::of(wcs_sp_out_changed as *const ()),
    FfiSymbol::of(wcs_sp_read_at_ticket as *const ()),
    FfiSymbol::of(wcs_sp_read_at_source as *const ()),
    FfiSymbol::of(wcs_sp_read_at_offset as *const ()),
    FfiSymbol::of(wcs_sp_read_at_len as *const ()),
    FfiSymbol::of(wcs_sp_complete_read_at as *const ()),
    FfiSymbol::of(wcs_sp_read_room as *const ()),
    FfiSymbol::of(wcs_sp_read_landed as *const ()),
    FfiSymbol::of(wcs_sp_take_read_at as *const ()),
    FfiSymbol::of(wcs_sp_error_ptr as *const ()),
    FfiSymbol::of(wcs_sp_error_len as *const ()),
    FfiSymbol::of(wcs_sp_error_class as *const ()),
    FfiSymbol::of(wcs_sp_spill_op as *const ()),
    FfiSymbol::of(wcs_sp_spill_append_len as *const ()),
    FfiSymbol::of(wcs_sp_spill_append_ptr as *const ()),
    FfiSymbol::of(wcs_sp_spill_run_upload_len as *const ()),
    FfiSymbol::of(wcs_sp_spill_run_upload_ptr as *const ()),
    FfiSymbol::of(wcs_sp_spill_read_slot as *const ()),
    FfiSymbol::of(wcs_sp_spill_complete as *const ()),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::memory::wcs_last_error_class;
    use wcol_data::error::ErrorClass;

    #[test]
    fn a_call_on_a_null_pool_records_a_bug_not_an_earlier_calls_error() {
        set_last_error(WcolError::new(ErrorClass::Retryable, "an earlier call's"));
        // SAFETY: a null pool is what the call checks for.
        let answered = unsafe { wcs_sp_command(ptr::null_mut(), 0, ptr::null(), 0) };
        assert_eq!(answered, 0);
        assert_eq!(wcs_last_error_class(), ErrorClass::Bug.code());
    }
}
