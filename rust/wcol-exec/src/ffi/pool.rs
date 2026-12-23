//! Wasm FFI for stream-pool mailboxes (up to 128 ingress / 128 egress).
//!
//! # Safety
//!
//! Every export shares one contract: a handle, which the host holds as an address, is null or a
//! live one from `wcs_sp_open_graph` that has not been passed to `wcs_sp_close`, and every
//! `(ptr, len)` pair names `len` readable bytes in Wasm memory. The host is single-threaded and
//! never calls into a handle re-entrantly.
//!
//! A handle's address is an `Option` of a reference or a box, whose C ABI is a pointer, null for
//! `None`: Rust can call those exports safely, and only the host can break their contract.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::ptr;

use crate::ffi::memory::{bytes_at, clear_last_error, set_last_error, FfiSymbol};
use wcol_data::error::WcolError;

use crate::transport::port_budget::Slots;
use crate::transport::spill::{RunParts, RUN_PART_BYTES};
use crate::transport::stream_pool::StreamPoolSession;

#[cfg(feature = "kmeans")]
pub mod resident;

pub struct StreamPoolHandle(pub StreamPoolSession);

/// Open the task `program` runs, its slots the sizes the planner counted ([`Slots::for_ports`]).
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_open_graph(
    program: *const u8,
    program_len: u32,
    input_ports: u32,
    output_ports: u32,
    budget_share: u32,
) -> Option<Box<StreamPoolHandle>> {
    // SAFETY: the host's program, lent for the call.
    let program = unsafe { bytes_at(program, program_len) };
    let Some(program) = program.filter(|program| !program.is_empty()) else {
        set_last_error(WcolError::from("wcs_sp_open_graph: empty program"));
        return None;
    };
    let slots = Slots::for_ports(input_ports as usize, output_ports as usize);
    let opened = StreamPoolSession::open_graph(
        program,
        input_ports,
        output_ports,
        slots.input as u32,
        slots.output as u32,
        budget_share,
        // Workers' runs are R2 objects.
        RunParts::Equal(RUN_PART_BYTES),
    );
    match opened {
        Ok(session) => {
            clear_last_error();
            Some(Box::new(StreamPoolHandle(session)))
        }
        Err(err) => {
            set_last_error(err);
            None
        }
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_close(p: Option<Box<StreamPoolHandle>>) {
    drop(p);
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_step(p: Option<&mut StreamPoolHandle>, budget: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.step(budget)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_ptr(p: Option<&mut StreamPoolHandle>, port: u32) -> *mut u8 {
    let Some(p) = p else {
        return ptr::null_mut();
    };
    p.0.input_ptr(port)
}

/// The bytes the host may write at `wcs_sp_in_ptr`: the port's slot size, or 0 while it is
/// full or has ended.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_free(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.input_free(port)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_commit(
    p: Option<&mut StreamPoolHandle>,
    port: u32,
    length: u32,
) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_in_commit", -1);
    };
    match p.0.input_commit(port, length) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_end(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_in_end", -1);
    };
    match p.0.input_end(port) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_absent(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_in_absent", -1);
    };
    match p.0.input_absent(port) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_len(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.output_len(port)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_ptr(p: Option<&mut StreamPoolHandle>, port: u32) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    p.0.output_ptr(port)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_release(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_out_release", -1);
    };
    match p.0.output_release(port) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_done(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.output_done(port)
}

/// The next output port with news, or -1 for none: the only ports whose waits the host checks
/// ([`StreamPoolSession::changed_output`]).
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_changed(p: Option<&mut StreamPoolHandle>) -> i32 {
    let Some(p) = p else {
        return -1;
    };
    p.0.changed_output().map_or(-1, |port| port as i32)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_ticket(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.read_at().0
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_source(p: Option<&mut StreamPoolHandle>) -> u16 {
    let Some(p) = p else {
        return 0;
    };
    p.0.read_at().1
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_offset(p: Option<&mut StreamPoolHandle>) -> u64 {
    let Some(p) = p else {
        return 0;
    };
    p.0.read_at().2
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.read_at().3
}

/// Claim the exposed ReadAt so the next step can expose another.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_take_read_at(p: Option<&mut StreamPoolHandle>) {
    if let Some(p) = p {
        p.0.take_read_at();
    }
}

/// Complete a claim's or a page copy's ReadAt with `len` bytes at `buf`, which must come from
/// `wcs_alloc(len)`. The pool takes the allocation over (the host must not free it), so a
/// fetch is kept without a second copy. A scan's read goes to `wcs_sp_read_room`.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcs_sp_complete_read_at(
    p: Option<&mut StreamPoolHandle>,
    ticket: u32,
    buf: *mut u8,
    len: u32,
) -> i32 {
    let bytes = if len == 0 || buf.is_null() {
        Vec::new()
    } else {
        // SAFETY: `wcs_alloc` allocates with `Layout::from_size_align(len, 1)`, which is the
        // layout a `Vec<u8>` of capacity `len` frees with, and the host gives the buffer up.
        unsafe { Vec::from_raw_parts(buf, len as usize, len as usize) }
    };
    let Some(p) = p else {
        return misused("wcs_sp_complete_read_at", 0);
    };
    match p.0.complete_read_at(ticket, bytes) {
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
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_room(
    p: Option<&mut StreamPoolHandle>,
    ticket: u32,
    len: u32,
) -> *mut u8 {
    let Some(p) = p else {
        return misused("wcs_sp_read_room", ptr::null_mut());
    };
    match p.0.read_room(ticket, len as usize) {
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
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_landed(
    p: Option<&mut StreamPoolHandle>,
    ticket: u32,
    len: u32,
) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_read_landed", 0);
    };
    match p.0.read_landed(ticket, len as usize) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    match p.0.error() {
        Some(err) => err.as_str().as_ptr(),
        None => ptr::null(),
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.error().map_or(0, |err| err.as_str().len() as u32)
}

/// The session's error's [`ErrorClass::code`](wcol_data::error::ErrorClass::code); 0 when it
/// has none.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_class(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.error().map_or(0, |err| err.class().code())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_op(p: Option<&mut StreamPoolHandle>) -> u8 {
    let Some(p) = p else {
        return 0;
    };
    p.0.spill_op()
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_append_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.spill_append_bytes().len() as u32
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_append_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    let slice = p.0.spill_append_bytes();
    if slice.is_empty() {
        ptr::null()
    } else {
        slice.as_ptr()
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_run_upload_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.0.spill_run_upload_body().len() as u32
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_run_upload_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    let slice = p.0.spill_run_upload_body();
    if slice.is_empty() {
        ptr::null()
    } else {
        slice.as_ptr()
    }
}

/// Buffer for the pending run read; null on error. Fill it, then `wcs_sp_spill_complete`.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_read_slot(p: Option<&mut StreamPoolHandle>, len: u32) -> *mut u8 {
    let Some(p) = p else {
        return misused("wcs_sp_spill_read_slot", ptr::null_mut());
    };
    match p.0.spill_run_read_slot(len as usize) {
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

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_complete(p: Option<&mut StreamPoolHandle>, ok: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_spill_complete", -1);
    };
    match p.0.complete_spill(ok != 0) {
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
pub const STREAM_POOL_FFI_LEN: usize = 31;

/// The stream pool's exports, kept alive by the node and coordinator cdylibs beside
/// `crate::ffi::memory::NODE_EXPORTED_FFI`.
pub static STREAM_POOL_FFI: [FfiSymbol; STREAM_POOL_FFI_LEN] = [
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
    use crate::tasks::finalise::{encode_finalise_program, FinaliseInput, FinaliseProgram};
    use wcol_data::error::ErrorClass;

    /// A pool's slots are the planner's: a host asks how much it may write, and is told the
    /// share of a port among as many.
    #[test]
    fn a_pools_slots_are_the_sizes_planned_for_its_ports() {
        for inputs in [1, 65, 128] {
            let program = encode_finalise_program(&FinaliseProgram {
                producer_count: inputs,
                input: FinaliseInput::Rows,
                catalog: Vec::new(),
                group_by: Vec::new(),
                aggregates: Vec::new(),
                computed: Vec::new(),
                steps: Vec::new(),
            });
            let len = program.len() as u32;
            // SAFETY: `program` outlives the open.
            let mut pool = unsafe { wcs_sp_open_graph(program.as_ptr(), len, inputs, 1, 1) };
            assert!(pool.is_some());
            let free = wcs_sp_in_free(pool.as_deref_mut(), 0);
            wcs_sp_close(pool);
            assert_eq!(free as usize, Slots::for_ports(inputs as usize, 1).input);
        }
    }

    #[test]
    fn a_call_on_a_null_pool_records_a_bug_not_an_earlier_calls_error() {
        set_last_error(WcolError::new(ErrorClass::Retryable, "an earlier call's"));
        assert_eq!(wcs_sp_spill_complete(None, 1), -1);
        assert_eq!(wcs_last_error_class(), ErrorClass::Bug.code());
    }
}
