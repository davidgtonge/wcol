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

#![expect(
    clippy::missing_safety_doc,
    reason = "the shared contract above covers each `unsafe extern \"C\"` export"
)]

use std::ptr;

use crate::ffi::memory::{bytes_at, recorded, set_last_error, FfiSymbol};
use wcol_data::error::WcolError;

use crate::stream_pool::{PoolPorts, StreamPoolSession};
use crate::transport::port_budget::Slots;
use crate::transport::spill::{HostAnswer, HostOp, RunParts, RUN_PART_BYTES};

mod op;
#[cfg(feature = "kmeans")]
pub mod resident;

pub struct StreamPoolHandle {
    pub(crate) session: StreamPoolSession,
    /// The waiting op's plan, as the host was last told it.
    plan: Vec<u8>,
}

impl StreamPoolHandle {
    /// The waiting op's plan in bytes, empty without one. A host asks for their place and their
    /// length in two calls, in either order: the second writes the same bytes to the same place.
    fn plan(&mut self) -> &[u8] {
        self.plan.clear();
        if let Some(op) = self.session.host_op() {
            op::encode(op, self.session.spill_session(), &mut self.plan);
        }
        &self.plan
    }
}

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
    let ports = PoolPorts {
        inputs: input_ports,
        outputs: output_ports,
        slots: Slots::for_ports(input_ports as usize, output_ports as usize),
    };
    let opened = StreamPoolSession::open_graph(
        program,
        ports,
        budget_share,
        // Workers' runs are R2 objects.
        RunParts::Equal(RUN_PART_BYTES),
    );
    recorded(opened).map(|session| {
        Box::new(StreamPoolHandle {
            session,
            plan: Vec::new(),
        })
    })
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
    p.session.step(budget)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_ptr(p: Option<&mut StreamPoolHandle>, port: u32) -> *mut u8 {
    let Some(p) = p else {
        return ptr::null_mut();
    };
    p.session.input_ptr(port)
}

/// The bytes the host may write at `wcs_sp_in_ptr`: the port's slot size, or 0 while it is
/// full or has ended.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_free(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.input_free(port)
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
    recorded(p.session.input_commit(port, length)).map_or(-2, |()| 0)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_end(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_in_end", -1);
    };
    recorded(p.session.input_end(port)).map_or(-2, |()| 0)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_in_absent(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_in_absent", -1);
    };
    recorded(p.session.input_absent(port)).map_or(-2, |()| 0)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_len(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.output_len(port)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_ptr(p: Option<&mut StreamPoolHandle>, port: u32) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    p.session.output_ptr(port)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_release(p: Option<&mut StreamPoolHandle>, port: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_out_release", -1);
    };
    recorded(p.session.output_release(port)).map_or(-2, |()| 0)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_done(p: Option<&mut StreamPoolHandle>, port: u32) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.output_done(port)
}

/// The next output port with news, or -1 for none: the only ports whose waits the host checks
/// ([`StreamPoolSession::changed_output`]).
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_out_changed(p: Option<&mut StreamPoolHandle>) -> i32 {
    let Some(p) = p else {
        return -1;
    };
    p.session.changed_output().map_or(-1, |port| port as i32)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_ticket(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.read_at().map_or(0, |read| read.ticket)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_source(p: Option<&mut StreamPoolHandle>) -> u16 {
    let Some(p) = p else {
        return 0;
    };
    p.session.read_at().map_or(0, |read| read.source)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_offset(p: Option<&mut StreamPoolHandle>) -> u64 {
    let Some(p) = p else {
        return 0;
    };
    p.session.read_at().map_or(0, |read| read.offset)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_read_at_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.read_at().map_or(0, |read| read.len)
}

/// Claim the exposed ReadAt so the next step can expose another.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_take_read_at(p: Option<&mut StreamPoolHandle>) {
    if let Some(p) = p {
        p.session.take_read_at();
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
    recorded(p.session.complete_read_at(ticket, bytes)).map_or(0, |()| 1)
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
    recorded(p.session.read_room(ticket, len as usize))
        .flatten()
        .map_or(ptr::null_mut(), <[u8]>::as_mut_ptr)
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
    recorded(p.session.read_landed(ticket, len as usize)).map_or(0, |()| 1)
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    match p.session.error() {
        Some(err) => err.as_str().as_ptr(),
        None => ptr::null(),
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.error().map_or(0, |err| err.as_str().len() as u32)
}

/// The session's error's [`ErrorClass::code`](wcol_data::error::ErrorClass::code); 0 when it
/// has none.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_error_class(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.session.error().map_or(0, |err| err.class().code())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_op(p: Option<&mut StreamPoolHandle>) -> u8 {
    let Some(p) = p else {
        return 0;
    };
    op::code(p.session.host_op())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_append_len(p: Option<&mut StreamPoolHandle>) -> u32 {
    let Some(p) = p else {
        return 0;
    };
    p.plan().len() as u32
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_append_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    let slice = p.plan();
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
    p.session.spill_run_upload_body().len() as u32
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_run_upload_ptr(p: Option<&mut StreamPoolHandle>) -> *const u8 {
    let Some(p) = p else {
        return ptr::null();
    };
    let slice = p.session.spill_run_upload_body();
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
    recorded(p.session.spill_run_read_slot(len as usize)).unwrap_or(ptr::null_mut())
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcs_sp_spill_complete(p: Option<&mut StreamPoolHandle>, ok: u32) -> i32 {
    let Some(p) = p else {
        return misused("wcs_sp_spill_complete", -1);
    };
    let answer = match p.session.host_op() {
        Some(HostOp::Grow(_)) => HostAnswer::growth(ok != 0),
        _ => HostAnswer::run(ok != 0),
    };
    recorded(p.session.complete_spill(answer)).map_or(-2, |()| 0)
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
    use crate::tasks::finalise::{
        encode_finalise_program, FinaliseInput, FinaliseProgram, RowsInput,
    };
    use wcol_data::error::ErrorClass;

    /// A pool's slots are the planner's: a host asks how much it may write, and is told the
    /// share of a port among as many.
    #[test]
    fn a_pools_slots_are_the_sizes_planned_for_its_ports() {
        for inputs in [1, 65, 128] {
            let program = encode_finalise_program(&FinaliseProgram {
                producer_count: inputs,
                input: FinaliseInput::Rows(RowsInput::PLAIN),
                tail: Default::default(),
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
