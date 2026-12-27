//! Coordinator FFI. SQL enters here, not in the engine.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory (writable for output buffers), and the host is single-threaded and never calls in
//! re-entrantly.

#![expect(
    clippy::missing_safety_doc,
    reason = "the shared contract above covers each `unsafe extern \"C\"` export"
)]
#![expect(unsafe_code, reason = "the exports read what the host's pointers name")]

use crate::plan::refusal::bad_input;
use std::cell::RefCell;

use wcol_data::error::WcolError;
use wcol_exec::ffi::memory::{bytes_at, clear_last_error, set_last_error, FfiSymbol};

thread_local! {
    static PLAN_OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// A `POST /jobs` body (UTF-8 JSON) → `{"kind":..,"sources":[..]}`: the objects whose footers
/// [`wcol_plan_job`] needs, in order, and the Iceberg tables whose data files are. Output at
/// [`wcol_plan_output_ptr`].
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_job_sources(ptr: *const u8, len: u32) -> u32 {
    // SAFETY: the host's request, lent for the call.
    let Some(request @ [_, ..]) = (unsafe { bytes_at(ptr, len) }) else {
        return fail(bad_input("empty job body"));
    };
    let Ok(body) = std::str::from_utf8(request) else {
        return fail(bad_input("job body is not UTF-8"));
    };
    let sources = crate::plan::job_plan::job_sources(body)
        .and_then(|(job, _)| crate::plan::job_plan::job_sources_json(&job.request));
    match sources {
        Ok(sources) => set_plan_output(sources.into_bytes()),
        Err(err) => fail(err.context("job")),
    }
}

/// A job's JSON body as bytes, a `u32`, which of its Iceberg tables, then that table's metadata
/// files read so far, a `u32` count then each one's bytes, → what to read next, or the table
/// (`iceberg_table`), as JSON at
/// [`wcol_plan_output_ptr`].
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iceberg_table(ptr: *const u8, len: u32) -> u32 {
    // SAFETY: the host's request, lent for the call.
    let Some(input @ [_, ..]) = (unsafe { bytes_at(ptr, len) }) else {
        return fail("empty table metadata request");
    };
    match crate::plan::iceberg_table::read_table_wire(input) {
        Ok(read) => set_plan_output(read.into_bytes()),
        Err(err) => fail(err.context("iceberg table")),
    }
}

/// One step of an append to an Iceberg table (`iceberg_append`): a `u32` count of byte strings,
/// each a `u32` length then its bytes, the first JSON that names the step → a `u32` length, that
/// much JSON, then the file the step made, at [`wcol_plan_output_ptr`].
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iceberg_append(ptr: *const u8, len: u32) -> u32 {
    // SAFETY: the host's request, lent for the call.
    let Some(input @ [_, ..]) = (unsafe { bytes_at(ptr, len) }) else {
        return fail("empty table append request");
    };
    match crate::plan::iceberg_append::append_wire(input) {
        Ok(out) => set_plan_output(out),
        Err(err) => fail(err.context("iceberg append")),
    }
}

/// Build a page-compact concat program from shard footers (preserve row groups).
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_concat_program(ptr: *const u8, len: u32) -> u32 {
    // SAFETY: the host's request, lent for the call.
    let Some(request @ [_, ..]) = (unsafe { bytes_at(ptr, len) }) else {
        return fail("empty concat program request");
    };
    match crate::plan::job_plan::concat_program_wire(request) {
        Ok(out) => set_plan_output(out),
        Err(err) => fail(err.context("concat program")),
    }
}

/// Plan a job's next graph, after the steps run so far (see
/// [`plan_job_wire`](crate::plan::job_plan::plan_job_wire)). Output at [`wcol_plan_output_ptr`].
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_plan_job(ptr: *const u8, len: u32) -> u32 {
    // SAFETY: the host's request, lent for the call.
    let Some(request @ [_, ..]) = (unsafe { bytes_at(ptr, len) }) else {
        return fail("empty job plan request");
    };
    match crate::plan::job_plan::plan_job_wire(request) {
        Ok(out) => set_plan_output(out),
        Err(err) => fail(err.context("plan job")),
    }
}

fn set_plan_output(out: Vec<u8>) -> u32 {
    match u32::try_from(out.len()) {
        Ok(n) => {
            PLAN_OUTPUT.with(|cell| *cell.borrow_mut() = out);
            clear_last_error();
            n
        }
        Err(_) => fail("plan output exceeds 4 GiB"),
    }
}

/// Bytes of the last planner call's result; valid until the next call.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcol_plan_output_ptr() -> *const u8 {
    PLAN_OUTPUT.with(|cell| cell.borrow().as_ptr())
}

/// C ABI exports. The `wcol` cdylib copies this into a `#[used]` static so the linker
/// keeps the symbols when this crate is only an rlib dependency.
pub const EXPORTED_FFI_LEN: usize = 6;

pub static EXPORTED_FFI: [FfiSymbol; EXPORTED_FFI_LEN] = [
    FfiSymbol::of(wcol_plan_output_ptr as *const ()),
    FfiSymbol::of(wcol_job_sources as *const ()),
    FfiSymbol::of(wcol_plan_job as *const ()),
    FfiSymbol::of(wcol_iceberg_table as *const ()),
    FfiSymbol::of(wcol_iceberg_append as *const ()),
    FfiSymbol::of(wcol_concat_program as *const ()),
];

/// Record `error`, a bare message a bug, and answer the failure.
fn fail(error: impl Into<WcolError>) -> u32 {
    set_last_error(error.into());
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::error::ErrorClass;
    use wcol_exec::ffi::memory::wcs_last_error_class;

    #[test]
    fn an_empty_job_body_is_the_requests_failure() {
        // SAFETY: a null body is what the call checks for.
        let answered = unsafe { wcol_job_sources(std::ptr::null(), 0) };
        assert_eq!(answered, 0);
        assert_eq!(wcs_last_error_class(), ErrorClass::BadInput.code());
    }
}
