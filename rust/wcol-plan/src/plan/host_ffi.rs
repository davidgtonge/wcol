//! Coordinator FFI. SQL enters here, not in the engine.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory (writable for output buffers), and the host is single-threaded and never calls in
//! re-entrantly.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::cell::RefCell;
use std::slice;

use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::ffi::memory::{clear_last_error, set_last_error};

thread_local! {
    static PLAN_OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// A `POST /jobs` body (UTF-8 JSON) → `{"kind":..,"sources":[..]}`: the objects whose footers
/// [`wcol_plan_job`] needs, in order. Output at [`wcol_plan_output_ptr`].
#[no_mangle]
pub unsafe extern "C" fn wcol_job_sources(ptr: *const u8, len: u32) -> u32 {
    if ptr.is_null() || len == 0 {
        return fail(WcolError::new(ErrorClass::BadInput, "empty job body"));
    }
    let Ok(body) = std::str::from_utf8(slice::from_raw_parts(ptr, len as usize)) else {
        return fail(WcolError::new(
            ErrorClass::BadInput,
            "job body is not UTF-8",
        ));
    };
    match crate::plan::job_plan::job_sources(body) {
        Ok((request, sources)) => set_plan_output(
            crate::plan::job_plan::job_sources_json(&request, &sources).into_bytes(),
        ),
        Err(err) => fail(err.context("job")),
    }
}

/// An Iceberg table's metadata files read so far, a `u32` count then each one's bytes, → what to
/// read next, or the table ([`read_table`](crate::plan::iceberg_table::read_table)), as JSON at
/// [`wcol_plan_output_ptr`].
#[no_mangle]
pub unsafe extern "C" fn wcol_iceberg_table(ptr: *const u8, len: u32) -> u32 {
    if ptr.is_null() || len == 0 {
        return fail("empty table metadata request");
    }
    let mut input = slice::from_raw_parts(ptr, len as usize);
    let read = crate::plan::job_plan::take_byte_list(&mut input)
        .and_then(|read| crate::plan::iceberg_table::read_table(&read));
    match read {
        Ok(read) => {
            set_plan_output(crate::plan::iceberg_table::table_read_json(&read).into_bytes())
        }
        Err(err) => fail(err.context("iceberg table")),
    }
}

/// Build a page-compact concat program from shard footers (preserve row groups).
#[no_mangle]
pub unsafe extern "C" fn wcol_concat_program(ptr: *const u8, len: u32) -> u32 {
    if ptr.is_null() || len == 0 {
        return fail("empty concat program request");
    }
    match crate::plan::job_plan::concat_program_wire(slice::from_raw_parts(ptr, len as usize)) {
        Ok(out) => set_plan_output(out),
        Err(err) => fail(err.context("concat program")),
    }
}

/// Plan a job's next graph, after the steps run so far (see
/// [`plan_job_wire`](crate::plan::job_plan::plan_job_wire)). Output at [`wcol_plan_output_ptr`].
#[no_mangle]
pub unsafe extern "C" fn wcol_plan_job(ptr: *const u8, len: u32) -> u32 {
    if ptr.is_null() || len == 0 {
        return fail("empty job plan request");
    }
    match crate::plan::job_plan::plan_job_wire(slice::from_raw_parts(ptr, len as usize)) {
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
#[no_mangle]
pub extern "C" fn wcol_plan_output_ptr() -> *const u8 {
    PLAN_OUTPUT.with(|cell| cell.borrow().as_ptr())
}

/// Function address kept alive by the cdylib. `*const ()` is not `Sync`.
/// The pointer is intentionally unread; the relocation is the point.
#[allow(dead_code)]
#[derive(Clone, Copy)]
pub struct FfiSymbol(*const ());
unsafe impl Sync for FfiSymbol {}
unsafe impl Send for FfiSymbol {}

/// C ABI exports. The `wcol` cdylib copies this into a `#[used]` static so the linker
/// keeps the symbols when this crate is only an rlib dependency.
pub const EXPORTED_FFI_LEN: usize = 5;

pub static EXPORTED_FFI: [FfiSymbol; EXPORTED_FFI_LEN] = [
    FfiSymbol(wcol_plan_output_ptr as *const ()),
    FfiSymbol(wcol_job_sources as *const ()),
    FfiSymbol(wcol_plan_job as *const ()),
    FfiSymbol(wcol_iceberg_table as *const ()),
    FfiSymbol(wcol_concat_program as *const ()),
];

/// Record `error`, a bare message a bug, and answer the failure.
fn fail(error: impl Into<WcolError>) -> u32 {
    set_last_error(error.into());
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_exec::ffi::memory::wcs_last_error_class;

    #[test]
    fn an_empty_job_body_is_the_requests_failure() {
        // SAFETY: a null body is what the call checks for.
        let answered = unsafe { wcol_job_sources(std::ptr::null(), 0) };
        assert_eq!(answered, 0);
        assert_eq!(wcs_last_error_class(), ErrorClass::BadInput.code());
    }
}
