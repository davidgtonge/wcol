//! The coordinator's client JSON export ([`json`](crate::tasks::finalise::json)).
//!
//! # Safety
//!
//! Each `(ptr, len)` pair names `len` valid bytes in Wasm memory, and the host is
//! single-threaded and never calls in re-entrantly.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use std::cell::RefCell;
use std::slice;

use super::memory::{clear_last_error, set_last_error, FfiSymbol};
use crate::tasks::finalise::json::{decode_result_columns, rows_json};
use wcol_data::error::WcolError;

thread_local! {
    static RESULT_OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Result JSON (`{"columns":[..],"rows":[[..],..]}`) at the client edge, from a root that sends
/// row frames: one on a node, or a footer answer (a root on the coordinator's slot writes the
/// JSON itself). `columns` is the result-column trailer of the planner's job graph. `data` is
/// the root task's WCS1 row frames. `row_cap` (`0`: none) bounds the rows printed; a capped
/// body carries `"truncated":true`.
/// Returns the byte length (read it at [`wcol_result_output_ptr`]), or `0` with the last error.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_result_json(
    columns_ptr: *const u8,
    columns_len: u32,
    data_ptr: *const u8,
    data_len: u32,
    row_cap: u32,
) -> u32 {
    if columns_ptr.is_null() || columns_len == 0 || (data_ptr.is_null() && data_len > 0) {
        return fail("result json needs columns");
    }
    let columns =
        match decode_result_columns(slice::from_raw_parts(columns_ptr, columns_len as usize)) {
            Ok(columns) => columns,
            Err(err) => return fail(format!("result columns: {err:?}")),
        };
    let data: &[u8] = if data_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(data_ptr, data_len as usize)
    };
    let json = match rows_json(&columns, data, row_cap) {
        Ok(json) => json,
        Err(err) => return fail(err.context("result json")),
    };
    match u32::try_from(json.len()) {
        Ok(n) => {
            RESULT_OUTPUT.with(|cell| *cell.borrow_mut() = json.into_bytes());
            clear_last_error();
            n
        }
        Err(_) => fail("result json exceeds 4 GiB"),
    }
}

/// Bytes of the last [`wcol_result_json`] result; valid until the next call.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcol_result_output_ptr() -> *const u8 {
    RESULT_OUTPUT.with(|cell| cell.borrow().as_ptr())
}

fn fail(error: impl Into<WcolError>) -> u32 {
    set_last_error(error.into());
    0
}

pub static JSON_FFI: [FfiSymbol; 2] = [
    FfiSymbol::of(wcol_result_json as *const ()),
    FfiSymbol::of(wcol_result_output_ptr as *const ()),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::memory::wcs_last_error_class;
    use crate::tasks::finalise::json::{encode_result_columns, Print, ResultColumn};
    use wcol_data::error::ErrorClass;
    use wcol_data::{OwnedWcolBatch, RowBatchWcsEgress};

    #[test]
    fn rows_cut_off_by_a_lost_producer_may_be_retried() {
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, vec![7], vec![1]);
        batch.set_row_count(1).unwrap();
        let mut egress = RowBatchWcsEgress::new();
        egress.push_batch(batch).unwrap();
        egress.push_end().unwrap();
        let whole = egress.drain_to_vec().unwrap();
        let columns = encode_result_columns(&[ResultColumn {
            name: "k".into(),
            column: 0,
            print: Print::Plain,
        }]);
        let cut = &whole[..whole.len() - 1];
        // SAFETY: both slices are live for the call.
        let answered = unsafe {
            wcol_result_json(
                columns.as_ptr(),
                columns.len() as u32,
                cut.as_ptr(),
                cut.len() as u32,
                0,
            )
        };
        assert_eq!(answered, 0);
        assert_eq!(wcs_last_error_class(), ErrorClass::Retryable.code());
    }
}
