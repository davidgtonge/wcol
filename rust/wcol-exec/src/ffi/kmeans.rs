//! The coordinator's K-means exports: merging residents' moments and samples, preparing,
//! merging and updating centroids. Resident compute runs in the node build's tasks.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory, a pointer passed to `wcs_dealloc` came from `wcs_alloc` with the same length, a
//! handle pointer is null or live (not yet closed), and the host is single-threaded and never
//! calls in re-entrantly.

// The shared contract above covers each `unsafe extern "C"` export.
#![allow(clippy::missing_safety_doc)]

use super::memory::{bytes_at, clear_last_error, set_last_error, FfiSymbol};
use std::cell::RefCell;

use crate::kernels::kmeans::{IterativeKernel, KMeansConfig, KMeansKernel};

use wcol_data::error::{ErrorClass, WcolError};

/// Record `error`, a bare message a bug, and answer the failure.
fn fail(error: impl Into<WcolError>) -> u32 {
    set_last_error(error.into());
    0
}

use crate::kernels::kmeans::wire::{
    decode_kmeans_moments, encode_kmeans_moments, encode_kmeans_normalization, kmeans_normalization,
};

thread_local! {
    static ITERATIVE_OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Merge compact per-resident moments and bounded initialization samples in Rust.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iterative_kmeans_merge_moments(
    left_ptr: *const u8,
    left_len: u32,
    right_ptr: *const u8,
    right_len: u32,
    dimensions: u32,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let (left, right) = unsafe { (bytes_at(left_ptr, left_len), bytes_at(right_ptr, right_len)) };
    let (Some(left @ [_, ..]), Some(right @ [_, ..])) = (left, right) else {
        return fail("invalid K-means moments merge request");
    };
    if dimensions == 0 {
        return fail("invalid K-means moments merge request");
    }
    let dims = dimensions as usize;
    let (mut left, mut left_sample) = match decode_kmeans_moments(left, dims) {
        Ok(value) => value,
        Err(error) => return fail(error),
    };
    let (right, right_sample) = match decode_kmeans_moments(right, dims) {
        Ok(value) => value,
        Err(error) => return fail(error),
    };
    if let Err(error) = left.merge(&right) {
        return fail(format!("iterative moments merge: {error:?}"));
    }
    let remaining_rows = 4096usize.saturating_sub(left_sample.len() / dims);
    left_sample.extend(right_sample.into_iter().take(dims * remaining_rows));
    store_iterative_output(encode_kmeans_moments(&left, &left_sample))
}

/// Compute global normalization and deterministic initial centroids in Rust.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iterative_kmeans_prepare(
    moments_ptr: *const u8,
    moments_len: u32,
    dimensions: u32,
    clusters: u32,
    max_iterations: u32,
    tolerance: f64,
    seed: u64,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let Some(moments @ [_, ..]) = (unsafe { bytes_at(moments_ptr, moments_len) }) else {
        return fail("invalid K-means prepare request");
    };
    if dimensions == 0 || clusters == 0 || max_iterations == 0 {
        return fail("invalid K-means prepare request");
    }
    let dims = dimensions as usize;
    let (moments, sample) = match decode_kmeans_moments(moments, dims) {
        Ok(value) => value,
        Err(error) => return fail(error),
    };
    // No rows to train on: the query selected none.
    if sample.is_empty() {
        return fail(WcolError::new(
            ErrorClass::BadInput,
            "K-means initialization sample is empty",
        ));
    }
    let (means, scales) = kmeans_normalization(&moments);
    let normalized: Vec<f32> = sample
        .chunks_exact(dims)
        .flat_map(|row| {
            row.iter().enumerate().map(|(column, value)| {
                if value.is_nan() || scales[column] == 0.0 {
                    0.0
                } else {
                    ((value - means[column]) / scales[column]) as f32
                }
            })
        })
        .collect();
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: clusters as usize,
            dimensions: dims,
            max_iterations,
            tolerance,
        },
    };
    let state = match kernel
        .seeded_centroids(&normalized, seed)
        .and_then(|state| kernel.encode_state(&state))
    {
        Ok(bytes) => bytes,
        Err(error) => return fail(format!("iterative centroid seed: {error:?}")),
    };
    let normalization = encode_kmeans_normalization(&means, &scales);
    let mut output = Vec::with_capacity(12 + state.len() + normalization.len());
    output.extend_from_slice(b"WKP1");
    output.extend_from_slice(&(state.len() as u32).to_le_bytes());
    output.extend_from_slice(&state);
    output.extend_from_slice(&(normalization.len() as u32).to_le_bytes());
    output.extend_from_slice(&normalization);
    store_iterative_output(output)
}

/// Merge two versioned K-means partials using the shared Rust kernel.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iterative_kmeans_merge(
    left_ptr: *const u8,
    left_len: u32,
    right_ptr: *const u8,
    right_len: u32,
    dimensions: u32,
    clusters: u32,
    max_iterations: u32,
    tolerance: f64,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let (left, right) = unsafe { (bytes_at(left_ptr, left_len), bytes_at(right_ptr, right_len)) };
    let (Some(left @ [_, ..]), Some(right @ [_, ..])) = (left, right) else {
        return fail("invalid iterative partial merge request");
    };
    if dimensions == 0 || clusters == 0 || max_iterations == 0 {
        return fail("invalid iterative partial merge request");
    }
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: clusters as usize,
            dimensions: dimensions as usize,
            max_iterations,
            tolerance,
        },
    };
    let left = match kernel.decode_partial(left) {
        Ok(partial) => partial,
        Err(error) => return fail(format!("iterative partial decode: {error:?}")),
    };
    let right = match kernel.decode_partial(right) {
        Ok(partial) => partial,
        Err(error) => return fail(format!("iterative partial decode: {error:?}")),
    };
    match kernel
        .merge(left, right)
        .and_then(|partial| kernel.encode_partial(&partial))
    {
        Ok(output) => store_iterative_output(output),
        Err(error) => fail(format!("iterative partial merge: {error:?}")),
    }
}

/// Apply one merged partial to global state. Output: `WKR1`, convergence byte, state length,
/// encoded state, then this round's inertia as f64.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iterative_kmeans_update(
    state_ptr: *const u8,
    state_len: u32,
    partial_ptr: *const u8,
    partial_len: u32,
    dimensions: u32,
    clusters: u32,
    max_iterations: u32,
    tolerance: f64,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let (state, partial) = unsafe {
        (
            bytes_at(state_ptr, state_len),
            bytes_at(partial_ptr, partial_len),
        )
    };
    let (Some(state @ [_, ..]), Some(partial @ [_, ..])) = (state, partial) else {
        return fail("invalid iterative global update request");
    };
    if dimensions == 0 || clusters == 0 || max_iterations == 0 {
        return fail("invalid iterative global update request");
    }
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: clusters as usize,
            dimensions: dimensions as usize,
            max_iterations,
            tolerance,
        },
    };
    let mut state = match kernel.decode_state(state) {
        Ok(state) => state,
        Err(error) => return fail(format!("iterative state decode: {error:?}")),
    };
    let partial = match kernel.decode_partial(partial) {
        Ok(partial) => partial,
        Err(error) => return fail(format!("iterative partial decode: {error:?}")),
    };
    let inertia = partial.inertia;
    let converged = match kernel.update(&mut state, partial) {
        Ok(converged) => converged,
        Err(error) => return fail(format!("iterative state update: {error:?}")),
    };
    let state = match kernel.encode_state(&state) {
        Ok(state) => state,
        Err(error) => return fail(format!("iterative state encode: {error:?}")),
    };
    let mut output = Vec::with_capacity(17 + state.len());
    output.extend_from_slice(b"WKR1");
    output.push(u8::from(converged));
    output.extend_from_slice(&(state.len() as u32).to_le_bytes());
    output.extend_from_slice(&state);
    output.extend_from_slice(&inertia.to_le_bytes());
    store_iterative_output(output)
}

/// Decode global state inside Rust and serialize the centroid values for the model artifact.
#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub unsafe extern "C" fn wcol_iterative_kmeans_centroids_json(
    state_ptr: *const u8,
    state_len: u32,
    dimensions: u32,
    clusters: u32,
    max_iterations: u32,
    tolerance: f64,
) -> u32 {
    // SAFETY: the host's bytes, lent for the call.
    let Some(state @ [_, ..]) = (unsafe { bytes_at(state_ptr, state_len) }) else {
        return fail("invalid iterative state serialization request");
    };
    if dimensions == 0 || clusters == 0 {
        return fail("invalid iterative state serialization request");
    }
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: clusters as usize,
            dimensions: dimensions as usize,
            max_iterations: max_iterations.max(1),
            tolerance,
        },
    };
    let state = match kernel.decode_state(state) {
        Ok(state) => state,
        Err(error) => return fail(format!("iterative state decode: {error:?}")),
    };
    let values = state
        .centroids
        .iter()
        .map(f64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    store_iterative_output(format!("{{\"centroids\":[{values}]}}").into_bytes())
}

fn store_iterative_output(output: Vec<u8>) -> u32 {
    match u32::try_from(output.len()) {
        Ok(len) => {
            ITERATIVE_OUTPUT.with(|cell| *cell.borrow_mut() = output);
            clear_last_error();
            len
        }
        Err(_) => fail("iterative output exceeds 4 GiB"),
    }
}

#[cfg_attr(target_arch = "wasm32", no_mangle)]
pub extern "C" fn wcol_iterative_kmeans_output_ptr() -> *const u8 {
    ITERATIVE_OUTPUT.with(|output| output.borrow().as_ptr())
}

/// Coordinator-only K-means kernel operations. Resident compute remains in the node bundle.
pub static ITERATIVE_COORDINATOR_FFI: [FfiSymbol; 6] = [
    FfiSymbol::of(wcol_iterative_kmeans_merge_moments as *const ()),
    FfiSymbol::of(wcol_iterative_kmeans_prepare as *const ()),
    FfiSymbol::of(wcol_iterative_kmeans_output_ptr as *const ()),
    FfiSymbol::of(wcol_iterative_kmeans_merge as *const ()),
    FfiSymbol::of(wcol_iterative_kmeans_update as *const ()),
    FfiSymbol::of(wcol_iterative_kmeans_centroids_json as *const ()),
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffi::memory::wcs_last_error_class;
    use crate::kernels::kmeans::FeatureMoments;

    #[test]
    fn training_on_no_rows_is_the_requests_failure() {
        let moments = FeatureMoments {
            counts: vec![0],
            sums: vec![0.0],
            sum_squares: vec![0.0],
        };
        let bytes = encode_kmeans_moments(&moments, &[]);
        // SAFETY: `bytes` is live for the call.
        let answered = unsafe {
            wcol_iterative_kmeans_prepare(bytes.as_ptr(), bytes.len() as u32, 1, 2, 10, 0.0, 42)
        };
        assert_eq!(answered, 0);
        assert_eq!(wcs_last_error_class(), ErrorClass::BadInput.code());
    }
}
