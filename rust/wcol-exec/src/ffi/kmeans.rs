//! The coordinator's K-means exports: merging residents' moments and samples, preparing,
//! merging and updating centroids. Resident compute runs in the node build's tasks.
//!
//! # Safety
//!
//! Every export shares one contract: each `(ptr, len)` pair names `len` valid bytes in Wasm
//! memory, a pointer passed to `wcs_dealloc` came from `wcs_alloc` with the same length, a
//! handle pointer is null or live (not yet closed), and the host is single-threaded and never
//! calls in re-entrantly.

#![expect(
    clippy::missing_safety_doc,
    reason = "the shared contract above covers each `unsafe extern \"C\"` export"
)]

use super::memory::{bytes_at, recorded, FfiSymbol};
use std::cell::RefCell;

use crate::kernels::kmeans::{standardize, KMeansConfig, KMeansError, KMeansKernel};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::kernels::kmeans::wire::{
    decode_kmeans_moments, encode_kmeans_moments, encode_kmeans_normalization,
};

thread_local! {
    static ITERATIVE_OUTPUT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Answer a call with its output's length, the output kept for the host to read; or with 0, its
/// error recorded.
fn answer(output: WcolResult<Vec<u8>>) -> u32 {
    let kept = output.and_then(|output| {
        let len = u32::try_from(output.len()).map_err(|_| "iterative output exceeds 4 GiB")?;
        ITERATIVE_OUTPUT.set(output);
        Ok(len)
    });
    recorded(kept).unwrap_or(0)
}

/// A kernel's failure at `step`, as an error.
fn failed(step: &'static str) -> impl Fn(KMeansError) -> WcolError {
    move |error| format!("{step}: {error:?}").into()
}

/// The kernel a call asks for; `None` for one of no dimensions, clusters or iterations.
fn kernel(
    dimensions: u32,
    clusters: u32,
    max_iterations: u32,
    tolerance: f64,
) -> Option<KMeansKernel> {
    let config = KMeansConfig {
        clusters: clusters as usize,
        dimensions: dimensions as usize,
        max_iterations,
        tolerance,
    };
    (dimensions > 0 && clusters > 0 && max_iterations > 0).then_some(KMeansKernel { config })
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
    let sides = unsafe { (bytes_at(left_ptr, left_len), bytes_at(right_ptr, right_len)) };
    answer(merge_moments(sides, dimensions as usize))
}

/// Two byte strings the host lends, each `None` where it lends none.
type Lent<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

fn merge_moments(sides: Lent<'_>, dims: usize) -> WcolResult<Vec<u8>> {
    let (Some(left @ [_, ..]), Some(right @ [_, ..]), 1..) = (sides.0, sides.1, dims) else {
        return Err("invalid K-means moments merge request".into());
    };
    let (mut left, mut left_sample) = decode_kmeans_moments(left, dims)?;
    let (right, right_sample) = decode_kmeans_moments(right, dims)?;
    left.merge(&right)
        .map_err(failed("iterative moments merge"))?;
    let remaining_rows = 4096usize.saturating_sub(left_sample.len() / dims);
    left_sample.extend(right_sample.into_iter().take(dims * remaining_rows));
    Ok(encode_kmeans_moments(&left, &left_sample))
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
    let kernel = kernel(dimensions, clusters, max_iterations, tolerance);
    // SAFETY: the host's bytes, lent for the call.
    answer(prepare(
        unsafe { bytes_at(moments_ptr, moments_len) },
        kernel,
        seed,
    ))
}

fn prepare(moments: Option<&[u8]>, kernel: Option<KMeansKernel>, seed: u64) -> WcolResult<Vec<u8>> {
    let (Some(moments @ [_, ..]), Some(kernel)) = (moments, kernel) else {
        return Err("invalid K-means prepare request".into());
    };
    let (moments, sample) = decode_kmeans_moments(moments, kernel.config.dimensions)?;
    // No rows to train on: the query selected none.
    if sample.is_empty() {
        return Err(WcolError::new(
            ErrorClass::BadInput,
            "K-means initialization sample is empty",
        ));
    }
    let (means, scales) = moments.normalization();
    let normalized = standardize(&sample, &means, &scales);
    let state = kernel
        .seeded_centroids(&normalized, seed)
        .and_then(|state| kernel.encode_state(&state))
        .map_err(failed("iterative centroid seed"))?;
    let normalization = encode_kmeans_normalization(&means, &scales);
    let mut output = Vec::with_capacity(12 + state.len() + normalization.len());
    output.extend_from_slice(b"WKP1");
    output.extend_from_slice(&(state.len() as u32).to_le_bytes());
    output.extend_from_slice(&state);
    output.extend_from_slice(&(normalization.len() as u32).to_le_bytes());
    output.extend_from_slice(&normalization);
    Ok(output)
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
    let kernel = kernel(dimensions, clusters, max_iterations, tolerance);
    // SAFETY: the host's bytes, lent for the call.
    let sides = unsafe { (bytes_at(left_ptr, left_len), bytes_at(right_ptr, right_len)) };
    answer(merge(sides, kernel))
}

fn merge(sides: Lent<'_>, kernel: Option<KMeansKernel>) -> WcolResult<Vec<u8>> {
    let ((Some(left @ [_, ..]), Some(right @ [_, ..])), Some(kernel)) = (sides, kernel) else {
        return Err("invalid iterative partial merge request".into());
    };
    let decode = failed("iterative partial decode");
    let left = kernel.decode_partial(left).map_err(&decode)?;
    let right = kernel.decode_partial(right).map_err(&decode)?;
    kernel
        .merge(left, right)
        .and_then(|partial| kernel.encode_partial(&partial))
        .map_err(failed("iterative partial merge"))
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
    let kernel = kernel(dimensions, clusters, max_iterations, tolerance);
    // SAFETY: the host's bytes, lent for the call.
    let (state, partial) = unsafe {
        (
            bytes_at(state_ptr, state_len),
            bytes_at(partial_ptr, partial_len),
        )
    };
    answer(update((state, partial), kernel))
}

fn update(sides: Lent<'_>, kernel: Option<KMeansKernel>) -> WcolResult<Vec<u8>> {
    let ((Some(state @ [_, ..]), Some(partial @ [_, ..])), Some(kernel)) = (sides, kernel) else {
        return Err("invalid iterative global update request".into());
    };
    let mut state = kernel
        .decode_state(state)
        .map_err(failed("iterative state decode"))?;
    let partial = kernel
        .decode_partial(partial)
        .map_err(failed("iterative partial decode"))?;
    let inertia = partial.inertia;
    let converged = kernel
        .update(&mut state, partial)
        .map_err(failed("iterative state update"))?;
    let state = kernel
        .encode_state(&state)
        .map_err(failed("iterative state encode"))?;
    let mut output = Vec::with_capacity(17 + state.len());
    output.extend_from_slice(b"WKR1");
    output.push(u8::from(converged));
    output.extend_from_slice(&(state.len() as u32).to_le_bytes());
    output.extend_from_slice(&state);
    output.extend_from_slice(&inertia.to_le_bytes());
    Ok(output)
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
    let kernel = kernel(dimensions, clusters, max_iterations.max(1), tolerance);
    // SAFETY: the host's bytes, lent for the call.
    answer(centroids_json(
        unsafe { bytes_at(state_ptr, state_len) },
        kernel,
    ))
}

fn centroids_json(state: Option<&[u8]>, kernel: Option<KMeansKernel>) -> WcolResult<Vec<u8>> {
    let (Some(state @ [_, ..]), Some(kernel)) = (state, kernel) else {
        return Err("invalid iterative state serialization request".into());
    };
    let state = kernel
        .decode_state(state)
        .map_err(failed("iterative state decode"))?;
    let values: Vec<_> = state.centroids.iter().map(f64::to_string).collect();
    Ok(format!("{{\"centroids\":[{}]}}", values.join(",")).into_bytes())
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
