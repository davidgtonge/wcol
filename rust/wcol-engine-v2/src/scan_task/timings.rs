//! Where a scan task's time goes, counted natively for benchmarks. Wasm has no clock here, so
//! there the counters stay 0. Each count is one clock read either side of a batch's work, not
//! a row's.

#[cfg(not(target_arch = "wasm32"))]
use std::time::Instant;

/// Nanoseconds of a scan task's steps, by what they did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timings {
    /// Scanner v2 steps: decoding, reads taken, batches lent.
    pub source: u64,
    /// The filter's selection of each batch.
    pub filter: u64,
    /// A combine keying its rows, or a row output's projection and copy.
    pub build: u64,
    /// The combiner giving a combine's keys their groups, and updating their states.
    pub merge: u64,
    /// Frames encoded and written to ports.
    pub write: u64,
}

/// A clock reading.
#[derive(Clone, Copy)]
pub(super) struct Tick(#[cfg(not(target_arch = "wasm32"))] Instant);

pub(super) fn tick() -> Tick {
    Tick(
        #[cfg(not(target_arch = "wasm32"))]
        Instant::now(),
    )
}

/// Nanoseconds since `tick`.
pub(super) fn since(tick: Tick) -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    return u64::try_from(tick.0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    #[cfg(target_arch = "wasm32")]
    {
        let _ = tick;
        0
    }
}
