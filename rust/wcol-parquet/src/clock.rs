//! Native batch clocks for source split, and for the tasks that scan. Wasm has no clock here,
//! where `Instant::now` panics, so the counters stay 0.

#[cfg(not(target_arch = "wasm32"))]
use std::time::Instant;

/// Exclusive nanoseconds of page load versus value decode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceNs {
    /// Header parse, feeding stored bytes, decompression into the page arena.
    pub decompress: u64,
    /// Decoding those pages into the batch (offsets and bytes for PLAIN strings).
    pub decode: u64,
}

impl SourceNs {
    pub fn absorb(&mut self, other: Self) {
        self.decompress += other.decompress;
        self.decode += other.decode;
    }
}

/// A clock reading: none on Wasm.
#[derive(Clone, Copy)]
pub struct Tick(#[cfg(not(target_arch = "wasm32"))] Instant);

pub fn tick() -> Tick {
    Tick(
        #[cfg(not(target_arch = "wasm32"))]
        Instant::now(),
    )
}

/// Nanoseconds since `tick`.
pub fn since(tick: Tick) -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    return u64::try_from(tick.0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    #[cfg(target_arch = "wasm32")]
    {
        let _ = tick;
        0
    }
}
