//! Host + Rust memory samples for Parquet ingest plateau tests (I-05 acceptance).

/// Byte caps for one ingest pipeline instance (peak simultaneous, not steady-state only).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanMemoryBudget {
    pub compressed_bytes: usize,
    pub codec_scratch_bytes: usize,
    pub dictionary_bytes: usize,
    pub batch_bytes: usize,
    pub output_bytes: usize,
}

impl Default for ScanMemoryBudget {
    fn default() -> Self {
        Self::permissive_guardrails_only()
    }
}

impl ScanMemoryBudget {
    /// Default until callers pass an explicit ingest budget (`for_execution_group`, tests).
    pub fn permissive_guardrails_only() -> Self {
        Self {
            compressed_bytes: usize::MAX / 4,
            codec_scratch_bytes: usize::MAX / 4,
            dictionary_bytes: usize::MAX / 4,
            batch_bytes: usize::MAX / 4,
            output_bytes: usize::MAX / 4,
        }
    }

    /// Illustrative ingest-DO split (~32 MiB explicit working set). Not yet enforced end-to-end.
    pub fn ingest_do_example() -> Self {
        const MIB: usize = 1024 * 1024;
        Self {
            compressed_bytes: 4 * MIB,
            codec_scratch_bytes: 8 * MIB,
            dictionary_bytes: 8 * MIB,
            batch_bytes: 4 * MIB,
            output_bytes: 4 * MIB,
        }
    }

    /// Deliberately tight budget for Q3 plateau tests once ReadAt + streaming decode land.
    pub fn q3_acceptance_restrictive() -> Self {
        Self::ingest_do_example()
    }
}

/// One observation point (typically after finishing a row group's column chunks).
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestMemorySample {
    pub row_group: u32,
    pub rust_live_bytes: usize,
    pub rust_peak_bytes: usize,
    pub wasm_linear_bytes: usize,
    pub driver_chunk_in_flight: usize,
    pub driver_max_chunk_seen: usize,
    pub outstanding_http_requests: usize,
    pub http_reserved_bytes: usize,
}

impl IngestMemorySample {}

/// Host-side bytes the plateau harness tracks (ReadAt ring + prefetch credits).
#[derive(Debug, Clone, Copy, Default)]
pub struct DriverMemoryCounters {
    pub chunk_in_flight: usize,
    pub max_chunk_seen: usize,
    pub outstanding_http_requests: usize,
    pub http_reserved_bytes: usize,
}

impl DriverMemoryCounters {}

#[derive(Debug, Clone, Copy, Default)]
pub struct IngestMemoryHighWater {
    pub rust_live_bytes: usize,
    pub rust_peak_bytes: usize,
    pub wasm_linear_bytes: usize,
    pub driver_chunk_in_flight: usize,
    pub driver_max_chunk_seen: usize,
    pub http_reserved_bytes: usize,
}

impl IngestMemoryHighWater {
    pub fn observe(&mut self, sample: &IngestMemorySample) {
        self.rust_live_bytes = self.rust_live_bytes.max(sample.rust_live_bytes);
        self.rust_peak_bytes = self.rust_peak_bytes.max(sample.rust_peak_bytes);
        self.wasm_linear_bytes = self.wasm_linear_bytes.max(sample.wasm_linear_bytes);
        self.driver_chunk_in_flight = self
            .driver_chunk_in_flight
            .max(sample.driver_chunk_in_flight);
        self.driver_max_chunk_seen = self.driver_max_chunk_seen.max(sample.driver_max_chunk_seen);
        self.http_reserved_bytes = self.http_reserved_bytes.max(sample.http_reserved_bytes);
    }
}
