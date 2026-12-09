//! Where a scan task's time goes, counted natively for benchmarks. Wasm has no clock here, so
//! there the counters stay 0. Each count is one clock read either side of a batch's work, not
//! a row's.

pub(crate) use wcol_scanner_v2::clock::{since, tick};

/// Nanoseconds of a scan task's steps, by what they did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timings {
    /// Scanner v2 steps: decoding, reads taken, batches lent.
    pub source: u64,
    /// Page load and decompression, inside [`Self::source`].
    pub decompress: u64,
    /// Decoding pages into the batch, inside [`Self::source`].
    pub decode: u64,
    /// The filter's selection of each batch.
    pub filter: u64,
    /// A row output's projection and copy. Combine scans leave this 0.
    pub build: u64,
    /// Canonical keys written (`put_key`) on the first pass of each batch.
    pub key: u64,
    /// Hashing, probing and inserting groups for those keys.
    pub lookup: u64,
    /// Aggregate updates of the groups just looked up.
    pub update: u64,
    /// Partitioning a full table and counting-sorting it into frames.
    pub flush: u64,
    /// Frames encoded and written to ports.
    pub write: u64,
    /// Canonical keys rebuilt after a mid-batch flush.
    pub resume: u64,
}

impl Timings {
    pub fn absorb(&mut self, other: Self) {
        self.source += other.source;
        self.decompress += other.decompress;
        self.decode += other.decode;
        self.filter += other.filter;
        self.build += other.build;
        self.key += other.key;
        self.lookup += other.lookup;
        self.update += other.update;
        self.flush += other.flush;
        self.write += other.write;
        self.resume += other.resume;
    }
}
