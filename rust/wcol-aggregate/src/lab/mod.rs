//! Lab only (feature `lab`, branch agg-cache-lab): cache-aware selective aggregation. A small
//! fixed-capacity cache keeps keys that repeat and forwards the rest raw, beside the
//! production combiner, reducer and partitioned spill, which it reuses. Not for production.

pub mod cache;
pub mod pipe;
pub mod work;

#[cfg(test)]
mod tests;
