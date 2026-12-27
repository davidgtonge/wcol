//! A simulated host drives the reducer through arbitrary fragmentation, stream interleaving,
//! spill boundaries, deferred and stale completions and failures. Inputs are nodes' partials as
//! partial frames, and the old engine's partial merge, kept in `common/partials.rs`, is the oracle.
//!
//! Float sums use whole numbers so they are exact in any order: the reducer and the oracle
//! merge in different orders, and only rounding could tell them apart. MIN and MAX of floats
//! also see NaN and ±0, which every merge order must agree on.

mod alloc;
mod approx;
mod combiner;
mod distinct;
mod failures;
mod groups;
mod host;
mod inputs;
mod limit;
mod memory;
mod oracle;
mod output;
#[path = "../common/partials.rs"]
mod partials;
mod spill;
