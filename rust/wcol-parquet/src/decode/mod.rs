//! Generic decoding kernels. Consumers are supplied by [`crate::dispatch`]; adding a consumer
//! does not change these kernels.

pub mod delta;
pub mod plain;
