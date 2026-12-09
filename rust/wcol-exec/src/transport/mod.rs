//! The stream pool's mailboxes and ports, the buffer each port gets, and the spill protocol a
//! task speaks to its host.

pub mod port_budget;
pub mod spill;
pub mod stream_pool;
