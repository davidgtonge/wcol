//! What a task and its host move bytes through: the stream pool's ports, the buffer each port
//! gets, the spill protocol, and a task's runs as the host's operations. It knows no task.

pub mod port_budget;
pub mod ports;
pub(crate) mod runs;
pub mod spill;
