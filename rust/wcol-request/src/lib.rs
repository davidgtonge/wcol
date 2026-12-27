//! What bounds a request of a server's, whoever answers it: how long it is wanted, and who watches
//! for its end ([`stop`]), and the memory that its answer holds until it is sent ([`room`]).

#![forbid(unsafe_code)]
#![warn(clippy::unwrap_used)]

pub mod room;
pub mod stop;
