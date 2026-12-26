//! Files elsewhere than on this machine, read by byte ranges: objects of S3, and of storage that
//! speaks its protocol ([`s3`]), and files at URLs ([`web`]).
//!
//! One client ([`client`]) asks for both: at most so many requests at once ([`turns`]), each sent
//! again where that may help, or for what is left of an answer that falls far behind the others
//! ([`traffic`]), and no answer taken for what it is not. A [`RemoteFile`] is a file
//! as it was when it was opened, and a read of any later version of it fails.
//!
//! Nothing here reads the environment, a file or the network, or sets TLS up, before it is asked
//! for a file.

#![forbid(unsafe_code)]
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

mod addresses;
pub mod aws;
pub mod client;
pub mod concurrent;
mod file;
pub mod identity;
pub mod s3;
pub mod service;
mod settings;
pub mod sign;
#[cfg(test)]
mod tests;
mod ticks;
mod traffic;
pub mod turns;
pub mod web;

pub use file::RemoteFile;
