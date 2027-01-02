//! What only a native host runs, kept out of the Wasm modules by its type.

/// That the host is native. What only such a host's programs hold has one. A Wasm build has no value
/// of it, so that the compiler leaves out of the module whatever would read such a program.
#[cfg(feature = "native")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeHost;

#[cfg(not(feature = "native"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeHost {}

impl NativeHost {
    /// Whether this build is one's.
    #[cfg(feature = "native")]
    pub const HERE: Option<Self> = Some(Self);
    #[cfg(not(feature = "native"))]
    pub const HERE: Option<Self> = None;
}
