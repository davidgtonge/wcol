//! The keys a join's build side sends, by which its probe side leaves out rows that match none of
//! them before they are sent.

use std::ops::Range;
use wcol_exec::program::native::NativeHost;

#[cfg(feature = "native")]
mod told;

/// The integers of a column of each side of a join, which are to be equal. The probe side's scans
/// open once the build side's have ended, and send no row of a key that those did not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SentKeys {
    /// The build side's scans, the graph's first tasks, and the probe side's, which follow them.
    pub scans: [u32; 2],
    /// The column of each side, as its scans number it.
    pub columns: [u32; 2],
    /// The `span` integers from `least` on hold each that both sides have.
    pub least: i64,
    pub span: u64,
    /// Whose scans share memory.
    pub host: NativeHost,
}

impl SentKeys {
    /// The places in the graph of the build side's scans, and of the probe side's.
    pub fn places(&self) -> [Range<usize>; 2] {
        let [build, probe] = self.scans.map(|scans| scans as usize);
        [0..build, build..build + probe]
    }
}
