//! Logical bytes written at copy boundaries. These are not memory-bus traffic:
//! they make unnecessary materialization visible while allocation policy stays put.

/// Bytes written at each copy boundary the scan pipeline still has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyStats {
    /// Decompressed page bytes: necessary decoding output.
    pub decompressed_bytes: u64,
    /// Values copied into intermediate buffers (packed strings, widened dict entries).
    pub materialized_bytes: u64,
    /// Canonical keys written with `put_key`.
    pub key_bytes_constructed: u64,
    /// Bytes of keys still in combiner tables. `None` until that occupancy is instrumented.
    pub key_bytes_retained: Option<u64>,
    /// Serialization intermediates before a frame hits the host slot.
    pub frame_bytes_staged: u64,
    /// Encoded frames written to the host.
    pub frame_bytes_emitted: u64,
}

impl CopyStats {
    pub fn absorb(&mut self, other: Self) {
        self.decompressed_bytes += other.decompressed_bytes;
        self.materialized_bytes += other.materialized_bytes;
        self.key_bytes_constructed += other.key_bytes_constructed;
        self.key_bytes_retained = match (self.key_bytes_retained, other.key_bytes_retained) {
            (None, other) | (other, None) => other,
            (Some(a), Some(b)) => Some(a.max(b)),
        };
        self.frame_bytes_staged += other.frame_bytes_staged;
        self.frame_bytes_emitted += other.frame_bytes_emitted;
    }
}

#[cfg(test)]
mod tests {
    use super::CopyStats;

    #[test]
    fn absorb_sums_traffic_and_keeps_peak_retained() {
        let mut a = CopyStats {
            decompressed_bytes: 1,
            materialized_bytes: 2,
            key_bytes_constructed: 3,
            key_bytes_retained: Some(10),
            frame_bytes_staged: 4,
            frame_bytes_emitted: 5,
        };
        a.absorb(CopyStats {
            decompressed_bytes: 10,
            materialized_bytes: 20,
            key_bytes_constructed: 30,
            key_bytes_retained: Some(8),
            frame_bytes_staged: 40,
            frame_bytes_emitted: 50,
        });
        assert_eq!(
            a,
            CopyStats {
                decompressed_bytes: 11,
                materialized_bytes: 22,
                key_bytes_constructed: 33,
                key_bytes_retained: Some(10),
                frame_bytes_staged: 44,
                frame_bytes_emitted: 55,
            }
        );
    }
}
