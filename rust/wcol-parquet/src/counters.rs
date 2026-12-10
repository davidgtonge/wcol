//! Encoding-level work the fused kernels actually saw.
//!
//! These are coverage counts, not timings. A large dictionary-encoded file can
//! show zero [`Counters::plain_simd_rows`] even when SIMD is compiled in.

/// Work that reached each fused kernel, plus residual and avoidable materialization.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Rows whose fused predicate ran through the PLAIN INT32 word-level kernel
    /// (portable SIMD when `--features simd` is on).
    pub plain_simd_rows: u64,
    /// Rows filtered by packed dictionary-id lookup.
    pub dict_id_rows: u64,
    /// Rows filtered as dictionary RLE runs.
    pub rle_run_rows: u64,
    /// Bytes examined by fused string predicates (PLAIN BYTE_ARRAY slices).
    pub string_predicate_bytes: u64,
    /// Rows still evaluated by a residual filter (unfused specs or extra same-column
    /// specs after a fused kernel).
    pub residual_rows: u64,
    /// Decoded value bytes written for [`super::ColumnRole::FilterMask`] columns.
    pub filter_only_materialized_bytes: u64,
    /// Decompressed page bytes placed in the arena.
    pub decompressed_bytes: u64,
    /// Rows read from pages into batch columns, summed over the columns: rows a column passed
    /// over, because its batch's filters had dropped them, are not.
    pub rows_decoded: u64,
    /// Values copied into intermediate buffers (packed strings, resolved dictionary values).
    pub materialized_bytes: u64,
    /// Bytes of numbers written to batch columns, at their physical width: values read from
    /// pages, and dictionary ids resolved to values. Rows passed over write none.
    pub value_bytes: u64,
    /// Batches lent to the host.
    pub batches: u64,
    /// Rows in those batches, for an average batch size.
    pub batch_rows: u64,
    /// Peak live page-arena bytes, including pages a lent batch still pins.
    pub page_arena_peak: u64,
    /// What dictionary room just large enough for the row group whose dictionaries took the
    /// most would allocate, ends and acceptance bytes included: comparable to its reservation.
    pub dictionary_peak: u64,
    /// Peak bytes of packed byte-array values in one batch, of the string buffer.
    pub string_peak: u64,
    /// Most bytes the read window held at once, read or being read.
    pub read_peak: u64,
}

impl std::ops::Add for Counters {
    type Output = Self;

    fn add(self, rhs: Self) -> Self {
        Self {
            plain_simd_rows: self.plain_simd_rows + rhs.plain_simd_rows,
            dict_id_rows: self.dict_id_rows + rhs.dict_id_rows,
            rle_run_rows: self.rle_run_rows + rhs.rle_run_rows,
            string_predicate_bytes: self.string_predicate_bytes + rhs.string_predicate_bytes,
            residual_rows: self.residual_rows + rhs.residual_rows,
            filter_only_materialized_bytes: self.filter_only_materialized_bytes
                + rhs.filter_only_materialized_bytes,
            decompressed_bytes: self.decompressed_bytes + rhs.decompressed_bytes,
            rows_decoded: self.rows_decoded + rhs.rows_decoded,
            materialized_bytes: self.materialized_bytes + rhs.materialized_bytes,
            value_bytes: self.value_bytes + rhs.value_bytes,
            batches: self.batches + rhs.batches,
            batch_rows: self.batch_rows + rhs.batch_rows,
            page_arena_peak: self.page_arena_peak.max(rhs.page_arena_peak),
            dictionary_peak: self.dictionary_peak.max(rhs.dictionary_peak),
            string_peak: self.string_peak.max(rhs.string_peak),
            read_peak: self.read_peak.max(rhs.read_peak),
        }
    }
}

impl std::ops::AddAssign for Counters {
    fn add_assign(&mut self, rhs: Self) {
        *self = *self + rhs;
    }
}

#[cfg(test)]
mod tests {
    use super::Counters;

    #[test]
    fn add_sums_counts_and_keeps_the_larger_peak() {
        let a = Counters {
            plain_simd_rows: 1,
            dict_id_rows: 2,
            rle_run_rows: 3,
            string_predicate_bytes: 4,
            residual_rows: 5,
            filter_only_materialized_bytes: 6,
            decompressed_bytes: 7,
            rows_decoded: 70,
            materialized_bytes: 8,
            value_bytes: 12,
            batches: 9,
            batch_rows: 90,
            page_arena_peak: 100,
            dictionary_peak: 3,
            string_peak: 30,
            read_peak: 7,
        };
        let b = Counters {
            plain_simd_rows: 10,
            dict_id_rows: 20,
            rle_run_rows: 30,
            string_predicate_bytes: 40,
            residual_rows: 50,
            filter_only_materialized_bytes: 60,
            decompressed_bytes: 70,
            rows_decoded: 700,
            materialized_bytes: 80,
            value_bytes: 120,
            batches: 1,
            batch_rows: 10,
            page_arena_peak: 40,
            dictionary_peak: 5,
            string_peak: 20,
            read_peak: 9,
        };
        assert_eq!(
            a + b,
            Counters {
                plain_simd_rows: 11,
                dict_id_rows: 22,
                rle_run_rows: 33,
                string_predicate_bytes: 44,
                residual_rows: 55,
                filter_only_materialized_bytes: 66,
                decompressed_bytes: 77,
                rows_decoded: 770,
                materialized_bytes: 88,
                value_bytes: 132,
                batches: 10,
                batch_rows: 100,
                page_arena_peak: 100,
                dictionary_peak: 5,
                string_peak: 30,
                read_peak: 9,
            }
        );
    }
}
