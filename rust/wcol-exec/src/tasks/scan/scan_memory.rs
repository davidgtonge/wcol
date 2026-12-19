//! What a scan reserves, by part, so reservations can be sized from use rather than from
//! bounds alone: the most of each scanner part a scan held is in the scanner's own counters.

use wcol_parquet::Reservation;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanMemory {
    /// The scanner's allocation, by part.
    pub reserved: Reservation,
    /// A rows scan's copy of a row group's dictionaries, as `scan_bytes` charges it
    /// (`Dictionaries::copy_bytes`).
    pub dictionary_copy_reserved: usize,
    /// The row-id column.
    pub row_ids_reserved: usize,
    /// Most bytes a rows scan's copy of a row group's dictionaries took.
    pub dictionary_copy_peak: u64,
}

impl ScanMemory {
    /// Each part's larger value: scans of one job run apart, so their memory does not add.
    pub fn larger(self, other: Self) -> Self {
        let (a, b) = (self.reserved, other.reserved);
        Self {
            reserved: Reservation {
                pages: a.pages.max(b.pages),
                dictionaries: a.dictionaries.max(b.dictionaries),
                strings: a.strings.max(b.strings),
                outputs: a.outputs.max(b.outputs),
                reads: a.reads.max(b.reads),
                header: a.header.max(b.header),
                bookkeeping: a.bookkeeping.max(b.bookkeeping),
                decompressor: a.decompressor.max(b.decompressor),
            },
            dictionary_copy_reserved: self
                .dictionary_copy_reserved
                .max(other.dictionary_copy_reserved),
            row_ids_reserved: self.row_ids_reserved.max(other.row_ids_reserved),
            dictionary_copy_peak: self.dictionary_copy_peak.max(other.dictionary_copy_peak),
        }
    }
}
