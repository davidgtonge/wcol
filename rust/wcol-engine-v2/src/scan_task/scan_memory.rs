//! What a scan reserves, by part, beside the most of each part it held, so reservations can be
//! sized from use rather than from bounds alone.

use wcol_scanner_v2::Reservation;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanMemory {
    /// The scanner's allocation, by part.
    pub reserved: Reservation,
    /// The engine's copy of a row group's dictionaries, as `scan_bytes` charges it
    /// (`dictionary_copy_bytes`).
    pub dictionary_copy_reserved: usize,
    /// The row-id column.
    pub row_ids_reserved: usize,
    /// Most page-arena bytes live at once.
    pub page_peak: u64,
    /// Most dictionary-room bytes a row group took.
    pub dictionary_peak: u64,
    /// Most string-buffer bytes one batch packed.
    pub string_peak: u64,
    /// Most read-window bytes held at once.
    pub read_peak: u64,
    /// Most bytes the engine's copy of a row group's dictionaries took.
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
            },
            dictionary_copy_reserved: self
                .dictionary_copy_reserved
                .max(other.dictionary_copy_reserved),
            row_ids_reserved: self.row_ids_reserved.max(other.row_ids_reserved),
            page_peak: self.page_peak.max(other.page_peak),
            dictionary_peak: self.dictionary_peak.max(other.dictionary_peak),
            string_peak: self.string_peak.max(other.string_peak),
            read_peak: self.read_peak.max(other.read_peak),
            dictionary_copy_peak: self.dictionary_copy_peak.max(other.dictionary_copy_peak),
        }
    }
}
