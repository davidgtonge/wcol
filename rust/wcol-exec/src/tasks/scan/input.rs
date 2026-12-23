//! What a scan task reads: a Parquet file's row groups, or a table in memory. Either lends
//! batches. The CSV source has the same shape (`docs/arrow.md`).

use wcol_data::error::WcolResult;
use wcol_data::WcolColumn;
use wcol_parquet::{Counters, SourceNs};
use wcol_predicate::Predicate;

#[cfg(feature = "native")]
use super::memory::MemoryScan;
use super::scan_memory::ScanMemory;
use super::source::{Lent, Next, ParquetScan};

// One a task, and moved once.
#[cfg_attr(feature = "native", allow(clippy::large_enum_variant))]
pub enum Input {
    Parquet(ParquetScan),
    #[cfg(feature = "native")]
    Memory(MemoryScan),
}

impl Input {
    /// The scanner of a Parquet file, which alone filters, reads, asks for growth and counts.
    pub fn parquet(&self) -> Option<&ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "native")]
            Self::Memory(_) => None,
        }
    }

    pub fn parquet_mut(&mut self) -> Option<&mut ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "native")]
            Self::Memory(_) => None,
        }
    }

    /// The scanner whose read the host moves.
    fn reader(&mut self) -> Result<&mut ParquetScan, String> {
        self.parquet_mut()
            .ok_or_else(|| "a read of a table in memory".to_string())
    }

    /// The columns whose predicates its scanner may run.
    pub fn planned_columns(&self) -> &[u32] {
        self.parquet().map_or(&[], ParquetScan::planned_columns)
    }

    pub fn row_id_column(&self) -> Option<u32> {
        self.parquet().and_then(ParquetScan::row_id_column)
    }

    pub fn growth(&self) -> Option<&[u8]> {
        self.parquet().and_then(ParquetScan::growth)
    }

    pub fn grown(&mut self, ok: bool) -> WcolResult<()> {
        self.reader()?.grown(ok)
    }

    pub fn bound(&mut self, bound: Predicate) {
        if let Some(scan) = self.parquet_mut() {
            scan.bound(bound);
        }
    }

    pub fn counters(&self) -> Counters {
        self.parquet()
            .map(ParquetScan::counters)
            .unwrap_or_default()
    }

    pub fn memory(&self) -> ScanMemory {
        self.parquet().map(ParquetScan::memory).unwrap_or_default()
    }

    pub fn source_ns(&self) -> SourceNs {
        self.parquet()
            .map(ParquetScan::source_ns)
            .unwrap_or_default()
    }

    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        match self {
            Self::Parquet(scan) => scan.next(views),
            #[cfg(feature = "native")]
            Self::Memory(scan) => scan.next(views),
        }
    }

    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> Result<Option<Lent<'v>>, String> {
        match self {
            Self::Parquet(scan) => scan.lent(views),
            #[cfg(feature = "native")]
            Self::Memory(scan) => scan.lent(views),
        }
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.answer_claim(ticket, bytes),
            #[cfg(feature = "native")]
            Self::Memory(scan) => scan.answer_claim(ticket, bytes),
        }
    }

    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.cancel_read(ticket),
            #[cfg(feature = "native")]
            Self::Memory(scan) => scan.cancel_claim(ticket),
        }
    }

    pub fn room(&mut self, ticket: u32) -> Result<&mut [u8], String> {
        self.reader()?.room(ticket)
    }

    pub fn landed(&mut self, ticket: u32, len: usize) -> Result<(), String> {
        self.reader()?.landed(ticket, len)
    }

    pub fn lend(&mut self, ticket: u32) -> Result<Box<[u8]>, String> {
        self.reader()?.lend(ticket)
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> Result<(), String> {
        self.reader()?.give_back(ticket, buf, len)
    }
}
