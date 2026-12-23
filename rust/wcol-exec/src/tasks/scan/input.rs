//! What a scan task reads: Parquet row groups or CSV splits, either of which lends batches.

use wcol_data::error::WcolResult;
use wcol_data::WcolColumn;
use wcol_parquet::{Counters, SourceNs};
use wcol_predicate::Predicate;

#[cfg(feature = "csv")]
use super::csv::CsvScan;
use super::program::scanner::Dictionaries;
use super::program::{ScanInput, ScanProgram};
use super::scan_memory::ScanMemory;
use super::source::{Lent, Next, ParquetScan};

// One a task, and moved once.
#[cfg_attr(feature = "csv", allow(clippy::large_enum_variant))]
pub enum Input {
    Parquet(ParquetScan),
    #[cfg(feature = "csv")]
    Csv(CsvScan),
}

/// `$call` of whichever scan `$input` is.
macro_rules! either {
    ($input:expr, $scan:ident => $call:expr) => {
        match $input {
            Input::Parquet($scan) => $call,
            #[cfg(feature = "csv")]
            Input::Csv($scan) => $call,
        }
    };
}

impl Input {
    pub fn open(program: &ScanProgram, dictionaries: Dictionaries) -> WcolResult<Self> {
        Ok(match &program.source.input {
            ScanInput::Parquet(parquet) => {
                Self::Parquet(ParquetScan::open(program, parquet, dictionaries)?)
            }
            #[cfg(feature = "csv")]
            ScanInput::Csv(csv) => Self::Csv(CsvScan::open(program, csv)?),
        })
    }

    /// The scanner of a Parquet file, which filters, skips row groups, asks for growth and
    /// counts what it does. No other source does.
    fn parquet(&self) -> Option<&ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
        }
    }

    pub fn parquet_mut(&mut self) -> Option<&mut ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
        }
    }

    pub fn growth(&self) -> Option<&[u8]> {
        self.parquet().and_then(ParquetScan::growth)
    }

    pub fn grown(&mut self, ok: bool) -> WcolResult<()> {
        let scanner = self.parquet_mut();
        scanner
            .ok_or("a growth answered with none asked for")?
            .grown(ok)
    }

    pub fn bound(&mut self, bound: Predicate) {
        if let Some(scanner) = self.parquet_mut() {
            scanner.bound(bound);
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
        either!(self, scan => scan.next(views))
    }

    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> Result<Option<Lent<'v>>, String> {
        either!(self, scan => scan.lent(views))
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        either!(self, scan => scan.answer_claim(ticket, bytes))
    }

    pub fn room(&mut self, ticket: u32) -> Result<&mut [u8], String> {
        either!(self, scan => scan.room(ticket))
    }

    pub fn landed(&mut self, ticket: u32, len: usize) -> Result<(), String> {
        either!(self, scan => scan.landed(ticket, len))
    }

    pub fn lend(&mut self, ticket: u32) -> Result<Box<[u8]>, String> {
        either!(self, scan => scan.lend(ticket))
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> Result<(), String> {
        either!(self, scan => scan.give_back(ticket, buf, len))
    }

    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), String> {
        either!(self, scan => scan.cancel_read(ticket))
    }
}
