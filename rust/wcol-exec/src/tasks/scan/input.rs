//! What a scan task reads: Parquet row groups, splits of a CSV or Vortex file, or the parts of a
//! table in memory, any of which lends batches.

#[cfg(feature = "native")]
use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_data::WcolColumn;
use wcol_parquet::{Counters, Fusion, SourceNs};
use wcol_predicate::Predicate;

#[cfg(feature = "csv")]
use super::csv::CsvScan;
#[cfg(feature = "native")]
use super::held::{HeldScan, HeldTable};
use super::program::scanner::Dictionaries;
use super::program::{ScanInput, ScanProgram};
use super::scan_memory::ScanMemory;
use super::source::{Lent, Next, ParquetScan};
#[cfg(feature = "vortex")]
use super::vortex::VortexScan;
use crate::transport::spill::{Grant, GrowPlan};

#[cfg_attr(
    any(feature = "csv", feature = "native", feature = "vortex"),
    expect(clippy::large_enum_variant, reason = "one a task, and moved once")
)]
pub enum Input {
    Parquet(ParquetScan),
    #[cfg(feature = "csv")]
    Csv(CsvScan),
    #[cfg(feature = "native")]
    Held(HeldScan),
    #[cfg(feature = "vortex")]
    Vortex(VortexScan),
}

/// `$call` of whichever scan `$input` is.
macro_rules! of_each {
    ($input:expr, $scan:ident => $call:expr) => {
        match $input {
            Input::Parquet($scan) => $call,
            #[cfg(feature = "csv")]
            Input::Csv($scan) => $call,
            #[cfg(feature = "native")]
            Input::Held($scan) => $call,
            #[cfg(feature = "vortex")]
            Input::Vortex($scan) => $call,
        }
    };
}

impl Input {
    /// The source `program` reads. Only a scanner of Parquet or Vortex takes `fusion`: no other
    /// source has a planned column for it to be on.
    pub fn open(
        program: &ScanProgram,
        dictionaries: Dictionaries,
        fusion: Fusion,
    ) -> WcolResult<Self> {
        Ok(match &program.source.input {
            ScanInput::Parquet(parquet) => {
                Self::Parquet(ParquetScan::open(program, parquet, dictionaries, fusion)?)
            }
            #[cfg(feature = "csv")]
            ScanInput::Csv(csv) => Self::Csv(CsvScan::open(program, csv)?),
            #[cfg(feature = "native")]
            ScanInput::Held(_) => return Err("a table in memory that its host did not give".into()),
            #[cfg(feature = "vortex")]
            ScanInput::Vortex(vortex) => Self::Vortex(VortexScan::open(program, vortex, fusion)?),
        })
    }

    /// A scan of `table`, which `program` reads.
    #[cfg(feature = "native")]
    pub fn held(program: &ScanProgram, table: Arc<dyn HeldTable>) -> WcolResult<Self> {
        match &program.source.input {
            ScanInput::Held(held) => Ok(Self::Held(HeldScan::open(program, held, table)?)),
            _ => Err("a table in memory for a scan of files".into()),
        }
    }

    /// The scanner of a Parquet file, which asks for growth and says what it reserved. No other
    /// source does.
    fn parquet(&self) -> Option<&ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(_) => None,
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => None,
        }
    }

    fn parquet_mut(&mut self) -> Option<&mut ParquetScan> {
        match self {
            Self::Parquet(scan) => Some(scan),
            #[cfg(feature = "csv")]
            Self::Csv(_) => None,
            #[cfg(feature = "native")]
            Self::Held(_) => None,
            #[cfg(feature = "vortex")]
            Self::Vortex(_) => None,
        }
    }

    pub fn growth(&self) -> Option<GrowPlan> {
        self.parquet().and_then(ParquetScan::growth)
    }

    pub fn grown(&mut self, grant: Grant) -> WcolResult<()> {
        let scanner = self.parquet_mut();
        scanner
            .ok_or("a growth answered with none asked for")?
            .grown(grant)
    }

    pub fn bound(&mut self, bound: Predicate) {
        match self {
            Self::Parquet(scan) => scan.bound(bound),
            #[cfg(feature = "vortex")]
            Self::Vortex(scan) => scan.bound(bound),
            #[cfg(feature = "csv")]
            Self::Csv(_) => {}
            #[cfg(feature = "native")]
            Self::Held(_) => {}
        }
    }

    pub fn counters(&self) -> Counters {
        match self {
            Self::Parquet(scan) => scan.counters(),
            #[cfg(feature = "vortex")]
            Self::Vortex(scan) => scan.counters(),
            #[cfg(feature = "csv")]
            Self::Csv(_) => Counters::default(),
            #[cfg(feature = "native")]
            Self::Held(_) => Counters::default(),
        }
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
        of_each!(self, scan => scan.next(views))
    }

    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        of_each!(self, scan => scan.lent(views))
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> WcolResult<()> {
        of_each!(self, scan => scan.answer_claim(ticket, bytes))
    }

    pub fn room(&mut self, ticket: u32) -> WcolResult<&mut [u8]> {
        of_each!(self, scan => scan.room(ticket))
    }

    pub fn landed(&mut self, ticket: u32, len: usize) -> WcolResult<()> {
        of_each!(self, scan => scan.landed(ticket, len))
    }

    pub fn lend(&mut self, ticket: u32) -> WcolResult<Box<[u8]>> {
        of_each!(self, scan => scan.lend(ticket))
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> WcolResult<()> {
        of_each!(self, scan => scan.give_back(ticket, buf, len))
    }
}
