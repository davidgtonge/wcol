//! What a scan task reads: Parquet row groups or CSV splits, one source of lent batches.

use wcol_data::error::WcolResult;
use wcol_data::WcolColumn;
use wcol_parquet::{Counters, Fusion, SourceNs};
use wcol_predicate::Predicate;

use super::csv::CsvScan;
use super::program::scanner::Dictionaries;
use super::program::{Format, ScanProgram};
use super::scan_memory::ScanMemory;
use super::source::{Lent, Next, ParquetScan};

// One a task, and moved once.
#[allow(clippy::large_enum_variant)]
pub enum Input {
    Parquet(ParquetScan),
    Csv(CsvScan),
}

impl Input {
    pub fn open(program: &ScanProgram, dictionaries: Dictionaries) -> WcolResult<Self> {
        Ok(match program.source.format {
            Format::Parquet => Self::Parquet(ParquetScan::open(program, dictionaries)?),
            Format::Csv(dialect) => Self::Csv(CsvScan::open(program, dialect)?),
        })
    }

    pub fn next<'s, 'v>(&'s mut self, views: &'v mut Vec<WcolColumn<'s>>) -> WcolResult<Next<'v>> {
        match self {
            Self::Parquet(scan) => scan.next(views),
            Self::Csv(scan) => scan.next(views),
        }
    }

    pub fn lent<'s, 'v>(
        &'s self,
        views: &'v mut Vec<WcolColumn<'s>>,
    ) -> WcolResult<Option<Lent<'v>>> {
        match self {
            Self::Parquet(scan) => Ok(scan.lent(views)?),
            Self::Csv(scan) => Ok(scan.lent(views)?.map(|batch| (batch, None))),
        }
    }

    pub fn planned_columns(&self) -> &[u32] {
        match self {
            Self::Parquet(scan) => scan.planned_columns(),
            Self::Csv(scan) => scan.planned_columns(),
        }
    }

    pub fn row_id_column(&self) -> Option<u32> {
        match self {
            Self::Parquet(scan) => scan.row_id_column(),
            Self::Csv(_) => None,
        }
    }

    /// The filters its scanner runs, `rows` the ids it keeps alone: a CSV scan is given none.
    pub fn fuse(&mut self, fused: Fusion, row_ids: Option<Vec<i64>>) -> WcolResult<()> {
        let Self::Parquet(scan) = self else {
            return Ok(());
        };
        let rows = row_ids.map(|ids| scan.rows_named(ids));
        if fused.specs.is_empty() && rows.is_none() {
            return Ok(());
        }
        scan.set_fusion(Fusion { rows, ..fused })
    }

    pub fn bound(&mut self, bound: Predicate) {
        match self {
            Self::Parquet(scan) => scan.bound(bound),
            Self::Csv(_) => {}
        }
    }

    pub fn growth(&self) -> Option<&[u8]> {
        match self {
            Self::Parquet(scan) => scan.growth(),
            Self::Csv(_) => None,
        }
    }

    pub fn grown(&mut self, ok: bool) -> WcolResult<()> {
        match self {
            Self::Parquet(scan) => scan.grown(ok),
            Self::Csv(_) => Err("a CSV scan asks for no growth".into()),
        }
    }

    pub fn answer_claim(&mut self, ticket: u32, bytes: &[u8]) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.answer_claim(ticket, bytes),
            Self::Csv(scan) => scan.answer_claim(ticket, bytes),
        }
    }

    pub fn room(&mut self, ticket: u32) -> Result<&mut [u8], String> {
        match self {
            Self::Parquet(scan) => scan.room(ticket),
            Self::Csv(scan) => scan.room(ticket),
        }
    }

    pub fn landed(&mut self, ticket: u32, len: usize) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.landed(ticket, len),
            Self::Csv(scan) => scan.landed(ticket, len),
        }
    }

    pub fn lend(&mut self, ticket: u32) -> Result<Box<[u8]>, String> {
        match self {
            Self::Parquet(scan) => scan.lend(ticket),
            Self::Csv(scan) => scan.lend(ticket),
        }
    }

    pub fn give_back(&mut self, ticket: u32, buf: Box<[u8]>, len: usize) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.give_back(ticket, buf, len),
            Self::Csv(scan) => scan.give_back(ticket, buf, len),
        }
    }

    pub fn cancel_read(&mut self, ticket: u32) -> Result<(), String> {
        match self {
            Self::Parquet(scan) => scan.cancel_read(ticket),
            Self::Csv(scan) => scan.cancel_read(ticket),
        }
    }

    pub fn counters(&self) -> Counters {
        match self {
            Self::Parquet(scan) => scan.counters(),
            Self::Csv(_) => Counters::default(),
        }
    }

    pub fn memory(&self) -> ScanMemory {
        match self {
            Self::Parquet(scan) => scan.memory(),
            Self::Csv(_) => ScanMemory::default(),
        }
    }

    pub fn source_ns(&self) -> SourceNs {
        match self {
            Self::Parquet(scan) => scan.source_ns(),
            Self::Csv(_) => SourceNs::default(),
        }
    }
}
