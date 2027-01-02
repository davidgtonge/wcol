//! A query of this server's or its command's, from its text to its answer in JSON, and where its
//! time goes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wcol::query::{self, PlannedJson, Query, Reading};
use wcol_data::error::{TooLarge, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::job::Sql;
use wcol_plan::plan::ResultType;
use wcol_tables::engine::Engine;
use wcol_tables::scanned;
use wcol_tables::tables::Version;

use crate::trino;

/// How much of the machine a query takes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Its threads.
    pub workers: usize,
    /// Bytes each graph runs within.
    pub memory: u64,
    /// The most rows of an answer (0: all).
    pub row_cap: u32,
    /// The most bytes of one, which are outside its memory.
    pub answer: u64,
    /// Bytes of the cache it fills at most ahead of its scans.
    pub ahead: u64,
}

/// Where a query's time went.
#[derive(Clone, Copy, Debug)]
pub struct Times {
    pub metadata: Duration,
    pub footers: Duration,
    pub plan: Duration,
    pub run: Duration,
}

pub struct Answer {
    /// As its client gets it.
    pub json: String,
    /// Its columns' types.
    pub types: Vec<ResultType>,
    /// Data files that may hold rows the query keeps.
    pub files: usize,
    pub times: Times,
}

/// A query whose tables are open.
pub struct Opened {
    query: Query,
    limits: Limits,
    metadata: Duration,
    footers: Duration,
}

/// A query that is ready to run.
pub struct Planned<'q> {
    opened: &'q Opened,
    json: PlannedJson<'q>,
    plan: Duration,
}

impl Opened {
    /// `sql` over `tables`, which `engine` opens for it, to run within `limits`, `until` then.
    pub fn new(
        engine: &Engine,
        tables: &[Version],
        sql: Sql<'_>,
        limits: Limits,
        until: &Until,
    ) -> WcolResult<Self> {
        let opened = engine.open(tables, sql, limits.ahead, until)?;
        let scans = opened.tables.scans(limits.workers, limits.memory);
        let within = query::Limits::new(scans, limits.memory);
        let mut query = Query::new(Arc::new(opened.tables), sql.text, within);
        query.params = sql.params.cloned();
        query.reading = Reading {
            dialect: sql.dialect,
            home: sql.home.to_vec(),
            now: sql.now,
        };
        Ok(Self {
            query,
            limits,
            metadata: opened.metadata,
            footers: opened.footers,
        })
    }

    pub fn plan(&self) -> WcolResult<Planned<'_>> {
        let began = Instant::now();
        let Limits {
            row_cap, workers, ..
        } = self.limits;
        Ok(Planned {
            opened: self,
            json: self.query.plan_json(row_cap, workers)?,
            plan: began.elapsed(),
        })
    }

    fn files(&self) -> usize {
        self.query.tables.files().count()
    }
}

impl Planned<'_> {
    /// The bytes of the tables' files that its first graph may scan: a rough measure of what it
    /// costs, known before it runs. What a step's rows let a later graph skip or read is not.
    pub fn scanned(&self) -> u64 {
        scanned(self.json.first_graph(), self.opened.files())
    }

    /// Run it on `workers`, `until` then.
    pub fn run(&self, workers: usize, until: &Until) -> WcolResult<Result<Answer, TooLarge>> {
        let began = Instant::now();
        let Opened { query, limits, .. } = self.opened;
        let threads = query.tables.threads(workers);
        let ran = (self.json).run(limits.answer, threads.into(), until.flag());
        let ran = ran.map_err(|why| match why.source_index() {
            // Without its path, as those who ask may not know it.
            Some(_) => why.context("a table's file"),
            None => why,
        })?;
        let ran = match ran {
            Ok(ran) => ran,
            Err(why) => return Ok(Err(why)),
        };
        let run = began.elapsed();
        Ok(Ok(Answer {
            types: self.json.types(&ran)?,
            json: trino::named_in(query.reading.dialect, ran.json)?,
            files: self.opened.files(),
            times: Times {
                metadata: self.opened.metadata,
                footers: self.opened.footers,
                plan: self.plan,
                run,
            },
        }))
    }
}
