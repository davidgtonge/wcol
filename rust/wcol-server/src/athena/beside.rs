//! Athena beside a server, which answers what the server does not.

use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_http::Reply;
use wcol_plan::plan::iceberg_table::tables_alone;
use wcol_remote::s3::S3;
use wcol_remote::turns::Turns;

use super::executions::Executions;
use super::output::Workgroups;
use super::{Athena, CATALOG};
use crate::room::{Share, LARGEST};
use crate::server::{crowded, error, held, status_of, Failed};
use crate::stop::{Stop, Watch};
use crate::tables::Table;

/// Queries that wait for Athena at once. Each holds a connection, of which half are left for those
/// answered here.
const DELEGATED: usize = 128;
/// The most of a reason that a header gives.
const REASON_CHARS: usize = 200;

/// Athena, and what has gone there.
pub struct Beside {
    pub athena: Athena,
    /// Where answers are written, as Athena writes them.
    pub s3: Arc<S3>,
    pub workgroups: Workgroups,
    /// Started through its API.
    pub executions: Executions,
    turns: Turns,
    /// Queries answered here.
    pub kept: AtomicU64,
    pub delegated: AtomicU64,
    /// Bytes Athena scanned for those.
    scanned: AtomicU64,
}

impl Beside {
    /// Which keeps the answers that its clients may ask for again, as many as there is room for of the
    /// largest, of `answer` bytes.
    pub fn new(athena: Athena, s3: Arc<S3>, answer: u64) -> WcolResult<Self> {
        Ok(Self {
            athena,
            s3,
            workgroups: Workgroups::default(),
            executions: Executions::new((LARGEST * answer) as usize)?,
            turns: Turns::new(DELEGATED),
            kept: AtomicU64::new(0),
            delegated: AtomicU64::new(0),
            scanned: AtomicU64::new(0),
        })
    }

    /// `sql` with each table that it names in Athena's database named alone.
    pub fn alone<'a>(&self, sql: &'a str) -> WcolResult<Cow<'a, str>> {
        tables_alone(sql, &[CATALOG, &self.athena.database])
    }

    /// Athena's answer to `sql`, which was not answered here, for `why`: it has the room of `share`,
    /// and is wanted until whoever asked `is_gone`.
    pub fn delegate(
        &self,
        sql: &str,
        row_cap: u32,
        mut share: Share,
        why: &Failed,
        is_gone: &(dyn Fn() -> bool + Sync),
    ) -> Reply {
        why.show_fault();
        let mut headers = vec![
            ("x-wcol-engine", "athena".into()),
            ("x-wcol-reason", header_text(why.reason())),
        ];
        let Some(_turn) = self.turns.wait_for(Duration::ZERO) else {
            return crowded(headers);
        };
        self.delegated.fetch_add(1, Ordering::Relaxed);
        // For as long as Athena lets it run.
        let stop = Stop::default();
        let ran = Watch::new(&stop, None, is_gone)
            .over(|until| self.athena.run(sql, row_cap, &mut share, until));
        match ran {
            Ok(answer) => {
                self.scanned.fetch_add(answer.scanned, Ordering::Relaxed);
                headers.push(("x-wcol-athena-query", header_text(&answer.id)));
                headers.push(("x-wcol-athena-scanned", answer.scanned.to_string()));
                Reply::Json(200, headers, held(Box::new(answer.json), share))
            }
            Err(why) => {
                let why_not = Box::new(error(why.as_str()));
                Reply::Json(status_of(&why), headers, why_not)
            }
        }
    }

    /// How many queries went where.
    pub fn status(&self) -> Value {
        let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
        json!({
            "wcol": count(&self.kept),
            "athena": count(&self.delegated),
            "athena_scanned": count(&self.scanned),
        })
    }
}

/// That the SQL's names are the same tables' in Athena's `database`.
pub fn check_names(tables: &[Table], database: &str) -> WcolResult<()> {
    for table in tables {
        let Table::Iceberg { name, of: iceberg } = table else {
            let why = format!("table {} is of files: Athena has none such", table.name());
            return Err(WcolError::new(ErrorClass::BadInput, why));
        };
        if iceberg.namespace != [database] || iceberg.table != *name {
            let why = format!(
                "table {name} is {}.{} in the catalog: Athena would read {database}.{name}",
                iceberg.namespace.join("."),
                iceberg.table,
            );
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
    }
    Ok(())
}

/// `text` as a header may give it.
pub fn header_text(text: &str) -> String {
    let safe = |c: char| match c.is_ascii_graphic() || c == ' ' {
        true => c,
        false => '?',
    };
    text.chars().take(REASON_CHARS).map(safe).collect()
}
