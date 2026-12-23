//! Tables that queries read one after the other, their files open in between.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use serde::Deserialize;
use wcol::query::{Table, Tables};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{source_type, SOURCE_TYPES};

/// The tables `index.js` names. A query opens them on its own thread, unless one before it did
/// and their files are still the same.
pub struct Connection {
    named: BTreeMap<String, Files>,
    open: Mutex<Option<Arc<Tables>>>,
}

/// A table's files, and what their columns hold, by name ([`source_type`]).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Files {
    files: Vec<PathBuf>,
    types: BTreeMap<String, String>,
}

impl Connection {
    pub fn new(named: BTreeMap<String, Files>) -> Self {
        Self {
            named,
            open: Mutex::new(None),
        }
    }

    /// Its tables as they are now.
    pub fn tables(&self) -> WcolResult<Arc<Tables>> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(tables) = open.as_ref().filter(|tables| tables.current()) {
            return Ok(Arc::clone(tables));
        }
        // Let go first, so that a failure leaves nothing of the old files.
        *open = None;
        let tables = self.named.iter().map(table);
        let tables = Tables::open(tables.collect::<WcolResult<_>>()?)?;
        Ok(Arc::clone(open.insert(Arc::new(tables))))
    }

    /// Close its files, once the queries that read them have ended.
    pub fn close(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

fn table((name, Files { files, types }): (&String, &Files)) -> WcolResult<Table> {
    let typed = |(column, ty): (&String, &String)| {
        let unknown = || {
            let why = format!("{name}.types.{column} must be {SOURCE_TYPES}");
            WcolError::new(ErrorClass::BadInput, why)
        };
        Ok((column.clone(), source_type(ty).ok_or_else(unknown)?))
    };
    Ok(Table {
        name: name.clone(),
        files: files.clone(),
        types: types.iter().map(typed).collect::<WcolResult<_>>()?,
        uncut: false,
    })
}
