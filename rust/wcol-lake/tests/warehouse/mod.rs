//! PyIceberg's tables (`tests/fixtures/iceberg/make.py`) in a catalog and an S3 in this process, and
//! a lake that reads them: for this crate's tests and those of `wcol-server`.

#![allow(dead_code, reason = "each of them uses a part of it")]

mod server;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use wcol_lake::catalog::{self, Catalog, Rest};
use wcol_lake::Lake;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::config::{Config, Credentials};
use wcol_remote::s3::S3;

pub use server::{serve, Served, TOKEN};

/// Where the fixtures are, seen from a crate's folder.
pub fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg")
}

pub fn expected() -> Value {
    let text = std::fs::read_to_string(fixtures().join("expected.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

/// `events` has ids 100 to 399 but 150; `trimmed` is it with more rows deleted; `visits` is
/// partitioned by day and country.
pub fn warehouse() -> Served {
    let names: BTreeMap<String, String> =
        serde_json::from_value(expected()["names"].clone()).unwrap();
    let located = |file: &str| {
        names
            .iter()
            .find(|(_, name)| *name == file)
            .unwrap()
            .0
            .clone()
    };
    Served {
        tables: Mutex::new(BTreeMap::from([
            ("db/tables/events".into(), located("metadata.json")),
            ("db/tables/trimmed".into(), located("deletes/metadata.json")),
            (
                "db/tables/visits".into(),
                located("partitioned/metadata.json"),
            ),
        ])),
        objects: (names.iter())
            .map(|(path, name)| (path.clone(), fixtures().join(name)))
            .collect(),
        ..Served::default()
    }
}

/// What reads `served` with `token`.
pub fn lake(served: &Arc<Served>, token: &str) -> Lake {
    let address = serve(Arc::clone(served), "127.0.0.1:0").unwrap();
    let credentials = Credentials {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    Lake::new(
        Catalog::Rest(Rest::new(catalog::Config {
            uri: format!("http://{address}/catalog/"),
            warehouse: Some("w".into()),
            token: Some(token.into()),
        })),
        S3::new(
            Config {
                endpoint: format!("http://{address}/"),
                service: "s3",
                region: "auto".into(),
                identity: Some(credentials.into()),
            },
            256,
        ),
    )
}

/// Table `table` of the one namespace.
pub fn name(table: &str) -> IcebergName {
    IcebergName {
        catalog: String::new(),
        namespace: vec!["db".into()],
        table: table.into(),
    }
}
