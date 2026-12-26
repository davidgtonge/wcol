//! PyIceberg's tables (`tests/fixtures/iceberg/make.py`) in a catalog and an S3 in this process, and
//! a lake that reads them.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use wcol::file_at::temp_file;
use wcol_cache::Blocks;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::s3::{Config, Credentials, S3};
use wcol_server::catalog::{self, Catalog, Rest};
use wcol_server::engine::Engine;
use wcol_server::lake::Lake;
use wcol_server::remote::{CacheFile, Remote, STORE_REQUESTS};
use wcol_server::tables::Table;

use crate::common::{self, serve};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg")
}

pub fn expected() -> Value {
    let text = std::fs::read_to_string(fixtures().join("expected.json")).unwrap();
    serde_json::from_str(&text).unwrap()
}

/// `events` has ids 100 to 399 but 150; `trimmed` is it with more rows deleted; `visits` is
/// partitioned by day and country.
pub fn warehouse() -> common::Lake {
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
    common::Lake {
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
        ..common::Lake::default()
    }
}

pub fn client(served: &Arc<common::Lake>, token: &str) -> Engine {
    let address = serve(Arc::clone(served), "127.0.0.1:0").unwrap();
    let credentials = Credentials {
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    };
    let lake = Lake::new(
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
            STORE_REQUESTS,
        ),
    );
    remote(Some(lake))
}

pub fn table(name: &str, table: &str) -> Table {
    Table::Iceberg {
        name: name.into(),
        of: IcebergName {
            catalog: String::new(),
            namespace: vec!["db".into()],
            table: table.into(),
        },
    }
}

/// An engine that reads files elsewhere too, and has kept nothing.
pub fn remote(lake: Option<Lake>) -> Engine {
    let blocks = Blocks::new(CacheFile(temp_file().unwrap()), 64 << 20).unwrap();
    let remote = Some(Remote::new(lake, blocks));
    Engine { remote }
}
