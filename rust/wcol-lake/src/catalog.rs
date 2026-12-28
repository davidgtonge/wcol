//! Where a table's current metadata is: a catalog of the Iceberg REST protocol says, or AWS Glue.

use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{json, Value};
use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::job::IcebergName;
use wcol_remote::aws::Api;
use wcol_remote::client::is_passing;
use wcol_remote::config;
use wcol_remote::s3;
use wcol_remote::service::Services;

/// Connections kept open between requests: for as many tables asked after at once.
pub const CONNECTIONS: usize = 8;
const TIMEOUT: Duration = Duration::from_secs(15);

pub struct Config {
    pub uri: String,
    pub warehouse: Option<String>,
    /// A bearer token.
    pub token: Option<String>,
}

pub enum Catalog {
    Rest(Rest),
    /// Whose tables Athena reads.
    Glue(Glue),
}

impl Catalog {
    /// Where the current metadata of `table` is, asked `until` then.
    pub fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        match self {
            Self::Rest(rest) => rest.metadata_location(table, until),
            Self::Glue(glue) => glue.metadata_location(table, until),
        }
    }
}

/// AWS Glue.
pub struct Glue(Api);

impl Glue {
    /// The Glue of `config`. An error if it has no `database`, so that a wrong role, region or name
    /// shows before a query comes.
    pub fn with(config: config::Config, database: &str) -> WcolResult<Self> {
        let api = Api::new(config, "AWSGlue")?;
        api.ask("GetDatabase", &json!({ "Name": database }), &Until::Never)?;
        Ok(Self(api))
    }

    fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        let (database, name) = (table.namespace.join("."), &table.table);
        let asked = json!({ "DatabaseName": database, "Name": name });
        let answer = self.0.ask("GetTable", &asked, until)?;
        glue_location(&answer["Table"]).map_err(|why| {
            let why = format!("table {database}.{name} {why}");
            WcolError::new(ErrorClass::Refused, why)
        })
    }
}

/// Where the metadata of `table` is, as Glue describes it; else why it is not read here.
fn glue_location(table: &Value) -> Result<String, &'static str> {
    // Its rules may hide rows or columns of it from some, which only Athena knows to do.
    if table["IsRegisteredWithLakeFormation"] == true {
        return Err("is governed by Lake Formation");
    }
    let given = &table["Parameters"];
    let kind = given["table_type"].as_str().unwrap_or_default();
    if !kind.eq_ignore_ascii_case("iceberg") {
        return Err("is not an Iceberg table");
    }
    let location = given["metadata_location"].as_str();
    location
        .map(str::to_owned)
        .ok_or("has no metadata location in Glue")
}

/// A catalog of the Iceberg REST protocol.
pub struct Rest {
    services: Services,
    config: Config,
    /// What it has its tables' paths start with, `""` or ending in `/`, once it has said.
    prefix: OnceLock<String>,
}

impl Rest {
    pub fn new(mut config: Config) -> Self {
        config.uri.truncate(config.uri.trim_end_matches('/').len());
        Self {
            services: Services::new(TIMEOUT, CONNECTIONS),
            config,
            prefix: OnceLock::new(),
        }
    }

    fn prefix(&self, until: &Until) -> WcolResult<&str> {
        if let Some(prefix) = self.prefix.get() {
            return Ok(prefix);
        }
        let warehouse = self.config.warehouse.as_deref();
        let query: Vec<_> = warehouse
            .map(|name| ("warehouse", name))
            .into_iter()
            .collect();
        let config = self.json("config", &query, "its configuration", until)?;
        let prefix = ["overrides", "defaults"]
            .iter()
            .find_map(|from| config[from]["prefix"].as_str());
        let prefix = prefix.map_or_else(String::new, |prefix| format!("{prefix}/"));
        Ok(self.prefix.get_or_init(|| prefix))
    }

    fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        let prefix = self.prefix(until)?;
        let namespace = encoded(&table.namespace.join("\u{1f}"));
        let path = format!(
            "{prefix}namespaces/{namespace}/tables/{}",
            encoded(&table.table)
        );
        let what = format!("table {}.{}", table.namespace.join("."), table.table);
        let answer = self.json(&path, &[("snapshots", "refs")], &what, until)?;
        let location = answer["metadata-location"].as_str().map(str::to_owned);
        location.ok_or_else(|| {
            let why = format!("the Iceberg catalog gave no metadata location for {what}");
            WcolError::new(ErrorClass::BadInput, why)
        })
    }

    fn json(
        &self,
        path: &str,
        query: &[(&str, &str)],
        what: &str,
        until: &Until,
    ) -> WcolResult<Value> {
        let failed = |class, why: String| {
            let why = format!("the Iceberg catalog, asked for {what}: {why}");
            WcolError::new(class, why)
        };
        let url = Url::parse_with_params(&format!("{}/v1/{path}", self.config.uri), query)
            .map_err(|err| failed(ErrorClass::BadInput, format!("its URI is not one: {err}")))?;
        let token = (self.config.token.as_ref()).map(|token| format!("Bearer {token}"));
        let headers: Vec<_> = (token.iter())
            .map(|token| ("authorization", token.as_str()))
            .collect();
        let answer = self.services.ask("GET", url.as_str(), &headers, "", until);
        let (status, text) = answer.map_err(|why| failed(why.class(), why.to_string()))?;
        if status == 200 {
            return serde_json::from_str(&text)
                .map_err(|err| failed(ErrorClass::Retryable, err.to_string()));
        }
        let class = match is_passing(status) {
            true => ErrorClass::Retryable,
            false => ErrorClass::BadInput,
        };
        Err(failed(class, format!("it answered {status}")))
    }
}

/// `text` as one part of a path.
fn encoded(text: &str) -> String {
    s3::encoded(text).replace('/', "%2F")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::glue_location;

    #[test]
    fn glue_gives_iceberg_tables_without_rules_of_their_own() {
        let described = |kind: &str, governed: bool| {
            json!({
                "IsRegisteredWithLakeFormation": governed,
                "Parameters": { "table_type": kind, "metadata_location": "s3://b/m.json" },
            })
        };
        let cases = [
            (described("ICEBERG", false), Ok("s3://b/m.json".to_owned())),
            (
                described("iceberg", true),
                Err("is governed by Lake Formation"),
            ),
            (described("HUDI", false), Err("is not an Iceberg table")),
            // A view, or a link to a table of another account.
            (
                json!({ "TableType": "VIRTUAL_VIEW" }),
                Err("is not an Iceberg table"),
            ),
            (
                json!({ "Parameters": { "table_type": "ICEBERG" } }),
                Err("has no metadata location in Glue"),
            ),
        ];
        for (table, expected) in cases {
            assert_eq!(glue_location(&table), expected, "{table}");
        }
    }
}
