//! Where a table's current metadata is: a catalog of the Iceberg REST protocol says, or AWS Glue.

use std::sync::OnceLock;
use std::time::Duration;

use serde_json::{json, Value};
use ureq::{Agent, AgentBuilder};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::IcebergName;
use wcol_remote::stop::Until;

use crate::aws::Api;
use crate::versions::AT_ONCE;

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
    Glue(Api),
}

impl Catalog {
    /// Where the current metadata of `table` is, asked `until` then.
    pub fn metadata_location(&self, table: &IcebergName, until: &Until) -> WcolResult<String> {
        match self {
            Self::Rest(rest) => rest.metadata_location(table),
            Self::Glue(glue) => {
                let (database, name) = (table.namespace.join("."), &table.table);
                let asked = json!({ "DatabaseName": database, "Name": name });
                let answer = glue.ask("GetTable", &asked, until)?;
                glue_location(&answer["Table"]).map_err(|why| {
                    let why = format!("table {database}.{name} {why}");
                    WcolError::new(ErrorClass::Refused, why)
                })
            }
        }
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
    agent: Agent,
    config: Config,
    /// What it has its tables' paths start with, `""` or ending in `/`, once it has said.
    prefix: OnceLock<String>,
}

impl Rest {
    pub fn new(mut config: Config) -> Self {
        config.uri.truncate(config.uri.trim_end_matches('/').len());
        // A redirect would take the token elsewhere.
        let agent = AgentBuilder::new()
            .timeout(TIMEOUT)
            .redirects(0)
            .max_idle_connections_per_host(AT_ONCE)
            .build();
        Self {
            agent,
            config,
            prefix: OnceLock::new(),
        }
    }

    fn prefix(&self) -> WcolResult<&str> {
        if let Some(prefix) = self.prefix.get() {
            return Ok(prefix);
        }
        let warehouse = self.config.warehouse.as_deref();
        let query: Vec<_> = warehouse
            .map(|name| ("warehouse", name))
            .into_iter()
            .collect();
        let config = self.json("config", &query, "its configuration")?;
        let prefix = ["overrides", "defaults"]
            .iter()
            .find_map(|from| config[from]["prefix"].as_str());
        let prefix = prefix.map_or_else(String::new, |prefix| format!("{prefix}/"));
        Ok(self.prefix.get_or_init(|| prefix))
    }

    fn metadata_location(&self, table: &IcebergName) -> WcolResult<String> {
        let prefix = self.prefix()?;
        let namespace = encoded(&table.namespace.join("\u{1f}"));
        let path = format!(
            "{prefix}namespaces/{namespace}/tables/{}",
            encoded(&table.table)
        );
        let what = format!("table {}.{}", table.namespace.join("."), table.table);
        let answer = self.json(&path, &[("snapshots", "refs")], &what)?;
        let location = answer["metadata-location"].as_str().map(str::to_owned);
        location.ok_or_else(|| {
            let why = format!("the Iceberg catalog gave no metadata location for {what}");
            WcolError::new(ErrorClass::BadInput, why)
        })
    }

    fn json(&self, path: &str, query: &[(&str, &str)], what: &str) -> WcolResult<Value> {
        let mut request = self.agent.get(&format!("{}/v1/{path}", self.config.uri));
        for (name, value) in query {
            request = request.query(name, value);
        }
        if let Some(token) = &self.config.token {
            request = request.set("authorization", &format!("Bearer {token}"));
        }
        let failed = |class, why: String| {
            let why = format!("the Iceberg catalog, asked for {what}: {why}");
            WcolError::new(class, why)
        };
        match request.call() {
            Ok(response) if response.status() == 200 => {
                serde_json::from_reader(response.into_reader())
                    .map_err(|err| failed(ErrorClass::Retryable, err.to_string()))
            }
            Ok(response) | Err(ureq::Error::Status(_, response)) => {
                let status = response.status();
                let class = match status >= 500 || status == 429 {
                    true => ErrorClass::Retryable,
                    false => ErrorClass::BadInput,
                };
                Err(failed(class, format!("it answered {status}")))
            }
            Err(ureq::Error::Transport(err)) => {
                Err(failed(ErrorClass::Retryable, err.kind().to_string()))
            }
        }
    }
}

/// `text` as one part of a path.
fn encoded(text: &str) -> String {
    wcol_remote::s3::encoded(text).replace('/', "%2F")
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
