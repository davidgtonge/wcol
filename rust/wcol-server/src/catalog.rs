//! A catalog of the Iceberg REST protocol: where a table's current metadata is.

use std::time::Duration;

use serde_json::Value;
use ureq::{Agent, AgentBuilder};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::IcebergName;

const TIMEOUT: Duration = Duration::from_secs(15);

pub struct Config {
    pub uri: String,
    pub warehouse: Option<String>,
    /// A bearer token.
    pub token: Option<String>,
}

pub struct Catalog {
    agent: Agent,
    config: Config,
}

impl Catalog {
    pub fn new(mut config: Config) -> Self {
        config.uri.truncate(config.uri.trim_end_matches('/').len());
        // A redirect would take the token elsewhere.
        let agent = AgentBuilder::new().timeout(TIMEOUT).redirects(0).build();
        Self { agent, config }
    }

    /// What the catalog has its tables' paths start with, `""` or ending in `/`.
    pub fn prefix(&self) -> WcolResult<String> {
        let warehouse = self.config.warehouse.as_deref();
        let query: Vec<_> = warehouse
            .map(|name| ("warehouse", name))
            .into_iter()
            .collect();
        let config = self.json("config", &query, "its configuration")?;
        let prefix = ["overrides", "defaults"]
            .iter()
            .find_map(|from| config[from]["prefix"].as_str());
        Ok(prefix.map_or_else(String::new, |prefix| format!("{prefix}/")))
    }

    /// Where the current metadata of `table` is, a path below `prefix` ([`Catalog::prefix`]).
    pub fn metadata_location(&self, prefix: &str, table: &IcebergName) -> WcolResult<String> {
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
