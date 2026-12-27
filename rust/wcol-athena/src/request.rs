//! What Athena's API is asked, read once as it comes in: a request that is not as Athena's own model
//! has it is refused before anything is done with it. What is read here is what this server looks at;
//! Athena is sent the request itself.

use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

/// The operations that this server knows of, which are those that name queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Start,
    Batch,
    /// It is about one query, by its name.
    About(Question),
}

/// What is asked of a query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Question {
    Execution,
    Results,
    /// Which only Athena has, of its own.
    Statistics,
    Stop,
}

impl Operation {
    /// The one that Athena calls `name`; `None` if it names no query.
    pub fn named(name: &str) -> Option<Self> {
        Some(match name {
            "StartQueryExecution" => Self::Start,
            "BatchGetQueryExecution" => Self::Batch,
            "GetQueryExecution" => Self::About(Question::Execution),
            "GetQueryResults" => Self::About(Question::Results),
            "GetQueryRuntimeStatistics" => Self::About(Question::Statistics),
            "StopQueryExecution" => Self::About(Question::Stop),
            _ => return None,
        })
    }
}

/// `StartQueryExecution`'s.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Start {
    pub query_string: String,
    pub client_request_token: Option<String>,
    #[serde(default)]
    pub query_execution_context: Context,
    pub result_configuration: Option<ResultConfiguration>,
    pub work_group: Option<String>,
    pub execution_parameters: Option<Vec<String>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Context {
    pub database: Option<String>,
    pub catalog: Option<String>,
}

/// Where an answer goes, and how it is written: a request's, or its workgroup's.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ResultConfiguration {
    pub output_location: Option<String>,
    pub encryption_configuration: Option<Encryption>,
    pub expected_bucket_owner: Option<String>,
    pub acl_configuration: Option<Acl>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Encryption {
    pub encryption_option: String,
    pub kms_key: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Acl {
    pub s3_acl_option: String,
}

/// A [`Question`]'s.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct About {
    pub query_execution_id: String,
    /// Of its results.
    pub next_token: Option<String>,
    pub max_results: Option<u64>,
}

/// `BatchGetQueryExecution`'s.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Batch {
    pub query_execution_ids: Vec<String>,
}

impl Start {
    pub fn work_group(&self) -> &str {
        self.work_group.as_deref().unwrap_or("primary")
    }
}

/// What started a query: the request as it came, and as it was read.
#[derive(Clone)]
pub struct Asked {
    text: Arc<str>,
    pub start: Arc<Start>,
}

impl Asked {
    pub fn read(text: &str) -> serde_json::Result<Self> {
        let start = Arc::new(serde_json::from_str(text)?);
        let text = text.into();
        Ok(Self { text, start })
    }

    /// The whole of it, as Athena is sent it. Not kept, as it may take many times its bytes.
    pub fn whole(&self) -> WcolResult<Value> {
        // It was read before.
        serde_json::from_str(&self.text)
            .map_err(|why| WcolError::new(ErrorClass::Bug, why.to_string()))
    }

    /// Whether `other` asks for the same. A client may write the same request in another order.
    pub fn is_same(&self, other: &Self) -> bool {
        self.text == other.text
            || matches!((self.whole(), other.whole()), (Ok(this), Ok(other)) if this == other)
    }

    /// What it takes, near enough: what was read of it is no longer than its text, as
    /// one with parameters is not kept.
    pub fn bytes(&self) -> usize {
        2 * self.text.len()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::Asked;

    #[test]
    fn what_is_not_of_athenas_types_is_not_read() {
        let read = |field: &str, value: serde_json::Value| {
            let mut request = json!({ "QueryString": "SELECT 1", "Other": [1] });
            request[field] = value;
            Asked::read(&request.to_string()).is_ok()
        };
        assert!(read("QueryExecutionContext", json!({ "Database": "db" })));
        assert!(read("WorkGroup", json!(null)));
        for wrong in [json!([0, 0]), json!({ "a": 1 }), json!(1)] {
            for name in ["Database", "Catalog"] {
                assert!(!read("QueryExecutionContext", json!({ name: wrong })));
            }
            for name in ["QueryString", "WorkGroup", "ClientRequestToken"] {
                assert!(!read(name, wrong.clone()), "{name}: {wrong}");
            }
        }
        assert!(Asked::read("{}").is_err());
    }
}
