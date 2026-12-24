//! Amazon Athena's API: a query is started, asked after until it ends, and its rows read a page at
//! a time, into the JSON WCOL answers with. Its requests are not signed yet, which AWS asks for, so
//! only a stand-in answers them.

use std::thread;
use std::time::Duration;

use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{json, Number, Value};
use ureq::{Agent, AgentBuilder};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_remote::sign::hex;

const TIMEOUT: Duration = Duration::from_secs(15);
const ATTEMPTS: u32 = 4;
/// Before the second attempt, and twice as long before each after it.
const RETRY: Duration = Duration::from_millis(100);
/// Between asking whether a query has ended: longer each time, as a long one's end is no nearer.
const FIRST_POLL: Duration = Duration::from_millis(100);
const LAST_POLL: Duration = Duration::from_secs(2);
/// The most Athena gives.
const PAGE_ROWS: u32 = 1000;
/// The integers a JSON reader holds exactly as a double: WCOL prints larger ones as text.
const SAFE_INTEGER: u64 = (1 << 53) - 1;

pub struct Config {
    pub endpoint: String,
    /// What a query's table names are in.
    pub database: String,
    pub workgroup: Option<String>,
}

pub struct Athena {
    agent: Agent,
    config: Config,
}

/// An answer of Athena's.
pub struct Delegated {
    /// As WCOL would write it.
    pub json: String,
    /// Athena's name for the query.
    pub id: String,
    /// What it scanned, which it is paid for.
    pub scanned: u64,
}

impl Athena {
    pub fn new(mut config: Config) -> Self {
        let length = config.endpoint.trim_end_matches('/').len();
        config.endpoint.truncate(length);
        let agent = AgentBuilder::new().timeout(TIMEOUT).redirects(0).build();
        Self { agent, config }
    }

    pub fn database(&self) -> &str {
        &self.config.database
    }

    /// Run `sql`, for as long as Athena lets it, and read at most `row_cap` rows (0: all).
    pub fn run(&self, sql: &str, row_cap: u32) -> WcolResult<Delegated> {
        let mut start = json!({
            "QueryString": sql,
            // An attempt after one whose answer was lost finds its query, and starts no other.
            "ClientRequestToken": token()?,
            "QueryExecutionContext": { "Database": self.config.database },
        });
        if let Some(workgroup) = &self.config.workgroup {
            start["WorkGroup"] = json!(workgroup);
        }
        let started = self.ask("StartQueryExecution", &start)?;
        let id = text(&started, "QueryExecutionId")?;
        self.finish(id, row_cap)
            .map_err(|why| why.context(format!("Athena's query {id}")))
    }

    fn finish(&self, id: &str, row_cap: u32) -> WcolResult<Delegated> {
        let mut pause = FIRST_POLL;
        let ended = loop {
            let asked = self.ask("GetQueryExecution", &json!({ "QueryExecutionId": id }))?;
            if ended(&asked["QueryExecution"]["Status"])? {
                break asked;
            }
            thread::sleep(pause);
            pause = (pause * 3 / 2).min(LAST_POLL);
        };
        let query = &ended["QueryExecution"];
        let statistics = &query["Statistics"];
        Ok(Delegated {
            json: self.rows(id, query["StatementType"] == "DML", row_cap)?,
            id: id.into(),
            scanned: statistics["DataScannedInBytes"].as_u64().unwrap_or(0),
        })
    }

    /// The rows of query `id`, the first of which are the columns' names where they are `headed`.
    fn rows(&self, id: &str, headed: bool, row_cap: u32) -> WcolResult<String> {
        let most = match row_cap {
            0 => usize::MAX,
            cap => cap as usize,
        };
        let mut rows: Vec<Value> = Vec::new();
        let mut next: Option<String> = None;
        loop {
            let mut request = json!({ "QueryExecutionId": id, "MaxResults": PAGE_ROWS });
            if let Some(next) = &next {
                request["NextToken"] = json!(next);
            }
            let page = self.ask("GetQueryResults", &request)?;
            let columns = list(&page["ResultSet"]["ResultSetMetadata"], "ColumnInfo");
            let names: Vec<String> = (columns.iter())
                .map(|column| column["Name"].as_str().unwrap_or_default().to_lowercase())
                .collect();
            let mut read = list(&page["ResultSet"], "Rows");
            if headed && next.is_none() {
                read = read.get(1..).unwrap_or_default();
            }
            for row in read {
                rows.push(json_row(columns, list(row, "Data"))?);
            }
            next = page["NextToken"].as_str().map(str::to_owned);
            if next.is_none() || rows.len() > most {
                let truncated = rows.len() > most;
                rows.truncate(most);
                let mut answer = json!({ "columns": names, "rows": rows });
                if truncated {
                    answer["truncated"] = json!(true);
                }
                return Ok(answer.to_string());
            }
        }
    }

    /// `action`'s answer to `request`, asked again where Athena is busy or not heard.
    fn ask(&self, action: &str, request: &Value) -> WcolResult<Value> {
        let mut pause = RETRY;
        for _ in 1..ATTEMPTS {
            match self.attempt(action, request) {
                Err(why) if why.class() == ErrorClass::Retryable => {}
                answered => return answered,
            }
            thread::sleep(pause);
            pause *= 2;
        }
        self.attempt(action, request)
    }

    fn attempt(&self, action: &str, request: &Value) -> WcolResult<Value> {
        let failed = |class, why: String| WcolError::new(class, format!("{action}: {why}"));
        let sent = (self.agent.post(&format!("{}/", self.config.endpoint)))
            .set("content-type", "application/x-amz-json-1.1")
            .set("x-amz-target", &format!("AmazonAthena.{action}"))
            .send_string(&request.to_string());
        let (status, response) = match sent {
            Ok(response) => (response.status(), response),
            Err(ureq::Error::Status(status, response)) => (status, response),
            Err(ureq::Error::Transport(why)) => {
                return Err(failed(ErrorClass::Retryable, why.kind().to_string()));
            }
        };
        let answer: Value = match serde_json::from_reader(response.into_reader()) {
            Ok(answer) => answer,
            Err(_) if status != 200 => Value::Null,
            Err(why) => return Err(failed(ErrorClass::Retryable, why.to_string())),
        };
        if status == 200 {
            return Ok(answer);
        }
        let kind = answer["__type"].as_str().unwrap_or_default();
        // `namespace#TooManyRequestsException`, of status 400 as a wrong query's is.
        let busy =
            kind.ends_with("TooManyRequestsException") || kind.ends_with("ThrottlingException");
        let class = match status >= 500 || busy {
            true => ErrorClass::Retryable,
            false => ErrorClass::BadInput,
        };
        let message = ["Message", "message"]
            .iter()
            .find_map(|key| answer[key].as_str());
        Err(failed(
            class,
            format!("{status} {kind}: {}", message.unwrap_or_default()),
        ))
    }
}

/// WCOL's `answer` with its columns named as Athena names them: in lower case, and those at
/// `unnamed` by their places.
pub fn named_as_athena(answer: &str, unnamed: &[usize]) -> WcolResult<String> {
    const HEAD: &str = "{\"columns\":";
    let wrong = || WcolError::new(ErrorClass::Bug, "an answer without columns");
    let rest = answer.strip_prefix(HEAD).ok_or_else(wrong)?;
    // Its rows, which may be many, are not parsed.
    let mut names = serde_json::Deserializer::from_str(rest).into_iter::<Vec<String>>();
    let Some(Ok(mut columns)) = names.next() else {
        return Err(wrong());
    };
    let rows = &rest[names.byte_offset()..];
    columns
        .iter_mut()
        .for_each(|name| *name = name.to_lowercase());
    for &at in unnamed {
        *columns.get_mut(at).ok_or_else(wrong)? = format!("_col{at}");
    }
    Ok(format!("{HEAD}{}{rows}", json!(columns)))
}

/// Whether a query of `status` has its rows; an error if it never will.
fn ended(status: &Value) -> WcolResult<bool> {
    let failed = |class| {
        let why = status["StateChangeReason"]
            .as_str()
            .unwrap_or("no reason given");
        Err(WcolError::new(class, format!("it failed: {why}")))
    };
    match text(status, "State")? {
        "QUEUED" | "RUNNING" => Ok(false),
        "SUCCEEDED" => Ok(true),
        "FAILED" if status["AthenaError"]["Retryable"] == true => failed(ErrorClass::Retryable),
        "FAILED" => failed(ErrorClass::BadInput),
        "CANCELLED" => failed(ErrorClass::Refused),
        other => Err(WcolError::new(ErrorClass::Bug, format!("a state {other}"))),
    }
}

fn text<'v>(value: &'v Value, key: &str) -> WcolResult<&'v str> {
    let missing = || WcolError::new(ErrorClass::Bug, format!("Athena's answer has no {key}"));
    value[key].as_str().ok_or_else(missing)
}

fn list<'v>(value: &'v Value, key: &str) -> &'v [Value] {
    value[key].as_array().map_or(&[], Vec::as_slice)
}

/// A row's `cells`, which are all text, as the JSON of `columns`' types.
fn json_row(columns: &[Value], cells: &[Value]) -> WcolResult<Value> {
    let cell = |(column, cell): (&Value, &Value)| {
        let column_type = column["Type"].as_str().unwrap_or_default();
        // A NULL is a cell without a value.
        let Some(value) = cell["VarCharValue"].as_str() else {
            return Ok(Value::Null);
        };
        json_value(column_type, value).ok_or_else(|| {
            let why = format!("Athena gave {value:?} as {column_type}");
            WcolError::new(ErrorClass::Bug, why)
        })
    };
    if columns.len() != cells.len() {
        let why = "Athena gave a row of another length than its columns";
        return Err(WcolError::new(ErrorClass::Bug, why));
    }
    columns.iter().zip(cells).map(cell).collect()
}

/// `value` as WCOL prints one of its type; `None` where it is none.
fn json_value(column_type: &str, value: &str) -> Option<Value> {
    Some(match column_type {
        "tinyint" | "smallint" | "integer" | "bigint" => {
            let number: i64 = value.parse().ok()?;
            match number.unsigned_abs() <= SAFE_INTEGER {
                true => json!(number),
                false => json!(value),
            }
        }
        "float" | "real" | "double" => {
            let number: f64 = value.parse().ok()?;
            // Those no JSON number is go as text: `NaN`, `Infinity`.
            match Number::from_f64(number) {
                Some(_) if number.fract() == 0.0 && number.abs() <= SAFE_INTEGER as f64 => {
                    json!(number as i64)
                }
                Some(number) => Value::Number(number),
                None => json!(value),
            }
        }
        "boolean" => json!(value.parse::<bool>().ok()?),
        "timestamp" if value.contains('.') => {
            json!(value.trim_end_matches('0').trim_end_matches('.'))
        }
        _ => json!(value),
    })
}

/// A name for one request that no other has.
fn token() -> WcolResult<String> {
    let mut bytes = [0; 32];
    (SystemRandom::new().fill(&mut bytes))
        .map_err(|_| WcolError::new(ErrorClass::Retryable, "no random bytes"))?;
    Ok(hex(&bytes))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::{json_value, named_as_athena};

    #[test]
    fn names_columns_as_athena_does() {
        let answer = r#"{"columns":["URL","count_star()"],"rows":[["a]",1]]}"#;
        let named = r#"{"columns":["url","_col1"],"rows":[["a]",1]]}"#;
        assert_eq!(named_as_athena(answer, &[1]).unwrap(), named);
        assert!(named_as_athena(answer, &[2]).is_err());
        assert!(named_as_athena("{}", &[]).is_err());
    }

    #[test]
    fn prints_values_as_wcol_does() {
        let cases = [
            (
                "bigint",
                "9007199254740991",
                json!(9_007_199_254_740_991_i64),
            ),
            ("bigint", "-9007199254740993", json!("-9007199254740993")),
            ("double", "3.0", json!(3)),
            ("double", "-0.0", json!(0)),
            ("double", "1.5E-3", json!(0.0015)),
            ("double", "NaN", json!("NaN")),
            ("double", "-Infinity", json!("-Infinity")),
            (
                "timestamp",
                "2026-03-01 10:00:00.000000",
                json!("2026-03-01 10:00:00"),
            ),
            (
                "timestamp",
                "2026-03-01 10:00:00.120",
                json!("2026-03-01 10:00:00.12"),
            ),
            ("date", "2026-03-10", json!("2026-03-10")),
            ("decimal", "1.10", json!("1.10")),
            ("varchar", "", json!("")),
        ];
        for (column_type, value, printed) in cases {
            let found: Option<Value> = json_value(column_type, value);
            assert_eq!(found, Some(printed), "{column_type} {value}");
        }
        assert_eq!(json_value("bigint", "x"), None);
    }
}
