//! Athena's client: a query is started, asked after until it ends, and its rows read a page
//! at a time, into the JSON WCOL answers with.

use std::thread;
use std::time::Duration;

use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{json, Number, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_remote::aws::Api;
use wcol_remote::config::Config;
use wcol_remote::sign::hex;

use wcol_request::room::Share;

/// Between asking whether a query has ended: longer each time, as a long one's end is no nearer.
const FIRST_POLL: Duration = Duration::from_millis(100);
const LAST_POLL: Duration = Duration::from_secs(2);
/// How long a page waits for room. It keeps no turn from another meanwhile.
const ROOM_WAIT: Duration = Duration::from_secs(5);
/// The most Athena gives.
const PAGE_ROWS: u32 = 1000;
/// The integers a JSON reader holds exactly as a double: WCOL prints larger ones as text.
const SAFE_INTEGER: u64 = (1 << 53) - 1;

/// What Athena calls the Glue catalog, in any case.
pub const CATALOG: &str = "AwsDataCatalog";

pub struct Athena {
    pub(crate) api: Api,
    /// What a query's table names are in.
    pub database: String,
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
    /// The Athena of `config`, asked of `database`.
    pub fn new(config: Config, database: String) -> WcolResult<Self> {
        let api = Api::new(config, "AmazonAthena")?;
        Ok(Self { api, database })
    }

    /// Athena's answer to a client's own `request`, and its status, an error's too. It is asked once,
    /// as a client asks again itself.
    pub(crate) fn forward(&self, action: &str, request: &Value) -> (u16, Value) {
        (self.api.send(action, request, &Until::Never)).unwrap_or_else(|why| unheard(&why))
    }

    /// Run `sql`, for as long as Athena lets it, `until` then, and read at most
    /// `row_cap` rows (0: all), as many as `share` finds room for.
    pub fn run(
        &self,
        sql: &str,
        row_cap: u32,
        share: &mut Share,
        until: &Until,
    ) -> WcolResult<Delegated> {
        let start = json!({
            "QueryString": sql,
            // An attempt after one whose answer was lost finds its query, and starts no other.
            "ClientRequestToken": token()?,
            "QueryExecutionContext": { "Database": self.database },
        });
        // Heard to its end: one whose name is not known cannot be stopped, and is paid for.
        let started = (self.api).ask("StartQueryExecution", &start, &Until::Never)?;
        let id = text(&started, "QueryExecutionId")?;
        let finished = match self.ended(id, until) {
            Ok(ended) => self.answer(id, &ended, row_cap, share, until),
            Err(why) => {
                self.stop(id);
                Err(why)
            }
        };
        finished.map_err(|why| why.context(format!("Athena's query {id}")))
    }

    /// Have query `id` stop, which is paid for to its end otherwise. It is asked again where Athena is
    /// busy, whoever wanted the query, for a minute at most if Athena says nothing.
    pub(crate) fn stop(&self, id: &str) {
        let theirs = json!({ "QueryExecutionId": id });
        if let Err(why) = (self.api).ask("StopQueryExecution", &theirs, &Until::Never) {
            eprintln!("Athena's query {id} may run on, and be paid for: {why}");
        }
    }

    /// Query `id` as Athena describes it once it has ended. After an error it may still run.
    fn ended(&self, id: &str, until: &Until) -> WcolResult<Value> {
        let theirs = json!({ "QueryExecutionId": id });
        let mut pause = FIRST_POLL;
        loop {
            let mut asked = self.api.ask("GetQueryExecution", &theirs, until)?;
            let query = asked["QueryExecution"].take();
            match text(&query["Status"], "State")? {
                "QUEUED" | "RUNNING" => {}
                "SUCCEEDED" | "FAILED" | "CANCELLED" => return Ok(query),
                other => return Err(WcolError::new(ErrorClass::Bug, format!("a state {other}"))),
            }
            thread::sleep(pause);
            if until.is_over() {
                return Err("it is no longer wanted".into());
            }
            pause = (pause * 3 / 2).min(LAST_POLL);
        }
    }

    /// The answer of `query`, which [`ended`](Self::ended) as this and is named `id`.
    fn answer(
        &self,
        id: &str,
        query: &Value,
        row_cap: u32,
        share: &mut Share,
        until: &Until,
    ) -> WcolResult<Delegated> {
        succeeded(&query["Status"])?;
        let scanned = &query["Statistics"]["DataScannedInBytes"];
        Ok(Delegated {
            json: self.rows(id, query["StatementType"] == "DML", row_cap, share, until)?,
            id: id.into(),
            scanned: scanned.as_u64().unwrap_or(0),
        })
    }

    /// The rows of query `id`, the first of which are the columns' names where they are `headed`.
    fn rows(
        &self,
        id: &str,
        headed: bool,
        row_cap: u32,
        share: &mut Share,
        until: &Until,
    ) -> WcolResult<String> {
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
            let page = self.api.ask("GetQueryResults", &request, until)?;
            let columns = list(&page["ResultSet"]["ResultSetMetadata"], "ColumnInfo");
            let names: Vec<String> = (columns.iter())
                .map(|column| column["Name"].as_str().unwrap_or_default().to_lowercase())
                .collect();
            let mut read = list(&page["ResultSet"], "Rows");
            if headed && next.is_none() {
                read = read.get(1..).unwrap_or_default();
            }
            share.grow(read.iter().map(row_bytes).sum(), ROOM_WAIT)?;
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
}

/// What a client is told of an answer of Athena's that did not come, for `why`.
pub(crate) fn unheard(why: &WcolError) -> (u16, Value) {
    let why = json!({ "__type": "InternalServerException", "Message": why.as_str() });
    (500, why)
}

/// An error if a query that ended with `status` has no rows.
fn succeeded(status: &Value) -> WcolResult<()> {
    let class = match text(status, "State")? {
        "SUCCEEDED" => return Ok(()),
        "CANCELLED" => ErrorClass::Refused,
        _ if status["AthenaError"]["Retryable"] == true => ErrorClass::Retryable,
        _ => ErrorClass::BadInput,
    };
    let why = status["StateChangeReason"].as_str();
    let why = why.unwrap_or("no reason given");
    Err(WcolError::new(class, format!("it failed: {why}")))
}

fn text<'v>(value: &'v Value, key: &str) -> WcolResult<&'v str> {
    let missing = || WcolError::new(ErrorClass::Bug, format!("Athena's answer has no {key}"));
    value[key].as_str().ok_or_else(missing)
}

fn list<'v>(value: &'v Value, key: &str) -> &'v [Value] {
    value[key].as_array().map_or(&[], Vec::as_slice)
}

/// What `row` takes as it is held and as the text it becomes.
fn row_bytes(row: &Value) -> u64 {
    let cell = |cell: &Value| {
        let text = cell["VarCharValue"].as_str().map_or(0, str::len);
        2 * text + size_of::<Value>()
    };
    list(row, "Data").iter().map(cell).sum::<usize>() as u64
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
pub fn token() -> WcolResult<String> {
    let mut bytes = [0; 32];
    (SystemRandom::new().fill(&mut bytes))
        .map_err(|_| WcolError::new(ErrorClass::Retryable, "no random bytes"))?;
    Ok(hex(&bytes))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::json_value;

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
