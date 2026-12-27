//! Athena's own API, so that its clients need no more than this server's address: `POST /` with
//! the operation in `x-amz-target`.
//!
//! A query that is started is run here if it can be, under a name of ours. One that cannot be is
//! started in Athena with the same request; if its client still waits, it is told Athena's own name
//! for it, and all it asks after that goes there as it is. All that is not about a query of ours goes
//! there too. What this server says, of its own or of Athena's, is held only while there is
//! [`room`](crate::room). An answer is left in S3 where Athena would leave it, as some clients read it there.
//!
//! No signature is checked: nobody but AWS can. Whoever reaches the server asks as the server.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError};
use wcol_http::Reply;
use wcol_remote::stop::Until;

use super::beside::{header_text, Beside};
use super::executions::{Asked, Begun, Execution, Outcome};
use super::output::Output;
use super::result_set::ResultSet;
use super::CATALOG;
use crate::aws::{message, unheard};
use crate::server::{held, Failed, Server};
use crate::stop::{Stop, Watch, Why};

/// Athena's own limits. The characters of a query, and of the workgroup's name:
const SQL_CHARS: usize = 262_144;
const WORKGROUP_CHARS: usize = 128;
/// Queries that one request may ask after.
const BATCH: usize = 50;

impl Server {
    /// The answer to `body`, a request of `target`: `AmazonAthena.StartQueryExecution`.
    pub(crate) fn athena_api(
        self: &Arc<Self>,
        beside: &Arc<Beside>,
        target: &str,
        body: &str,
    ) -> Reply {
        let reply = self.athena_reply(beside, target, body);
        let Reply::Json(status, headers, body) = reply else {
            return reply;
        };
        let mut share = self.room.share();
        match share.grow((*body).as_ref().len() as u64, Duration::ZERO) {
            Ok(()) => Reply::Json(status, headers, held(body, share)),
            // Which Athena's clients take to ask again later.
            Err(why) if why.class() == ErrorClass::Retryable => {
                let why = json!({ "__type": "TooManyRequestsException", "Message": why.as_str() });
                said(400, &why)
            }
            Err(why) => said(400, &invalid(why.as_str())),
        }
    }

    fn athena_reply(self: &Arc<Self>, beside: &Arc<Beside>, target: &str, body: &str) -> Reply {
        let operation = target.strip_prefix("AmazonAthena.").unwrap_or_default();
        let Ok(request) = serde_json::from_str::<Value>(body) else {
            return said(400, &invalid("the request is not JSON"));
        };
        if operation == "StartQueryExecution" {
            return self.start(beside, request, body);
        }
        if operation == "BatchGetQueryExecution" {
            return batch(beside, &request);
        }
        let id = request["QueryExecutionId"].as_str().unwrap_or_default();
        // Those that take a query's name, and know ours.
        let wait = match operation {
            "GetQueryExecution" => self.settings.hold,
            "GetQueryResults" | "StopQueryExecution" => Duration::ZERO,
            _ => return forwarded(beside, operation, &request),
        };
        let Some(execution) = beside.executions.wait(id, wait) else {
            return forwarded(beside, operation, &request);
        };
        if let Some(Outcome::Delegated(theirs)) = execution.outcome() {
            return renamed(beside, operation, request.clone(), theirs, id);
        }
        match operation {
            "GetQueryExecution" => {
                let described = describe(id, &execution);
                said(200, &json!({ "QueryExecution": described }))
            }
            "GetQueryResults" => results(&execution, &request),
            _ => {
                beside.executions.stop(id);
                said(200, &json!({}))
            }
        }
    }

    /// Start the query of `request`, whose text is `body`.
    fn start(self: &Arc<Self>, beside: &Arc<Beside>, request: Value, body: &str) -> Reply {
        if let Err(why) = is_ours(&request, &beside.athena.database) {
            return handed_over(beside, &request, &why);
        }
        let id = match (beside.executions).name(request["ClientRequestToken"].as_str()) {
            Ok(id) => id,
            Err(why) => return handed_over(beside, &request, why.as_str()),
        };
        match (beside.executions).begin(&id, Asked::new(body)) {
            Begun::New(stop) => {
                let run = {
                    let (server, beside) = (Arc::clone(self), Arc::clone(beside));
                    let (id, request, stop) = (id.clone(), request.clone(), Arc::clone(&stop));
                    move || server.execute(&beside, &id, &request, &stop)
                };
                if thread::Builder::new().spawn(run).is_err() {
                    log(&id, "no thread was free");
                    ended(beside, &id, &stop, delegated(beside, &request));
                }
            }
            Begun::Before => {}
            Begun::Other => {
                let why = "ClientRequestToken is another query's: the requests do not match";
                return said(400, &invalid(why));
            }
            Begun::Full => return handed_over(beside, &request, "too many queries run"),
        }
        let execution = beside.executions.wait(&id, self.settings.hold);
        match execution.as_ref().and_then(Execution::outcome) {
            Some(Outcome::Delegated(theirs)) => named(theirs, "athena"),
            Some(Outcome::Refused(status, why)) => said(*status, why),
            _ => named(&id, "wcol"),
        }
    }

    /// Run query `id`, which `request` started, here or else in Athena.
    fn execute(&self, beside: &Beside, id: &str, request: &Value, stop: &Stop) {
        let here = || {
            let outcome = self.answered(beside, id, request, stop)?;
            beside.kept.fetch_add(1, Ordering::Relaxed);
            Ok(outcome)
        };
        let there = |why: &Failed| {
            if stop.why() == Some(Why::Cancelled) {
                return Outcome::Cancelled;
            }
            log(id, why.reason());
            why.show_fault();
            delegated(beside, request)
        };
        ended(beside, id, stop, outcome(here, there));
    }

    fn answered(
        &self,
        beside: &Beside,
        id: &str,
        request: &Value,
        stop: &Stop,
    ) -> Result<Outcome, Failed> {
        // Whoever asked has its name, and may come for it on another connection.
        let mut watch = Watch::new(stop, self.settings.limits.time, &|| false);
        let output = watch
            .over(|until| Output::of(&beside.workgroups, &beside.athena, request, id, until))?;
        let sql = request["QueryString"].as_str().unwrap_or_default();
        let mut answered = self.answer(sql, &mut watch)?;
        let json = &answered.answer.json;
        (answered.share).grow(ResultSet::bytes_of(json), self.settings.wait)?;
        let rows = ResultSet::new(json, answered.answer.types)?;
        let output = match output {
            Some(output) => {
                watch.over(|until| {
                    let csv = rows.csv();
                    (beside.s3).put(&output.object, csv.as_bytes(), output.headers, until)
                })?;
                Some(output.object.to_string())
            }
            None => None,
        };
        let rows = Arc::new(rows);
        Ok(Outcome::Answered { rows, output })
    }
}

/// What comes of a query `here`, or else `there`. A fault in either is an outcome too, as a query
/// without one would run for ever.
fn outcome(
    here: impl FnOnce() -> Result<Outcome, Failed>,
    there: impl FnOnce(&Failed) -> Outcome,
) -> Outcome {
    let fault = || WcolError::new(ErrorClass::Bug, "a fault while it ran");
    let here = catch_unwind(AssertUnwindSafe(here)).unwrap_or_else(|_| Err(fault().into()));
    here.unwrap_or_else(|why| {
        catch_unwind(AssertUnwindSafe(|| there(&why))).unwrap_or_else(|_| {
            let (status, body) = unheard(&fault());
            Outcome::Refused(status, body)
        })
    })
}

/// Say that `outcome` came of query `id`. One that was stopped while it was started in Athena is
/// stopped there too.
fn ended(beside: &Beside, id: &str, stop: &Stop, outcome: Outcome) {
    let theirs = match &outcome {
        Outcome::Delegated(theirs) => Some(json!({ "QueryExecutionId": theirs })),
        _ => None,
    };
    if !beside.executions.end(id, stop, outcome) {
        if let Some(theirs) = theirs {
            let _ = beside.athena.api.forward("StopQueryExecution", &theirs);
        }
    }
}

/// Whether the query that `request` starts may be run here, whose tables are `database`'s; else why
/// not.
fn is_ours(request: &Value, database: &str) -> Result<(), String> {
    let context = &request["QueryExecutionContext"];
    let other = |name: &str, ours: &str| {
        let theirs = context[name].as_str().unwrap_or(ours);
        !theirs.eq_ignore_ascii_case(ours)
    };
    if context["Database"].is_null() || other("Database", database) {
        return Err(format!("its database is not {database}"));
    }
    if other("Catalog", CATALOG) {
        return Err("it is of another catalog".into());
    }
    let sql = request["QueryString"].as_str().unwrap_or_default();
    let workgroup = request["WorkGroup"].as_str().unwrap_or_default();
    if sql.chars().count() > SQL_CHARS || workgroup.len() > WORKGROUP_CHARS {
        return Err("it is longer than Athena takes".into());
    }
    match request["ExecutionParameters"].as_array() {
        Some(given) if !given.is_empty() => Err("it has parameters".into()),
        _ => Ok(()),
    }
}

/// `request`'s query started in Athena, which was not run here, for `why`.
fn handed_over(beside: &Beside, request: &Value, why: &str) -> Reply {
    match delegated(beside, request) {
        Outcome::Refused(status, body) => said(status, &body),
        Outcome::Delegated(theirs) => {
            log(&theirs, why);
            let headers = vec![
                ("x-wcol-engine", "athena".into()),
                ("x-wcol-reason", header_text(why)),
            ];
            let named = json!({ "QueryExecutionId": theirs });
            Reply::Json(200, headers, Box::new(named.to_string()))
        }
        _ => said(500, &json!({})),
    }
}

/// `request`'s query started in Athena, asked again where Athena is busy: under a token, by which it
/// is started once. No watch is over it, so it is wanted to its end, which its attempts and their time
/// limit bound.
fn delegated(beside: &Beside, request: &Value) -> Outcome {
    let start = || {
        let mut request = request.clone();
        if request["ClientRequestToken"].is_null() {
            request["ClientRequestToken"] = json!(super::token()?);
        }
        (beside.athena.api).repeated("StartQueryExecution", &request, &Until::Never)
    };
    let (status, body) = start().unwrap_or_else(|why| unheard(&why));
    match body["QueryExecutionId"].as_str() {
        Some(theirs) if status == 200 => {
            beside.delegated.fetch_add(1, Ordering::Relaxed);
            Outcome::Delegated(theirs.into())
        }
        _ => Outcome::Refused(status, body),
    }
}

fn log(id: &str, why: &str) {
    eprintln!("query {id} goes to Athena: {}", header_text(why));
}

fn named(id: &str, engine: &str) -> Reply {
    let headers = vec![("x-wcol-engine", engine.into())];
    let named = json!({ "QueryExecutionId": id });
    Reply::Json(200, headers, Box::new(named.to_string()))
}

fn forwarded(beside: &Beside, operation: &str, request: &Value) -> Reply {
    let (status, body) = beside.athena.api.forward(operation, request);
    said(status, &body)
}

/// Athena's answer about the query it knows as `theirs`, and its client as `ours`.
fn renamed(
    beside: &Beside,
    operation: &str,
    mut request: Value,
    theirs: &str,
    ours: &str,
) -> Reply {
    request["QueryExecutionId"] = json!(theirs);
    let (status, mut body) = beside.athena.api.forward(operation, &request);
    if let Some(id) = body.pointer_mut("/QueryExecution/QueryExecutionId") {
        *id = json!(ours);
    }
    said(status, &body)
}

/// Each query's description, from here or from Athena.
fn batch(beside: &Beside, request: &Value) -> Reply {
    let (mut ours, mut theirs) = (Vec::new(), Vec::new());
    let ids = (request["QueryExecutionIds"].as_array()).map_or(&[][..], Vec::as_slice);
    if ids.len() > BATCH {
        let why = format!("QueryExecutionIds has more than {BATCH} names");
        return said(400, &invalid(&why));
    }
    for id in ids {
        let name = id.as_str().unwrap_or_default();
        let Some(execution) = beside.executions.wait(name, Duration::ZERO) else {
            theirs.push(id.clone());
            continue;
        };
        let Some(Outcome::Delegated(other)) = execution.outcome() else {
            ours.push(describe(name, &execution));
            continue;
        };
        let asked = json!({ "QueryExecutionId": other });
        let (status, mut body) = beside.athena.api.forward("GetQueryExecution", &asked);
        if status != 200 {
            return said(status, &body);
        }
        body["QueryExecution"]["QueryExecutionId"] = json!(name);
        ours.push(body["QueryExecution"].take());
    }
    let mut answer = json!({ "QueryExecutions": [], "UnprocessedQueryExecutionIds": [] });
    if !theirs.is_empty() || ours.is_empty() {
        let asked = json!({ "QueryExecutionIds": theirs });
        let (status, body) = beside.athena.api.forward("BatchGetQueryExecution", &asked);
        if status != 200 {
            return said(status, &body);
        }
        answer = body;
    }
    if let Some(all) = answer["QueryExecutions"].as_array_mut() {
        all.extend(ours);
    }
    said(200, &answer)
}

fn results(execution: &Execution, request: &Value) -> Reply {
    let Some(Outcome::Answered { rows, .. }) = execution.outcome() else {
        let state = state(execution);
        let why = format!("Query has not yet finished. Current state: {state}");
        return said(400, &invalid(&why));
    };
    let next = request["NextToken"].as_str();
    match rows.page(next, request["MaxResults"].as_u64()) {
        Ok(page) => said(200, &page),
        Err(why) => said(400, &invalid(why.as_str())),
    }
}

fn state(execution: &Execution) -> &'static str {
    match execution.outcome() {
        None | Some(Outcome::Delegated(_)) => "RUNNING",
        Some(Outcome::Answered { .. }) => "SUCCEEDED",
        Some(Outcome::Refused(..)) => "FAILED",
        Some(Outcome::Cancelled) => "CANCELLED",
    }
}

/// `execution`, named `id`, as `GetQueryExecution` describes one.
fn describe(id: &str, execution: &Execution) -> Value {
    let request = execution.asked.read();
    let seconds = |time: SystemTime| {
        let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        since.as_millis() as f64 / 1000.0
    };
    let ended = execution.ended.as_ref().map(|(at, _)| *at);
    let context = &request["QueryExecutionContext"];
    let end = ended.unwrap_or_else(SystemTime::now);
    let took = end.duration_since(execution.started).unwrap_or_default();
    let mut status = json!({
        "State": state(execution),
        "SubmissionDateTime": seconds(execution.started),
    });
    if let Some(ended) = ended {
        status["CompletionDateTime"] = json!(seconds(ended));
    }
    let mut described = json!({
        "QueryExecutionId": id,
        "Query": request["QueryString"],
        "StatementType": "DML",
        "SubstatementType": "SELECT",
        "QueryExecutionContext": {
            "Database": context["Database"],
            "Catalog": context["Catalog"].as_str().unwrap_or(CATALOG),
        },
        "WorkGroup": request["WorkGroup"].as_str().unwrap_or("primary"),
        "EngineVersion": {
            "SelectedEngineVersion": "AUTO",
            "EffectiveEngineVersion": "Athena engine version 3",
        },
        "Statistics": {
            // Of Athena's, which is what is paid for.
            "DataScannedInBytes": 0,
            "EngineExecutionTimeInMillis": took.as_millis() as u64,
            "TotalExecutionTimeInMillis": took.as_millis() as u64,
        },
    });
    match execution.outcome() {
        Some(Outcome::Answered { output, .. }) => match output {
            Some(output) => described["ResultConfiguration"] = json!({ "OutputLocation": output }),
            None => described["ManagedQueryResultsConfiguration"] = json!({ "Enabled": true }),
        },
        Some(Outcome::Refused(_, body)) => {
            let why = message(body).unwrap_or("Athena did not start it");
            status["StateChangeReason"] = json!(why);
        }
        None | Some(Outcome::Delegated(_) | Outcome::Cancelled) => {}
    }
    described["Status"] = status;
    described
}

fn invalid(why: &str) -> Value {
    json!({ "__type": "InvalidRequestException", "Message": why })
}

fn said(status: u16, body: &Value) -> Reply {
    Reply::Json(status, Vec::new(), Box::new(body.to_string()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use wcol_data::error::WcolError;

    use super::{is_ours, outcome, Outcome, SQL_CHARS};

    #[test]
    fn a_fault_is_an_outcome() {
        let failed = || Err(WcolError::from("no").into());
        let came = outcome(|| panic!("here"), |_| Outcome::Delegated("0".into()));
        assert!(matches!(came, Outcome::Delegated(_)));
        let came = outcome(failed, |_| panic!("there"));
        assert!(matches!(came, Outcome::Refused(500, _)));
    }

    #[test]
    fn what_athena_would_not_take_is_not_ours() {
        let ours = |sql: usize, workgroup: usize| {
            let request = json!({
                "QueryString": "x".repeat(sql),
                "WorkGroup": "w".repeat(workgroup),
                "QueryExecutionContext": { "Database": "DB" },
            });
            is_ours(&request, "db").is_ok()
        };
        assert!(ours(SQL_CHARS, 128));
        assert!(!ours(SQL_CHARS + 1, 1) && !ours(1, 129));
    }
}
