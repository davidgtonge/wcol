//! Athena's own API, so that its clients need no more than this server's address: `POST /` with
//! the operation in `x-amz-target`.
//!
//! A query that is started is run here if it can be, under a name of ours. One that cannot be is
//! started in Athena with the same request; if its client still waits, it is told Athena's own name
//! for it, and all it asks after that goes there as it is. All that is not about a query of ours goes
//! there too. An answer is left in S3 where Athena would leave it, as some clients read it there.
//!
//! No signature is checked: nobody but AWS can. Whoever reaches the server asks as the server.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_http::Reply;

use super::beside::{header_text, Beside};
use super::executions::{Begun, Execution, Outcome, ROWS_BYTES};
use super::output::Output;
use super::result_set::ResultSet;
use super::CATALOG;
use crate::server::{Failed, Server};

impl Server {
    /// The answer to `body`, a request of `target`: `AmazonAthena.StartQueryExecution`.
    pub(crate) fn athena_api(self: &Arc<Self>, beside: &Beside, target: &str, body: &str) -> Reply {
        let operation = target.strip_prefix("AmazonAthena.").unwrap_or_default();
        let Ok(request) = serde_json::from_str::<Value>(body) else {
            return said(400, &invalid("the request is not JSON"));
        };
        if operation == "StartQueryExecution" {
            return self.start(beside, request);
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
        if let Outcome::Delegated(theirs) = &execution.outcome {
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

    fn start(self: &Arc<Self>, beside: &Beside, request: Value) -> Reply {
        let request = Arc::new(request);
        if let Err(why) = is_ours(&request, &beside.athena.database) {
            return handed_over(beside, &request, &why);
        }
        let id = match name() {
            Ok(id) => id,
            Err(why) => return handed_over(beside, &request, why.as_str()),
        };
        let id = match beside.executions.begin(&id, Arc::clone(&request)) {
            Begun::New(stop) => {
                let (server, id) = (Arc::clone(self), id.clone());
                let run = {
                    let (request, id) = (Arc::clone(&request), id.clone());
                    move || server.execute(&id, &request, &stop)
                };
                if thread::Builder::new().spawn(run).is_err() {
                    beside.executions.stop(&id);
                    return handed_over(beside, &request, "no thread was free");
                }
                id
            }
            Begun::Before(id) => id,
            Begun::Full => return handed_over(beside, &request, "too many queries run"),
        };
        let ended = beside.executions.wait(&id, self.settings.hold);
        match ended.map(|execution| execution.outcome) {
            Some(Outcome::Delegated(theirs)) => named(&theirs, "athena"),
            Some(Outcome::Refused(status, why)) => said(status, &why),
            _ => named(&id, "wcol"),
        }
    }

    /// Run query `id`, which `request` started, here or else in Athena.
    fn execute(&self, id: &str, request: &Value, stop: &AtomicBool) {
        let Some(beside) = &self.athena else {
            return;
        };
        let outcome = match self.answered(beside, id, request, stop) {
            Ok(outcome) => {
                beside.kept.fetch_add(1, Ordering::Relaxed);
                outcome
            }
            // Its time limit sets `stop` too, and is no reason to leave it.
            Err(_) if !beside.executions.runs(id) => return,
            Err(why) => {
                log(id, why.reason());
                why.show_fault();
                delegated(beside, request)
            }
        };
        let theirs = match &outcome {
            Outcome::Delegated(theirs) => Some(theirs.clone()),
            _ => None,
        };
        if !beside.executions.end(id, outcome) {
            // It was stopped while it was started there.
            if let Some(theirs) = theirs {
                let stop = json!({ "QueryExecutionId": theirs });
                let _ = beside.athena.api.forward("StopQueryExecution", &stop);
            }
        }
    }

    fn answered(
        &self,
        beside: &Beside,
        id: &str,
        request: &Value,
        stop: &AtomicBool,
    ) -> Result<Outcome, Failed> {
        let output = Output::of(&beside.workgroups, &beside.athena, request, id)?;
        let sql = request["QueryString"].as_str().unwrap_or_default();
        let (_, answer) = self.answer(sql, stop)?;
        let rows = ResultSet::new(&answer.json, answer.types)?;
        if rows.bytes() > ROWS_BYTES {
            let why = "the answer is larger than is kept here";
            return Err(WcolError::new(ErrorClass::Refused, why).into());
        }
        let output = match output {
            Some(output) => {
                (beside.s3).put(&output.object, rows.csv().as_bytes(), output.headers)?;
                Some(output.object.to_string())
            }
            None => None,
        };
        let rows = Arc::new(rows);
        Ok(Outcome::Answered { rows, output })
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
            Reply::Json(
                200,
                headers,
                json!({ "QueryExecutionId": theirs }).to_string(),
            )
        }
        _ => said(500, &json!({})),
    }
}

fn delegated(beside: &Beside, request: &Value) -> Outcome {
    let (status, body) = beside.athena.api.forward("StartQueryExecution", request);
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
    Reply::Json(200, headers, json!({ "QueryExecutionId": id }).to_string())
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
    let ids = request["QueryExecutionIds"].as_array();
    for id in ids.into_iter().flatten() {
        let name = id.as_str().unwrap_or_default();
        let Some(execution) = beside.executions.wait(name, Duration::ZERO) else {
            theirs.push(id.clone());
            continue;
        };
        let Outcome::Delegated(other) = &execution.outcome else {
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
    let not_yet = |state: &str| {
        let why = format!("Query has not yet finished. Current state: {state}");
        said(400, &invalid(&why))
    };
    match &execution.outcome {
        Outcome::Answered { rows, .. } => {
            let next = request["NextToken"].as_str();
            match rows.page(next, request["MaxResults"].as_u64()) {
                Ok(page) => said(200, &page),
                Err(why) => said(400, &invalid(why.as_str())),
            }
        }
        outcome => not_yet(state(outcome)),
    }
}

fn state(outcome: &Outcome) -> &'static str {
    match outcome {
        Outcome::Running | Outcome::Delegated(_) => "RUNNING",
        Outcome::Answered { .. } => "SUCCEEDED",
        Outcome::Refused(..) => "FAILED",
        Outcome::Cancelled => "CANCELLED",
    }
}

/// `execution`, named `id`, as `GetQueryExecution` describes one.
fn describe(id: &str, execution: &Execution) -> Value {
    let request = &execution.request;
    let seconds = |time: SystemTime| {
        let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        since.as_millis() as f64 / 1000.0
    };
    let end = execution.ended.unwrap_or_else(SystemTime::now);
    let took = end.duration_since(execution.started).unwrap_or_default();
    let mut status = json!({
        "State": state(&execution.outcome),
        "SubmissionDateTime": seconds(execution.started),
    });
    if let Some(ended) = execution.ended {
        status["CompletionDateTime"] = json!(seconds(ended));
    }
    let mut described = json!({
        "QueryExecutionId": id,
        "Query": request["QueryString"],
        "StatementType": "DML",
        "SubstatementType": "SELECT",
        "QueryExecutionContext": request["QueryExecutionContext"],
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
    match &execution.outcome {
        Outcome::Answered { output, .. } => match output {
            Some(output) => described["ResultConfiguration"] = json!({ "OutputLocation": output }),
            None => described["ManagedQueryResultsConfiguration"] = json!({ "Enabled": true }),
        },
        Outcome::Refused(_, body) => {
            let why = ["Message", "message"]
                .iter()
                .find_map(|key| body[key].as_str());
            status["StateChangeReason"] = json!(why.unwrap_or("Athena did not start it"));
        }
        Outcome::Running | Outcome::Delegated(_) | Outcome::Cancelled => {}
    }
    described["Status"] = status;
    described
}

fn invalid(why: &str) -> Value {
    json!({ "__type": "InvalidRequestException", "Message": why })
}

fn said(status: u16, body: &Value) -> Reply {
    Reply::Json(status, Vec::new(), body.to_string())
}

/// A name for a query, written as Athena writes its own.
fn name() -> WcolResult<String> {
    let mut name = super::token()?;
    name.truncate(32);
    for at in [20, 16, 12, 8] {
        name.insert(at, '-');
    }
    Ok(name)
}
