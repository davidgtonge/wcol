//! Athena's own API, so that its clients need no more than this server's address: `POST /` with
//! the operation in `x-amz-target`.
//!
//! A query that is started is run here if it can be, under a name of ours. One that cannot be is
//! started in Athena with the same request; if its client still waits, it is told Athena's own name
//! for it, and all it asks after that goes there as it is. All that is not about a query of ours goes
//! there too. What this server says, of its own or of Athena's, is held only while there is
//! [`room`](wcol_request::room). An answer is
//! left in S3 where Athena would leave it, as some clients read it there.
//!
//! No signature is checked: nobody but AWS can. Whoever reaches the server asks as the server.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_http::Reply;
use wcol_remote::aws::message;
use wcol_request::room::{held, NoRoom};
use wcol_request::stop::{Stop, Watch, Why};

use crate::beside::{header_text, show_fault, Beside};
use crate::client::{token, unheard, CATALOG};
use crate::executions::{Begun, Execution, Outcome, Started};
use crate::output::Output;
use crate::request::{About, Asked, Batch, Operation, Question, Start};
use crate::result_set::ResultSet;
use crate::Here;

/// Athena's own limits. The characters of a query, of its workgroup's name, and of a token, a shorter
/// one of which may be another client's too:
const SQL_CHARS: usize = 262_144;
const WORKGROUP_CHARS: usize = 128;
const TOKEN_CHARS: RangeInclusive<usize> = 32..=128;
/// Queries that one request may ask after.
const BATCH: usize = 50;

impl Beside {
    /// The answer to `body`, a request of `target`: `AmazonAthena.StartQueryExecution`. A query is
    /// run `here` if it can be.
    pub fn api(self: &Arc<Self>, here: Arc<dyn Here>, target: &str, body: &str) -> Reply {
        let reply = self.reply(here, target, body).unwrap_or_else(|why| {
            let why = format!("the request is not one of Athena's: {why}");
            said(400, &invalid(&why))
        });
        let Reply::Json(status, headers, body) = reply else {
            return reply;
        };
        let mut share = self.room.share();
        match share.grow((*body).as_ref().len() as u64, Duration::ZERO) {
            Ok(()) => Reply::Json(status, headers, held(body, share)),
            // Which Athena's clients take to ask again later.
            Err(why @ NoRoom::Now) => {
                let why = WcolError::from(why);
                let why = json!({ "__type": "TooManyRequestsException", "Message": why.as_str() });
                said(400, &why)
            }
            Err(why @ NoRoom::Ever(_)) => said(400, &invalid(WcolError::from(why).as_str())),
        }
    }

    /// An error if `body` is not a request of `target`'s.
    fn reply(
        self: &Arc<Self>,
        here: Arc<dyn Here>,
        target: &str,
        body: &str,
    ) -> serde_json::Result<Reply> {
        let name = target.strip_prefix("AmazonAthena.").unwrap_or_default();
        match Operation::named(name) {
            Some(Operation::Start) => Ok(self.start(here, &Asked::read(body)?)),
            Some(Operation::Batch) => Ok(batch(self, &read(body)?)),
            Some(Operation::About(question)) => self.about(question, name, body),
            None => Ok(forwarded(self, name, &read(body)?)),
        }
    }

    /// The answer to `body`, the request of `operation` that asks `question` of a query.
    fn about(&self, question: Question, operation: &str, body: &str) -> serde_json::Result<Reply> {
        let about: About = read(body)?;
        let id = &about.query_execution_id;
        let most = match question {
            Question::Execution => self.times.hold,
            Question::Results | Question::Statistics | Question::Stop => Duration::ZERO,
        };
        let Some(execution) = self.executions.wait(id, most) else {
            return Ok(forwarded(self, operation, &read(body)?));
        };
        if let Some(Outcome::Delegated(theirs)) = execution.outcome() {
            return Ok(renamed(self, operation, read(body)?, theirs, id));
        }
        Ok(match question {
            Question::Execution => {
                let described = describe(id, &execution);
                said(200, &json!({ "QueryExecution": described }))
            }
            Question::Results => results(&execution, &about),
            // Of one that ran here: Athena says that it knows no such query.
            Question::Statistics => forwarded(self, operation, &read(body)?),
            Question::Stop => {
                self.executions.stop(id);
                said(200, &json!({}))
            }
        })
    }

    /// Start the query that is `asked` for.
    fn start(self: &Arc<Self>, here: Arc<dyn Here>, asked: &Asked) -> Reply {
        if let Err(why) = is_ours(&asked.start, &self.athena.database) {
            return handed_over(self, asked, &why);
        }
        let token = asked.start.client_request_token.as_deref();
        let id = match self.executions.name(token) {
            Ok(id) => id,
            Err(why) => return handed_over(self, asked, why.as_str()),
        };
        match self.executions.begin(&id, asked.clone()) {
            Begun::New(stop) => {
                let run = {
                    let beside = Arc::clone(self);
                    let (id, asked, stop) = (id.clone(), asked.clone(), Arc::clone(&stop));
                    move || beside.execute(&*here, &id, &asked, &stop)
                };
                if thread::Builder::new().spawn(run).is_err() {
                    log(&id, "no thread was free");
                    ended(self, &id, &stop, delegated(self, asked).into());
                }
            }
            Begun::Before => {}
            Begun::Other => {
                let why = "ClientRequestToken is another query's: the requests do not match";
                return said(400, &invalid(why));
            }
            Begun::Full => return handed_over(self, asked, "too many queries run"),
        }
        let execution = self.executions.wait(&id, self.times.hold);
        match execution.as_ref().and_then(Execution::outcome) {
            Some(Outcome::Delegated(theirs)) => named(theirs, "athena"),
            Some(Outcome::Refused(status, why)) => said(*status, why),
            _ => named(&id, "wcol"),
        }
    }

    /// Run query `id`, which was `asked` for, here or else in Athena.
    fn execute(&self, here: &dyn Here, id: &str, asked: &Asked, stop: &Stop) {
        let here = || {
            let outcome = self.answered(here, id, &asked.start, stop)?;
            self.count_kept();
            Ok(outcome)
        };
        let there = |why: &WcolError| {
            if stop.why() == Some(Why::Cancelled) {
                return Outcome::Cancelled;
            }
            log(id, why.as_str());
            show_fault(why);
            delegated(self, asked).into()
        };
        ended(self, id, stop, outcome(here, there));
    }

    fn answered(
        &self,
        here: &dyn Here,
        id: &str,
        start: &Start,
        stop: &Stop,
    ) -> WcolResult<Outcome> {
        // Whoever asked has its name, and may come for it on another connection.
        let mut watch = Watch::new(stop, self.times.work, &|| false);
        let output =
            watch.over(|until| Output::of(&self.workgroups, &self.athena, start, id, until))?;
        let mut answer = here.answer(&start.query_string, &mut watch)?;
        (answer.share).grow(ResultSet::bytes_of(&answer.json), self.times.room)?;
        let rows = ResultSet::new(&answer.json, answer.types)?;
        let output = match output {
            Some(output) => {
                watch.over(|until| {
                    let csv = rows.csv();
                    (self.s3).put(&output.object, csv.as_bytes(), output.headers, until)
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
    here: impl FnOnce() -> WcolResult<Outcome>,
    there: impl FnOnce(&WcolError) -> Outcome,
) -> Outcome {
    let fault = || WcolError::new(ErrorClass::Bug, "a fault while it ran");
    let here = catch_unwind(AssertUnwindSafe(here)).unwrap_or_else(|_| Err(fault()));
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
            let _ = beside.athena.forward("StopQueryExecution", &theirs);
        }
    }
}

/// Whether the query that `start` starts may be run here, whose tables are `database`'s; else why
/// not.
fn is_ours(start: &Start, database: &str) -> Result<(), String> {
    let context = &start.query_execution_context;
    let is = |theirs: &Option<String>, ours: &str| {
        (theirs.as_ref()).map(|theirs| theirs.eq_ignore_ascii_case(ours))
    };
    if is(&context.database, database) != Some(true) {
        return Err(format!("its database is not {database}"));
    }
    if is(&context.catalog, CATALOG) == Some(false) {
        return Err("it is of another catalog".into());
    }
    let long = start.query_string.chars().count() > SQL_CHARS;
    if long || start.work_group().len() > WORKGROUP_CHARS {
        return Err("it is longer than Athena takes".into());
    }
    let token = start.client_request_token.as_ref();
    if token.is_some_and(|token| !TOKEN_CHARS.contains(&token.len())) {
        return Err("its token is not as long as Athena's are".into());
    }
    match &start.execution_parameters {
        Some(given) if !given.is_empty() => Err("it has parameters".into()),
        _ => Ok(()),
    }
}

/// The query that is `asked` for started in Athena, which was not run here, for `why`.
fn handed_over(beside: &Beside, asked: &Asked, why: &str) -> Reply {
    match delegated(beside, asked) {
        Err((status, body)) => said(status, &body),
        Ok(theirs) => {
            log(&theirs, why);
            let headers = vec![
                ("x-wcol-engine", "athena".into()),
                ("x-wcol-reason", header_text(why)),
            ];
            let named = json!({ "QueryExecutionId": theirs });
            Reply::Json(200, headers, Box::new(named.to_string()))
        }
    }
}

/// The query that is `asked` for started in Athena, asked again where Athena is busy: under a token,
/// by which it is started once. No watch is over it, so it is wanted to its end, which its attempts
/// and their time limit bound.
fn delegated(beside: &Beside, asked: &Asked) -> Started {
    let start = || {
        let mut request = asked.whole()?;
        if request["ClientRequestToken"].is_null() {
            request["ClientRequestToken"] = json!(token()?);
        }
        (beside.athena.api).repeated("StartQueryExecution", &request, &Until::Never)
    };
    let (status, body) = start().unwrap_or_else(|why| unheard(&why));
    match body["QueryExecutionId"].as_str() {
        Some(theirs) if status == 200 => {
            beside.delegated.fetch_add(1, Ordering::Relaxed);
            Ok(theirs.into())
        }
        _ => Err((status, body)),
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
    let (status, body) = beside.athena.forward(operation, request);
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
    let (status, mut body) = beside.athena.forward(operation, &request);
    if let Some(id) = body.pointer_mut("/QueryExecution/QueryExecutionId") {
        *id = json!(ours);
    }
    said(status, &body)
}

/// Each query's description, from here or from Athena, which is asked once for all that it has.
fn batch(beside: &Beside, request: &Batch) -> Reply {
    let mut ours = Vec::new();
    // By Athena's name for each, the names by which its client asks for it.
    let mut theirs: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    let ids = &request.query_execution_ids;
    if ids.len() > BATCH {
        let why = format!("QueryExecutionIds has more than {BATCH} names");
        return said(400, &invalid(&why));
    }
    for name in ids {
        let Some(execution) = beside.executions.wait(name, Duration::ZERO) else {
            theirs.entry(name.clone()).or_default().push(name);
            continue;
        };
        match execution.outcome() {
            Some(Outcome::Delegated(other)) => {
                theirs.entry(other.clone()).or_default().push(name);
            }
            _ => ours.push(describe(name, &execution)),
        }
    }
    let mut answer = json!({ "QueryExecutions": [], "UnprocessedQueryExecutionIds": [] });
    if !theirs.is_empty() || ours.is_empty() {
        let asked = json!({ "QueryExecutionIds": theirs.keys().collect::<Vec<_>>() });
        let (status, body) = beside.athena.forward("BatchGetQueryExecution", &asked);
        if status != 200 {
            return said(status, &body);
        }
        answer = body;
        for list in ["QueryExecutions", "UnprocessedQueryExecutionIds"] {
            if let Some(all) = answer[list].as_array_mut() {
                *all = all.iter().flat_map(|one| by_names(one, &theirs)).collect();
            }
        }
    }
    if let Some(all) = answer["QueryExecutions"].as_array_mut() {
        all.extend(ours);
    }
    said(200, &answer)
}

/// `one`, which Athena said of a query by its own name, once for each of the `names` of its client's.
fn by_names(one: &Value, names: &BTreeMap<String, Vec<&str>>) -> Vec<Value> {
    let theirs = one["QueryExecutionId"].as_str().unwrap_or_default();
    let named = |ours: &&str| {
        let mut one = one.clone();
        one["QueryExecutionId"] = json!(ours);
        one
    };
    let ours = names.get(theirs).map_or(&[][..], Vec::as_slice);
    ours.iter().map(named).collect()
}

fn results(execution: &Execution, about: &About) -> Reply {
    let Some(Outcome::Answered { rows, .. }) = execution.outcome() else {
        let state = state(execution);
        let why = format!("Query has not yet finished. Current state: {state}");
        return said(400, &invalid(&why));
    };
    match rows.page(about.next_token.as_deref(), about.max_results) {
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
    let start = &execution.asked.start;
    let seconds = |time: SystemTime| {
        let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        since.as_millis() as f64 / 1000.0
    };
    let ended = execution.ended.as_ref().map(|(at, _)| *at);
    let context = &start.query_execution_context;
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
        "Query": start.query_string,
        "StatementType": "DML",
        "SubstatementType": "SELECT",
        "QueryExecutionContext": {
            "Database": context.database,
            "Catalog": context.catalog.as_deref().unwrap_or(CATALOG),
        },
        "WorkGroup": start.work_group(),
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

fn read<T: DeserializeOwned>(body: &str) -> serde_json::Result<T> {
    serde_json::from_str(body)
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

    use super::{is_ours, outcome, Asked, Outcome, SQL_CHARS};

    #[test]
    fn a_fault_is_an_outcome() {
        let failed = || Err(WcolError::from("no"));
        let came = outcome(|| panic!("here"), |_| Outcome::Delegated("0".into()));
        assert!(matches!(came, Outcome::Delegated(_)));
        let came = outcome(failed, |_| panic!("there"));
        assert!(matches!(came, Outcome::Refused(500, _)));
    }

    #[test]
    fn what_athena_would_not_take_is_not_ours() {
        let ours = |sql: usize, workgroup: usize, token: usize| {
            let request = json!({
                "QueryString": "x".repeat(sql),
                "WorkGroup": "w".repeat(workgroup),
                "ClientRequestToken": "t".repeat(token),
                "QueryExecutionContext": { "Database": "DB" },
            });
            let asked = Asked::read(&request.to_string()).unwrap();
            is_ours(&asked.start, "db").is_ok()
        };
        assert!(ours(SQL_CHARS, 128, 32) && ours(1, 1, 128));
        assert!(!ours(SQL_CHARS + 1, 1, 32) && !ours(1, 129, 32));
        assert!(!ours(1, 1, 0) && !ours(1, 1, 31) && !ours(1, 1, 129));
    }
}
