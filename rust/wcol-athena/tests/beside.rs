//! What goes to Athena and what does not, beside something that answers one query and has no engine.

mod fake;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fake::Says;
use serde_json::{json, Value};
use wcol_athena::{Answer, Athena, Beside, Here, Times};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_http::Reply;
use wcol_plan::plan::ResultType;
use wcol_remote::config::{Config, Credentials};
use wcol_remote::s3::S3;
use wcol_request::room::Room;
use wcol_request::stop::Watch;

const OURS: &str = "SELECT 1 AS n";
const THEIRS: &str = "SELECT theirs";
const WRONG: &str = "SELECT wrong";

struct One(Arc<Room>);

impl Here for One {
    fn answer(&self, sql: &str, _: &mut Watch<'_>) -> WcolResult<Answer> {
        match sql {
            OURS => Ok(Answer {
                json: r#"{"columns":["n"],"rows":[[1]]}"#.into(),
                types: vec![ResultType::Int64],
                share: self.0.share(),
            }),
            _ => Err(WcolError::new(ErrorClass::Refused, "not one of ours")),
        }
    }
}

/// An Athena that keeps answers itself, so that none is written to S3, and what stands beside it.
fn beside() -> (Arc<fake::Athena>, Arc<Beside>) {
    beside_for(Duration::from_secs(5))
}

/// Where a request about a query waits for its end for so long.
fn beside_for(hold: Duration) -> (Arc<fake::Athena>, Arc<Beside>) {
    let managed = json!({ "ManagedQueryResultsConfiguration": { "Enabled": true } });
    let rows = Says::Rows(vec![("n", "integer")], vec![vec![Some("2".into())]]);
    let athena = Arc::new(fake::Athena::default());
    *athena.workgroup.lock().unwrap() = Some(managed);
    let fails = Says::Fails("no such column");
    *athena.answers.lock().unwrap() = [(THEIRS.into(), rows), (WRONG.into(), fails)].into();
    let endpoint = format!("http://{}", fake::serve(Arc::clone(&athena)));
    let config = |service| Config {
        endpoint: endpoint.clone(),
        service,
        region: "eu-west-1".into(),
        identity: Some(
            Credentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }
            .into(),
        ),
    };
    let client = Athena::new(config("athena"), "db".into()).unwrap();
    let s3 = Arc::new(S3::new(config("s3"), 1));
    let times = Times {
        hold,
        work: None,
        room: Duration::ZERO,
    };
    let beside = Beside::new(client, s3, Arc::new(Room::new(1 << 20)), times).unwrap();
    (athena, Arc::new(beside))
}

fn here() -> Arc<One> {
    Arc::new(One(Arc::new(Room::new(1 << 20))))
}

/// Which of the two answered `operation` of Athena's API, if it says, and what.
fn asked(beside: &Arc<Beside>, operation: &str, request: &Value) -> (Option<String>, Value) {
    let target = format!("AmazonAthena.{operation}");
    let Reply::Json(200, headers, body) = beside.api(here(), &target, &request.to_string()) else {
        panic!("{operation} failed");
    };
    let engine = headers
        .into_iter()
        .find(|(name, _)| *name == "x-wcol-engine");
    let body = serde_json::from_str((*body).as_ref()).unwrap();
    (engine.map(|(_, engine)| engine), body)
}

/// As [`asked`], to start `sql`, of a token that starts with `token`.
fn begin(beside: &Arc<Beside>, sql: &str, token: &str) -> (Option<String>, Value) {
    let start = json!({
        "QueryString": sql,
        "ClientRequestToken": format!("{token:-<32}"),
        "QueryExecutionContext": { "Database": "db" },
    });
    asked(beside, "StartQueryExecution", &start)
}

#[test]
fn a_client_of_athenas_api_gets_either_ones_rows() {
    let (athena, beside) = beside();
    for (sql, engine, cell) in [(OURS, "wcol", "1"), (THEIRS, "athena", "2")] {
        let (by, started) = begin(&beside, sql, engine);
        assert_eq!(by.as_deref(), Some(engine));
        let (_, described) = asked(&beside, "GetQueryExecution", &started);
        assert_eq!(described["QueryExecution"]["Status"]["State"], "SUCCEEDED");
        let (_, results) = asked(&beside, "GetQueryResults", &started);
        let row = &results["ResultSet"]["Rows"][1]["Data"];
        assert_eq!(*row, json!([{ "VarCharValue": cell }]));
    }
    assert_eq!(*athena.started.lock().unwrap(), [THEIRS]);
    assert_eq!(beside.status()["wcol"], 1);
    assert_eq!(beside.status()["athena"], 1);
}

/// Queries that ended in Athena, by the names of ours that their clients have, as Athena had not
/// named them when they were asked for.
fn renamed<const N: usize>() -> (Arc<fake::Athena>, Arc<Beside>, [String; N]) {
    let (athena, beside) = beside_for(Duration::from_millis(50));
    *athena.slow.lock().unwrap() = Duration::from_millis(400);
    let ids = std::array::from_fn(|at| {
        let (by, started) = begin(&beside, THEIRS, &at.to_string());
        assert_eq!(by.as_deref(), Some("wcol"), "it has a name already");
        started["QueryExecutionId"].as_str().unwrap().to_owned()
    });
    for id in &ids {
        let state = || {
            let (_, body) = asked(&beside, "GetQueryExecution", &named(id));
            assert_eq!(body["QueryExecution"]["QueryExecutionId"], *id);
            body["QueryExecution"]["Status"]["State"].clone()
        };
        while state() != "SUCCEEDED" {}
    }
    athena.asked.lock().unwrap().clear();
    (athena, beside, ids)
}

fn named(id: &str) -> Value {
    json!({ "QueryExecutionId": id })
}

#[test]
fn athena_is_asked_once_for_all_the_queries_of_a_batch() {
    let (athena, beside, ids) = renamed::<3>();
    let [first, second, third] = &ids;
    let batch = json!({ "QueryExecutionIds": [first, second, third, "nope"] });
    let (_, batch) = asked(&beside, "BatchGetQueryExecution", &batch);
    let of = |list: &str| -> BTreeSet<String> {
        let all = batch[list].as_array().unwrap().iter();
        all.map(|one| one["QueryExecutionId"].as_str().unwrap().into())
            .collect()
    };
    assert_eq!(of("QueryExecutions"), ids.into());
    assert_eq!(of("UnprocessedQueryExecutionIds"), ["nope".into()].into());
    assert_eq!(*athena.asked.lock().unwrap(), ["BatchGetQueryExecution"]);
}

#[test]
fn athena_tells_the_statistics_of_a_query_by_the_name_its_client_has() {
    let (_athena, beside, [id]) = renamed();
    let (_, said) = asked(&beside, "GetQueryRuntimeStatistics", &named(&id));
    assert_eq!(
        said["QueryRuntimeStatistics"]["Rows"]["OutputRows"], 1,
        "{said}"
    );
}

#[test]
fn says_why_a_query_was_handed_over() {
    let (athena, beside) = beside();
    let why = WcolError::new(ErrorClass::Refused, "not one of ours");
    let handed = beside.delegate(THEIRS, 0, &why, &|| false);
    let body = handed.answer.unwrap().unwrap();
    let answer: Value = serde_json::from_str((*body).as_ref()).unwrap();
    assert_eq!(answer, json!({ "columns": ["n"], "rows": [[2]] }));
    let reason = ("x-wcol-reason", "not one of ours".to_owned());
    assert!(handed.headers.contains(&reason));

    let handed = beside.delegate(WRONG, 0, &why, &|| false);
    let failed = handed.answer.unwrap().err().unwrap();
    assert_eq!(failed.class(), ErrorClass::BadInput);
    assert!(failed.as_str().contains("no such column"), "{failed}");
    assert!(athena.stopped.lock().unwrap().is_empty());
}

/// Its name comes after its client has gone, and without that it would run to its end. Athena is
/// too busy for the stop at first.
#[test]
fn a_query_whose_client_left_as_it_was_started_is_stopped() {
    let (athena, beside) = beside();
    *athena.busy_with.lock().unwrap() = vec!["StopQueryExecution"; 2];
    *athena.slow.lock().unwrap() = Duration::from_millis(500);
    let why = WcolError::new(ErrorClass::Refused, "not one of ours");
    let is_gone = || !athena.started.lock().unwrap().is_empty();
    let handed = beside.delegate(THEIRS, 0, &why, &is_gone);
    assert!(handed.answer.unwrap().is_err());
    assert_eq!(*athena.stopped.lock().unwrap(), ["0"]);
}

/// Its client is told to ask again, which starts another beside it.
#[test]
fn a_query_that_athena_does_not_tell_of_is_stopped() {
    let (athena, beside) = beside();
    *athena.busy_with.lock().unwrap() = vec!["GetQueryExecution"; 4];
    let why = WcolError::new(ErrorClass::Refused, "not one of ours");
    let handed = beside.delegate(THEIRS, 0, &why, &|| false);
    let failed = handed.answer.unwrap().err().unwrap();
    assert_eq!(failed.class(), ErrorClass::Retryable);
    assert_eq!(*athena.stopped.lock().unwrap(), ["0"]);
}

/// Its client is told of the stop at once, and nobody asks Athena for it again.
#[test]
fn a_query_that_its_client_stopped_as_it_was_started_is_stopped_in_athena() {
    let (athena, beside) = beside_for(Duration::ZERO);
    *athena.slow.lock().unwrap() = Duration::from_millis(500);
    *athena.busy_with.lock().unwrap() = vec!["StopQueryExecution"; 2];
    let (_, started) = begin(&beside, THEIRS, "0");
    let until = |came: &dyn Fn() -> bool| {
        let began = Instant::now();
        while !came() {
            assert!(began.elapsed().as_secs() < 20);
            thread::sleep(Duration::from_millis(10));
        }
    };
    until(&|| !athena.started.lock().unwrap().is_empty());
    asked(&beside, "StopQueryExecution", &started);
    until(&|| *athena.stopped.lock().unwrap() == ["0"]);
}
