//! What goes to Athena and what does not, beside something that answers one query and has no engine.

mod fake;

use std::sync::Arc;
use std::time::Duration;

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
        hold: Duration::from_secs(5),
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

#[test]
fn a_client_of_athenas_api_gets_either_ones_rows() {
    let (athena, beside) = beside();
    for (sql, engine, cell) in [(OURS, "wcol", "1"), (THEIRS, "athena", "2")] {
        let start = json!({
            "QueryString": sql,
            "ClientRequestToken": format!("{engine:-<32}"),
            "QueryExecutionContext": { "Database": "db" },
        });
        let (by, started) = asked(&beside, "StartQueryExecution", &start);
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

#[test]
fn says_why_a_query_was_handed_over() {
    let (_, beside) = beside();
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
}

/// Its name comes after its client has gone, and without that it would run to its end.
#[test]
fn a_query_whose_client_left_as_it_was_started_is_stopped() {
    let (athena, beside) = beside();
    *athena.slow.lock().unwrap() = Duration::from_millis(500);
    let why = WcolError::new(ErrorClass::Refused, "not one of ours");
    let is_gone = || !athena.started.lock().unwrap().is_empty();
    let handed = beside.delegate(THEIRS, 0, &why, &is_gone);
    assert!(handed.answer.unwrap().is_err());
    assert_eq!(*athena.stopped.lock().unwrap(), ["0"]);
}
