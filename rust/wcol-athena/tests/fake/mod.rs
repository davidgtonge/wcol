//! An Athena in this process, whose answers are given beforehand, and a Glue. It checks what they
//! would of each request, of its signature only what it says it is of, and runs no SQL.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{json, Value};

pub enum Says {
    /// Its columns' names and types, and its rows' cells.
    Rows(Vec<(&'static str, &'static str)>, Vec<Vec<Option<String>>>),
    Fails(&'static str),
}

/// What it shows for its keys, and a server of a role's keys gives for `/keys`.
pub const POD_TOKEN: &str = "a-pod's-token";

#[derive(Default)]
pub struct Athena {
    /// Glue's tables of `db`, as it describes them.
    pub tables: Mutex<BTreeMap<String, Value>>,
    pub answers: Mutex<BTreeMap<String, Says>>,
    /// The queries started, whose numbers name them.
    pub started: Mutex<Vec<String>>,
    /// The operations asked of it.
    pub asked: Mutex<Vec<String>>,
    /// Which query each token started.
    tokens: Mutex<BTreeMap<String, usize>>,
    /// Requests yet to be told to come back.
    pub busy: Mutex<u32>,
    /// Operations yet to be told to come back, each as often as it is here.
    pub busy_with: Mutex<Vec<&'static str>>,
    /// How long it takes to say that a query is started.
    pub slow: Mutex<Duration>,
    /// Queries started whose client is not told so.
    pub lost: Mutex<u32>,
    /// Times yet to say of any query that it runs.
    pub running: Mutex<u32>,
    /// Whether queries of any database are taken.
    pub any_database: Mutex<bool>,
    /// The queries told to stop.
    pub stopped: Mutex<Vec<String>>,
    /// The settings of its workgroup, if not to leave answers in `s3://results/`.
    pub workgroup: Mutex<Option<Value>>,
}

/// Whether one was left of `count`, which it takes.
fn took(count: &Mutex<u32>) -> bool {
    let mut count = count.lock().unwrap();
    let left = *count > 0;
    *count -= u32::from(left);
    left
}

impl Athena {
    /// Whether it is too busy for this request, which is `action`.
    fn is_busy(&self, action: &str) -> bool {
        let mut with = self.busy_with.lock().unwrap();
        let this = with.iter().position(|busy| *busy == action);
        this.map(|at| with.remove(at)).is_some() || took(&self.busy)
    }
}

pub fn serve(athena: Arc<Athena>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let athena = Arc::clone(&athena);
            thread::spawn(move || drop(connection(&athena, stream)));
        }
    });
    address
}

fn connection(athena: &Athena, mut to: TcpStream) -> io::Result<()> {
    let mut from = BufReader::new(to.try_clone()?);
    loop {
        let (mut action, mut length, mut signed) = (String::new(), 0, String::new());
        let mut line = String::new();
        if from.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let of_keys = line.starts_with("GET /keys ");
        loop {
            line.clear();
            from.read_line(&mut line)?;
            let Some((name, value)) = line.trim_end().split_once(": ") else {
                break;
            };
            match name.to_ascii_lowercase().as_str() {
                "x-amz-target" => action = value.to_owned(),
                "authorization" => signed = value.to_owned(),
                "content-type" => assert_eq!(value, "application/x-amz-json-1.1"),
                "content-length" => length = value.parse().unwrap(),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        from.read_exact(&mut body)?;
        if of_keys {
            assert_eq!(signed, POD_TOKEN);
            let keys = r#"{"AccessKeyId": "ROLE", "SecretAccessKey": "s", "Token": "t",
                "Expiration": "2100-01-01T00:00:00Z"}"#;
            let length = keys.len();
            write!(
                to,
                "HTTP/1.1 200 -\r\ncontent-length: {length}\r\n\r\n{keys}"
            )?;
            continue;
        }
        let (service, action) = action.split_once('.').unwrap();
        let scope = match service {
            "AmazonAthena" => "/eu-west-1/athena/aws4_request",
            _ => "/eu-west-1/glue/aws4_request",
        };
        assert!(signed.contains(scope), "{signed}");
        if service == "AWSGlue" {
            let (status, answer) = glue(athena, action, &serde_json::from_slice(&body).unwrap());
            let (answer, length) = (answer.to_string(), answer.to_string().len());
            write!(
                to,
                "HTTP/1.1 {status} -\r\ncontent-length: {length}\r\n\r\n{answer}"
            )?;
            continue;
        }
        athena.asked.lock().unwrap().push(action.to_owned());
        let (status, answer) = match athena.is_busy(action) {
            true => (
                400,
                json!({ "__type": "com.amazonaws.athena#TooManyRequestsException" }),
            ),
            false => answer(athena, action, &serde_json::from_slice(&body).unwrap()),
        };
        if action == "StartQueryExecution" && status == 200 {
            if took(&athena.lost) {
                return Ok(());
            }
            let slow = *athena.slow.lock().unwrap();
            thread::sleep(slow);
        }
        let answer = answer.to_string();
        let length = answer.len();
        write!(
            to,
            "HTTP/1.1 {status} -\r\ncontent-length: {length}\r\n\r\n{answer}"
        )?;
    }
}

fn glue(athena: &Athena, action: &str, request: &Value) -> (u16, Value) {
    let missing = || {
        (
            400,
            json!({ "__type": "EntityNotFoundException", "Message": "none" }),
        )
    };
    if action == "GetDatabase" {
        return match request["Name"] == "db" {
            true => (200, json!({ "Database": { "Name": "db" } })),
            false => missing(),
        };
    }
    assert_eq!(
        (action, &request["DatabaseName"]),
        ("GetTable", &json!("db"))
    );
    let tables = athena.tables.lock().unwrap();
    match tables.get(request["Name"].as_str().unwrap()) {
        Some(table) => (200, json!({ "Table": table })),
        None => missing(),
    }
}

fn answer(athena: &Athena, action: &str, request: &Value) -> (u16, Value) {
    let mut started = athena.started.lock().unwrap();
    if action == "StartQueryExecution" {
        let any = *athena.any_database.lock().unwrap();
        assert!(any || request["QueryExecutionContext"]["Database"] == "db");
        let sql = request["QueryString"].as_str().unwrap();
        let token = request["ClientRequestToken"].as_str().unwrap();
        assert!((32..=128).contains(&token.len()));
        let mut tokens = athena.tokens.lock().unwrap();
        let id = *tokens.entry(token.into()).or_insert_with(|| {
            started.push(sql.into());
            started.len() - 1
        });
        return (200, json!({ "QueryExecutionId": id.to_string() }));
    }
    if action == "GetWorkGroup" {
        let own = json!({ "ResultConfiguration": { "OutputLocation": "s3://results/" } });
        let settings = athena.workgroup.lock().unwrap().clone().unwrap_or(own);
        let named = json!({ "Name": request["WorkGroup"], "Configuration": settings });
        return (200, json!({ "WorkGroup": named }));
    }
    if action == "ListDatabases" {
        return (200, json!({ "DatabaseList": [{ "Name": "db" }] }));
    }
    let unknown = |id: &Value| {
        let why = format!("QueryExecution {id} was not found");
        json!({ "__type": "InvalidRequestException", "Message": why })
    };
    if action == "BatchGetQueryExecution" {
        drop(started);
        let ids = request["QueryExecutionIds"].as_array().unwrap();
        let (mut known, mut unknown) = (Vec::new(), Vec::new());
        for id in ids {
            let id = json!({ "QueryExecutionId": id });
            match answer(athena, "GetQueryExecution", &id) {
                (200, mut said) => known.push(said["QueryExecution"].take()),
                _ => unknown.push(id),
            }
        }
        let said = json!({ "QueryExecutions": known, "UnprocessedQueryExecutionIds": unknown });
        return (200, said);
    }
    let id = &request["QueryExecutionId"];
    let Some(id) = id
        .as_str()
        .and_then(|id| id.parse().ok())
        .filter(|id: &usize| *id < started.len())
    else {
        return (400, unknown(id));
    };
    if action == "StopQueryExecution" {
        athena.stopped.lock().unwrap().push(id.to_string());
        return (200, json!({}));
    }
    let answers = athena.answers.lock().unwrap();
    let said = answers.get(&started[id]);
    let answer = match (action, said) {
        ("GetQueryExecution", said) => {
            let status = match said {
                _ if took(&athena.running) => json!({ "State": "RUNNING" }),
                Some(Says::Rows(..)) => json!({ "State": "SUCCEEDED" }),
                Some(Says::Fails(why)) => json!({ "State": "FAILED", "StateChangeReason": why }),
                None => json!({ "State": "FAILED", "StateChangeReason": "SYNTAX_ERROR" }),
            };
            json!({ "QueryExecution": {
                "QueryExecutionId": id.to_string(),
                "StatementType": "DML",
                "Status": status,
                "Statistics": { "DataScannedInBytes": 1000 },
            } })
        }
        ("GetQueryRuntimeStatistics", _) => {
            json!({ "QueryRuntimeStatistics": { "Rows": { "OutputRows": 1 } } })
        }
        ("GetQueryResults", Some(Says::Rows(columns, rows))) => {
            let header = columns
                .iter()
                .map(|(name, _)| Some((*name).to_owned()))
                .collect();
            let from = request["NextToken"]
                .as_str()
                .map_or(0, |next| next.parse().unwrap());
            let most = request["MaxResults"].as_u64().unwrap_or(1000) as usize;
            assert!(most <= 1000);
            let page = std::iter::once(&header).chain(rows).skip(from).take(most);
            let cell = |cell: &Option<String>| match cell {
                Some(value) => json!({ "VarCharValue": value }),
                None => json!({}),
            };
            let page: Vec<Value> = page
                .map(|row: &Vec<_>| json!({ "Data": row.iter().map(cell).collect::<Vec<_>>() }))
                .collect();
            let info: Vec<Value> = (columns.iter())
                .map(|(name, column_type)| json!({ "Name": name, "Type": column_type }))
                .collect();
            let mut answer = json!({ "ResultSet": {
                "ResultSetMetadata": { "ColumnInfo": info }, "Rows": page,
            } });
            if from + most < rows.len() + 1 {
                answer["NextToken"] = json!((from + most).to_string());
            }
            answer
        }
        ("GetQueryResults", _) => {
            let why = "Query did not finish successfully. Final query state: FAILED";
            let why = json!({ "__type": "InvalidRequestException", "Message": why });
            return (400, why);
        }
        _ => panic!("{action} of {:?}", started[id]),
    };
    (200, answer)
}
