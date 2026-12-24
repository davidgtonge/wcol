//! An Athena in this process, whose answers are given beforehand. It checks what Athena would of
//! each request but its signature, and runs no SQL.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use serde_json::{json, Value};

pub enum Says {
    /// Its columns' names and types, and its rows' cells.
    Rows(Vec<(&'static str, &'static str)>, Vec<Vec<Option<String>>>),
    Fails(&'static str),
}

#[derive(Default)]
pub struct Athena {
    pub answers: Mutex<BTreeMap<String, Says>>,
    /// The queries started, whose numbers name them.
    pub started: Mutex<Vec<String>>,
    /// Which query each token started.
    tokens: Mutex<BTreeMap<String, usize>>,
    /// Requests yet to be told to come back.
    pub busy: Mutex<u32>,
    /// Queries started whose client is not told so.
    pub lost: Mutex<u32>,
    /// Times yet to say of any query that it runs.
    pub running: Mutex<u32>,
}

/// Whether one was left of `count`, which it takes.
fn took(count: &Mutex<u32>) -> bool {
    let mut count = count.lock().unwrap();
    let left = *count > 0;
    *count -= u32::from(left);
    left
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
        let (mut action, mut length) = (String::new(), 0);
        let mut line = String::new();
        if from.read_line(&mut line)? == 0 {
            return Ok(());
        }
        loop {
            line.clear();
            from.read_line(&mut line)?;
            let Some((name, value)) = line.trim_end().split_once(": ") else {
                break;
            };
            match name.to_ascii_lowercase().as_str() {
                "x-amz-target" => action = value.replace("AmazonAthena.", ""),
                "content-type" => assert_eq!(value, "application/x-amz-json-1.1"),
                "content-length" => length = value.parse().unwrap(),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        from.read_exact(&mut body)?;
        let (status, answer) = match took(&athena.busy) {
            true => (
                400,
                json!({ "__type": "com.amazonaws.athena#TooManyRequestsException" }),
            ),
            false => answer(athena, &action, &serde_json::from_slice(&body).unwrap()),
        };
        if action == "StartQueryExecution" && status == 200 && took(&athena.lost) {
            return Ok(());
        }
        let answer = answer.to_string();
        let length = answer.len();
        write!(
            to,
            "HTTP/1.1 {status} -\r\ncontent-length: {length}\r\n\r\n{answer}"
        )?;
    }
}

fn answer(athena: &Athena, action: &str, request: &Value) -> (u16, Value) {
    let mut started = athena.started.lock().unwrap();
    if action == "StartQueryExecution" {
        assert_eq!(request["QueryExecutionContext"]["Database"], "db");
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
    let id: usize = request["QueryExecutionId"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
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
                "StatementType": "DML",
                "Status": status,
                "Statistics": { "DataScannedInBytes": 1000 },
            } })
        }
        ("GetQueryResults", Some(Says::Rows(columns, rows))) => {
            let header = columns
                .iter()
                .map(|(name, _)| Some((*name).to_owned()))
                .collect();
            let from = request["NextToken"]
                .as_str()
                .map_or(0, |next| next.parse().unwrap());
            let most = request["MaxResults"].as_u64().unwrap() as usize;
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
        _ => panic!("{action} of {:?}", started[id]),
    };
    (200, answer)
}
