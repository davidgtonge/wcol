//! The APIs of AWS that take JSON, as Athena's and Glue's do.

use std::thread;
use std::time::Duration;

use serde_json::{json, Value};
use ureq::{Agent, AgentBuilder};
use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_remote::client::host;
use wcol_remote::s3::Config;
use wcol_remote::stop::Until;

const TIMEOUT: Duration = Duration::from_secs(15);
const ATTEMPTS: u32 = 4;
/// Connections kept open between requests, for those that come at once.
const IDLE: usize = 16;
/// Before the second attempt, and twice as long before each after it.
const RETRY: Duration = Duration::from_millis(100);

/// One service's.
pub struct Api {
    agent: Agent,
    config: Config,
    url: Url,
    /// What its operations' names start with.
    target: &'static str,
}

impl Api {
    pub fn athena(config: Config) -> WcolResult<Self> {
        Self::new(config, "AmazonAthena")
    }

    pub fn glue(config: Config) -> WcolResult<Self> {
        Self::new(config, "AWSGlue")
    }

    fn new(config: Config, target: &'static str) -> WcolResult<Self> {
        let url = Url::parse(&config.endpoint).map_err(|err| {
            let why = format!("the endpoint {} is not a URL: {err}", config.endpoint);
            WcolError::new(ErrorClass::BadInput, why)
        })?;
        let agent = AgentBuilder::new()
            .timeout(TIMEOUT)
            .redirects(0)
            .max_idle_connections_per_host(IDLE)
            .build();
        Ok(Self {
            agent,
            config,
            url,
            target,
        })
    }

    /// `action`'s answer to `request`, asked again `until` then where Athena is busy or
    /// not heard.
    pub fn ask(&self, action: &str, request: &Value, until: &Until) -> WcolResult<Value> {
        let (status, answer) = self.repeated(action, request, until)?;
        if status == 200 {
            return Ok(answer);
        }
        let class = match is_passing(status, &answer) {
            true => ErrorClass::Retryable,
            false => ErrorClass::BadInput,
        };
        let kind = answer["__type"].as_str().unwrap_or_default();
        let why = message(&answer).unwrap_or_default();
        Err(WcolError::new(
            class,
            format!("{action}: {status} {kind}: {why}"),
        ))
    }

    /// `action`'s answer to `request`, and its status, asked again as [`Self::ask`] does. One that
    /// starts something needs a token, by which it starts no more than one.
    pub fn repeated(
        &self,
        action: &str,
        request: &Value,
        until: &Until,
    ) -> WcolResult<(u16, Value)> {
        let mut pause = RETRY;
        for _ in 1..ATTEMPTS {
            match self.send(action, request) {
                Ok((status, answer)) if until.is_over() || !is_passing(status, &answer) => {
                    return Ok((status, answer))
                }
                Err(why) if why.class() != ErrorClass::Retryable || until.is_over() => {
                    return Err(why)
                }
                _ => {}
            }
            thread::sleep(pause);
            pause *= 2;
        }
        self.send(action, request)
    }

    /// `action`'s answer to a client's own `request`, and its status, an error's too. It is asked
    /// once, as a client asks again itself.
    pub fn forward(&self, action: &str, request: &Value) -> (u16, Value) {
        self.send(action, request)
            .unwrap_or_else(|why| unheard(&why))
    }

    fn send(&self, action: &str, request: &Value) -> WcolResult<(u16, Value)> {
        let failed =
            |why: String| WcolError::new(ErrorClass::Retryable, format!("{action}: {why}"));
        let request = request.to_string();
        let headers = vec![
            ("content-type", "application/x-amz-json-1.1".to_owned()),
            ("host", host(&self.url)),
            ("x-amz-target", format!("{}.{action}", self.target)),
        ];
        let headers = (self.config).signed("POST", self.url.path(), request.as_bytes(), headers)?;
        let sent = (headers.iter())
            .fold(
                self.agent.request_url("POST", &self.url),
                |sent, (name, value)| sent.set(name, value),
            )
            .send_string(&request);
        let (status, response) = match sent {
            Ok(response) => (response.status(), response),
            Err(ureq::Error::Status(status, response)) => (status, response),
            Err(ureq::Error::Transport(why)) => return Err(failed(why.kind().to_string())),
        };
        match serde_json::from_reader(response.into_reader()) {
            Ok(answer) => Ok((status, answer)),
            Err(_) if status != 200 => Ok((status, Value::Null)),
            Err(why) => Err(failed(why.to_string())),
        }
    }
}

/// What a client is told of an answer that did not come, for `why`.
pub fn unheard(why: &WcolError) -> (u16, Value) {
    let why = json!({ "__type": "InternalServerException", "Message": why.as_str() });
    (500, why)
}

/// What `answer`, a refusal, says for people.
pub fn message(answer: &Value) -> Option<&str> {
    (["Message", "message"].iter()).find_map(|key| answer[key].as_str())
}

/// Whether the same request may succeed later, where the answer was this.
fn is_passing(status: u16, answer: &Value) -> bool {
    let kind = answer["__type"].as_str().unwrap_or_default();
    // `namespace#TooManyRequestsException`, of status 400 as a wrong query's is.
    status >= 500
        || kind.ends_with("TooManyRequestsException")
        || kind.ends_with("ThrottlingException")
}
