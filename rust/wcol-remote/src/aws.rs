//! The APIs of AWS that take JSON, as Athena's and Glue's do.

use std::time::Duration;

use serde_json::Value;
use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;

use crate::client::{host, is_passing};
use crate::config::Config;
use crate::service::{Attempts, Services};

const TIMEOUT: Duration = Duration::from_secs(15);
const ATTEMPTS: Attempts = Attempts {
    most: 4,
    pause: Duration::from_millis(100),
};
/// Connections kept open between requests, for those that come at once.
const IDLE: usize = 16;

/// One service's.
pub struct Api {
    services: Services,
    config: Config,
    url: Url,
    /// What its operations' names start with.
    target: &'static str,
}

impl Api {
    /// The service of `config`, whose operations' names start with `target`.
    pub fn new(config: Config, target: &'static str) -> WcolResult<Self> {
        let url = Url::parse(&config.endpoint).map_err(|err| {
            let why = format!("the endpoint {} is not a URL: {err}", config.endpoint);
            WcolError::new(ErrorClass::BadInput, why)
        })?;
        Ok(Self {
            services: Services::new(TIMEOUT, IDLE),
            config,
            url,
            target,
        })
    }

    /// `action`'s answer to `request`, asked again `until` then where the service is busy or
    /// not heard.
    pub fn ask(&self, action: &str, request: &Value, until: &Until) -> WcolResult<Value> {
        let (status, answer) = self.repeated(action, request, until)?;
        if status == 200 {
            return Ok(answer);
        }
        let class = match may_pass(status, &answer) {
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
        let may_pass = |given: &WcolResult<(u16, Value)>| match given {
            Ok((status, answer)) => may_pass(*status, answer),
            Err(why) => why.class() == ErrorClass::Retryable,
        };
        ATTEMPTS.of(until, || self.send(action, request, until), may_pass)
    }

    /// `action`'s answer to `request`, and its status, an error's too. It is asked once, and waited
    /// for `until` then.
    pub fn send(&self, action: &str, request: &Value, until: &Until) -> WcolResult<(u16, Value)> {
        let request = request.to_string();
        let headers = vec![
            ("content-type", "application/x-amz-json-1.1".to_owned()),
            ("host", host(&self.url)),
            ("x-amz-target", format!("{}.{action}", self.target)),
        ];
        let headers = (self.config).signed("POST", self.url.path(), request.as_bytes(), headers)?;
        let headers: Vec<_> = (headers.iter())
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let answer = (self.services).ask("POST", self.url.as_str(), &headers, &request, until);
        let (status, text) = answer.map_err(|why| why.context(action))?;
        match serde_json::from_str(&text) {
            Ok(answer) => Ok((status, answer)),
            Err(_) if status != 200 => Ok((status, Value::Null)),
            Err(why) => {
                let why = WcolError::new(ErrorClass::Retryable, why.to_string());
                Err(why.context(action))
            }
        }
    }
}

/// What `answer`, a refusal, says for people.
pub fn message(answer: &Value) -> Option<&str> {
    (["Message", "message"].iter()).find_map(|key| answer[key].as_str())
}

/// Whether the same request may succeed later, where the answer was this.
fn may_pass(status: u16, answer: &Value) -> bool {
    let kind = answer["__type"].as_str().unwrap_or_default();
    // `namespace#TooManyRequestsException`, of status 400 as a wrong query's is.
    is_passing(status)
        || kind.ends_with("TooManyRequestsException")
        || kind.ends_with("ThrottlingException")
}
