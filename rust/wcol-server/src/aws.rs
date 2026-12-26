//! The APIs of AWS that take JSON, as Athena's and Glue's do.

use std::thread;
use std::time::Duration;

use serde_json::{json, Value};
use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_remote::client::host;
use wcol_remote::s3::Config;
use wcol_remote::service::Services;

const TIMEOUT: Duration = Duration::from_secs(15);
const ATTEMPTS: u32 = 4;
/// Connections kept open between requests, for those that come at once.
const IDLE: usize = 16;
/// Before the second attempt, and twice as long before each after it.
const RETRY: Duration = Duration::from_millis(100);

/// One service's.
pub struct Api {
    services: Services,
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
        Ok(Self {
            services: Services::new(TIMEOUT, IDLE),
            config,
            url,
            target,
        })
    }

    /// `action`'s answer to `request`, asked again where Athena is busy or not heard.
    pub fn ask(&self, action: &str, request: &Value) -> WcolResult<Value> {
        let mut pause = RETRY;
        for _ in 1..ATTEMPTS {
            match self.attempt(action, request) {
                Err(why) if why.class() == ErrorClass::Retryable => {}
                answered => return answered,
            }
            thread::sleep(pause);
            pause *= 2;
        }
        self.attempt(action, request)
    }

    /// `action`'s answer to a client's own `request`, and its status, an error's too. It is asked
    /// once, as a client asks again itself.
    pub fn forward(&self, action: &str, request: &Value) -> (u16, Value) {
        self.send(action, request).unwrap_or_else(|why| {
            let why = json!({ "__type": "InternalServerException", "Message": why.as_str() });
            (500, why)
        })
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
        let headers: Vec<_> = (headers.iter())
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let answer = (self.services).ask("POST", self.url.as_str(), &headers, &request);
        let (status, text) = answer.map_err(failed)?;
        match serde_json::from_str(&text) {
            Ok(answer) => Ok((status, answer)),
            Err(_) if status != 200 => Ok((status, Value::Null)),
            Err(why) => Err(failed(why.to_string())),
        }
    }

    fn attempt(&self, action: &str, request: &Value) -> WcolResult<Value> {
        let failed = |class, why: String| WcolError::new(class, format!("{action}: {why}"));
        let (status, answer) = self.send(action, request)?;
        if status == 200 {
            return Ok(answer);
        }
        let kind = answer["__type"].as_str().unwrap_or_default();
        // `namespace#TooManyRequestsException`, of status 400 as a wrong query's is.
        let busy =
            kind.ends_with("TooManyRequestsException") || kind.ends_with("ThrottlingException");
        let class = match status >= 500 || busy {
            true => ErrorClass::Retryable,
            false => ErrorClass::BadInput,
        };
        let message = ["Message", "message"]
            .iter()
            .find_map(|key| answer[key].as_str());
        Err(failed(
            class,
            format!("{status} {kind}: {}", message.unwrap_or_default()),
        ))
    }
}
