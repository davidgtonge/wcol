//! Small questions to a service, as a catalog or a role's keys: each answer whole, within one time
//! limit. What a failure means is for who asks.

use std::time::Duration;

use ureq::http::Request;
use ureq::Agent;

use crate::client::tls;

/// The most bytes of an answer: a catalog's holds all of a table's metadata.
const ANSWER_BYTES: u64 = 64 << 20;

/// A client of services, which keeps connections open between requests.
pub struct Services(Agent);

impl Services {
    /// Each request ends within `timeout`; `idle` connections stay open to each.
    pub fn new(timeout: Duration, idle: usize) -> Self {
        let config = Agent::config_builder()
            .user_agent("wcol")
            .tls_config(tls())
            .proxy(None)
            .max_idle_connections(idle)
            .max_idle_connections_per_host(idle)
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            // One would take a token elsewhere.
            .max_redirects(0)
            .max_redirects_will_error(false)
            .allow_non_standard_methods(true);
        Self(Agent::from(config.build()))
    }

    /// The status and the text of an answer, or why there is none, which tells nothing that was
    /// sent.
    pub fn ask(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Result<(u16, String), String> {
        let request = Request::builder().method(method).uri(url);
        let request = (headers.iter()).fold(request, |request, &(name, value)| {
            request.header(name, value)
        });
        let request = (request.body(body)).map_err(|_| "it cannot be asked for".to_owned())?;
        let unheard = |err: ureq::Error| format!("no answer: {err}");
        let mut response = self.0.run(request).map_err(unheard)?;
        let answer = response.body_mut().with_config().limit(ANSWER_BYTES);
        let text = answer.read_to_string().map_err(unheard)?;
        Ok((response.status().as_u16(), text))
    }
}
