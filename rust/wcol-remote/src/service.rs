//! Small questions to a service, as a catalog or a role's keys: each answer whole, within one time
//! limit, and waited for no longer than it is wanted.

use std::iter;
use std::thread;
use std::time::Duration;

use ureq::http::Request;
use ureq::unversioned::resolver::DefaultResolver;
use ureq::unversioned::transport::{Connector, DefaultConnector};
use ureq::Agent;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;

use crate::answer::insecure;
use crate::client::tls;
use crate::ticks::{wanted, Ticks};

/// The most bytes of an answer: a catalog's holds all of a table's metadata.
const ANSWER_BYTES: u64 = 64 << 20;

/// A client of services, which keeps connections open between requests.
pub struct Services(Agent);

/// How often a question is asked whose answer may be another the next time.
pub(crate) struct Attempts {
    pub most: usize,
    /// Before the second, and twice as long before each after it.
    pub pause: Duration,
}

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
        let connector = DefaultConnector::default().chain(Ticks(timeout));
        let resolver = DefaultResolver::default();
        Self(Agent::with_parts(config.build(), connector, resolver))
    }

    /// The status and the text of an answer, or why there is none, which tells nothing that was
    /// sent. One that is too large would be so again, and is refused.
    ///
    /// It is waited for `until` then. Only a connection that is being opened is not given up: that
    /// may take the whole `timeout`, 15 s for a catalog, where a [`Client`](crate::client::Client)
    /// has 5 s for it.
    pub fn ask(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: &str,
        until: &Until,
    ) -> WcolResult<(u16, String)> {
        let request = Request::builder().method(method).uri(url);
        let request = (headers.iter()).fold(request, |request, &(name, value)| {
            request.header(name, value)
        });
        let request = (request.body(body))
            .map_err(|_| WcolError::new(ErrorClass::BadInput, "it cannot be asked for"))?;
        let unheard =
            |err: &ureq::Error| WcolError::new(ErrorClass::Retryable, format!("no answer: {err}"));
        wanted(until, || {
            let mut response = (self.0.run(request))
                .map_err(|err| insecure(&err).unwrap_or_else(|| unheard(&err)))?;
            let answer = response.body_mut().with_config().limit(ANSWER_BYTES);
            let text = answer.read_to_string().map_err(|err| match err {
                ureq::Error::BodyExceedsLimit(_) => {
                    let why = format!("its answer is over the limit of {} MiB", ANSWER_BYTES >> 20);
                    WcolError::new(ErrorClass::Refused, why)
                }
                err => unheard(&err),
            })?;
            Ok((response.status().as_u16(), text))
        })
    }
}

impl Attempts {
    /// What `ask` gives, asked again while that `may_pass`, but not once `until` is over.
    pub fn of<T>(&self, until: &Until, ask: impl Fn() -> T, may_pass: impl Fn(&T) -> bool) -> T {
        let mut given = ask();
        let pauses = iter::successors(Some(self.pause), |pause| Some(*pause * 2));
        for pause in pauses.take(self.most - 1) {
            if until.is_over() || !may_pass(&given) {
                break;
            }
            thread::sleep(pause);
            if until.is_over() {
                break;
            }
            given = ask();
        }
        given
    }
}
