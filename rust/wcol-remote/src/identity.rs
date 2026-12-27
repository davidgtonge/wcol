//! Who asks AWS: an access key, or a role, whose keys last some hours and are asked for again
//! before they end.

use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use ureq::http::Request;
use ureq::Agent;
use url::{Host, Url};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::tls;
use crate::s3::encoded;
use crate::sign::{seconds_at, Credentials};

/// How long before a role's keys end new ones are asked for. A machine has them this early.
const EARLY: Duration = Duration::from_secs(5 * 60);
/// The least between two times that keys are asked for.
const PAUSE: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_secs(5);
const ATTEMPTS: u32 = 3;
/// Before the second attempt, and twice as long before the third.
const RETRY: Duration = Duration::from_millis(200);
/// For how long a token of a machine's metadata service is asked for: it is used at once.
const TOKEN_SECONDS: &str = "60";

/// Who asks. A copy is the same one: they share a role's keys.
#[derive(Clone)]
pub struct Identity(Who);

#[derive(Clone)]
enum Who {
    Key(Arc<Credentials>),
    Role(Arc<Held>),
}

/// How a role's keys are asked for.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
pub(crate) enum Role {
    /// Of a container on ECS or EKS, from a server beside it.
    Container { url: String, token: Option<Token> },
    /// That STS gives to who has the token in a file, as on EKS.
    WebIdentity {
        sts: String,
        role: String,
        session: String,
        token: PathBuf,
    },
    /// Of the EC2 machine this runs on, from its metadata service.
    Machine { endpoint: String },
}

/// What a container's server is shown.
#[cfg_attr(test, derive(Clone, Debug, PartialEq, Eq))]
pub(crate) enum Token {
    Text(String),
    /// Read each time, as it is replaced.
    File(PathBuf),
}

/// A role, and its keys.
struct Held {
    role: Role,
    state: Mutex<State>,
    /// Held while they are asked for.
    asking: Mutex<()>,
}

#[derive(Default)]
struct State {
    keys: Option<Keys>,
    /// When they were last asked for, and why that failed, if it did.
    asked: Option<(SystemTime, Option<WcolError>)>,
}

struct Keys {
    credentials: Arc<Credentials>,
    end: SystemTime,
}

/// What to do for keys.
enum Next {
    Use(Arc<Credentials>),
    /// They were asked for just now, for nothing.
    Fail(WcolError),
    Ask,
}

impl From<Credentials> for Identity {
    fn from(key: Credentials) -> Self {
        Self(Who::Key(Arc::new(key)))
    }
}

impl From<Role> for Identity {
    fn from(role: Role) -> Self {
        Self(Who::Role(Arc::new(Held {
            role,
            state: Mutex::default(),
            asking: Mutex::default(),
        })))
    }
}

impl Identity {
    /// The keys to sign with now. A role's are asked for if there are none or they soon end; while
    /// one thread does so, the others use those there are.
    pub fn credentials(&self) -> WcolResult<Arc<Credentials>> {
        match &self.0 {
            Who::Key(key) => Ok(Arc::clone(key)),
            Who::Role(held) => held.credentials(),
        }
    }

    #[cfg(test)]
    pub(crate) fn role(&self) -> Option<&Role> {
        match &self.0 {
            Who::Key(_) => None,
            Who::Role(held) => Some(&held.role),
        }
    }
}

impl Held {
    fn credentials(&self) -> WcolResult<Arc<Credentials>> {
        match self.state().next(SystemTime::now()) {
            Next::Use(keys) => return Ok(keys),
            Next::Fail(why) => return Err(why),
            Next::Ask => {}
        }
        let _asking = match self.asking.try_lock() {
            Ok(asking) => asking,
            Err(TryLockError::Poisoned(asking)) => asking.into_inner(),
            Err(TryLockError::WouldBlock) => {
                if let Some(keys) = self.state().valid(SystemTime::now()) {
                    return Ok(keys);
                }
                self.asking.lock().unwrap_or_else(PoisonError::into_inner)
            }
        };
        // Another may have asked meanwhile.
        match self.state().next(SystemTime::now()) {
            Next::Use(keys) => return Ok(keys),
            Next::Fail(why) => return Err(why),
            Next::Ask => {}
        }
        let got = self.role.ask();
        let now = SystemTime::now();
        let mut state = self.state();
        match got {
            Ok(keys) => {
                state.asked = Some((now, None));
                state.keys = Some(keys);
            }
            Err(why) => state.asked = Some((now, Some(why))),
        }
        match state.next(now) {
            Next::Use(keys) => Ok(keys),
            Next::Fail(why) => Err(why),
            Next::Ask => Err(retryable("the role's keys had ended when they came")),
        }
    }

    /// The state, which every holder leaves whole.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn valid(&self, now: SystemTime) -> Option<Arc<Credentials>> {
        let keys = self.keys.as_ref().filter(|keys| keys.end > now)?;
        Some(Arc::clone(&keys.credentials))
    }

    fn next(&self, now: SystemTime) -> Next {
        let recent = (self.asked.as_ref()).filter(|(asked, _)| now < *asked + PAUSE);
        if let Some(keys) = self.valid(now) {
            // Those that are as good as ended are used until there are others.
            if recent.is_some() || self.valid(now + EARLY).is_some() {
                return Next::Use(keys);
            }
        }
        match recent {
            Some((_, Some(why))) => Next::Fail(why.clone()),
            _ => Next::Ask,
        }
    }
}

impl Role {
    fn ask(&self) -> WcolResult<Keys> {
        let mut pause = RETRY;
        for _ in 1..ATTEMPTS {
            match self.attempt() {
                Err(why) if why.class() == ErrorClass::Retryable => {}
                asked => return asked,
            }
            thread::sleep(pause);
            pause *= 2;
        }
        self.attempt()
    }

    fn attempt(&self) -> WcolResult<Keys> {
        match self {
            Self::Container { url, token } => {
                let whose = "the container's role";
                let token = match token {
                    None => None,
                    Some(Token::Text(token)) => Some(token.clone()),
                    Some(Token::File(path)) => Some(read(path, whose)?),
                };
                let header = token.as_deref().map(|token| ("authorization", token));
                json_keys(&said(whose, "GET", url, header, "")?, whose)
            }
            Self::WebIdentity {
                sts,
                role,
                session,
                token,
            } => {
                let whose = "the role AWS_ROLE_ARN names";
                let body = format!(
                    "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}\
                     &RoleSessionName={}&WebIdentityToken={}",
                    encoded(role),
                    encoded(session),
                    encoded(&read(token, whose)?),
                );
                let form = ("content-type", "application/x-www-form-urlencoded");
                xml_keys(&said(whose, "POST", sts, Some(form), &body)?, whose)
            }
            Self::Machine { endpoint } => {
                let whose = "the machine's role";
                let at = |path: &str| format!("{}/latest/{path}", endpoint.trim_end_matches('/'));
                let seconds = ("x-aws-ec2-metadata-token-ttl-seconds", TOKEN_SECONDS);
                let token = said(whose, "PUT", &at("api/token"), Some(seconds), "")?;
                let token = Some(("x-aws-ec2-metadata-token", token.trim()));
                let roles = "meta-data/iam/security-credentials/";
                let role = said(whose, "GET", &at(roles), token, "")?;
                let role = encoded(role.lines().next().unwrap_or_default().trim());
                let keys = said(whose, "GET", &at(&format!("{roles}{role}")), token, "")?;
                json_keys(&keys, whose)
            }
        }
    }
}

/// Whether a container's keys may be asked for at `url`: over plain HTTP only of this machine, or
/// of the addresses that ECS and EKS have for it, as a token may go with it.
pub(crate) fn is_beside(url: &str) -> bool {
    let Ok(url) = Url::parse(url) else {
        return false;
    };
    match (url.scheme(), url.host()) {
        ("https", Some(_)) => true,
        ("http", Some(Host::Domain(name))) => name == "localhost",
        ("http", Some(Host::Ipv4(ip))) => {
            ip.is_loopback() || [[169, 254, 170, 2], [169, 254, 170, 23]].contains(&ip.octets())
        }
        ("http", Some(Host::Ipv6(ip))) => {
            ip.is_loopback() || ip.segments() == [0xfd00, 0xec2, 0, 0, 0, 0, 0, 0x23]
        }
        _ => false,
    }
}

fn read(path: &PathBuf, whose: &str) -> WcolResult<String> {
    let text = fs::read_to_string(path).map_err(|err| {
        let why = format!("{whose}: its token's file {}: {err}", path.display());
        WcolError::new(ErrorClass::Refused, why)
    })?;
    Ok(text.trim().to_owned())
}

/// What the server at `url` says. An error tells nothing that was sent.
fn said(
    whose: &str,
    method: &str,
    url: &str,
    header: Option<(&str, &str)>,
    body: &str,
) -> WcolResult<String> {
    let failed = |class, why: String| WcolError::new(class, format!("the keys of {whose}: {why}"));
    let mut request = Request::builder().method(method).uri(url);
    if let Some((name, value)) = header {
        request = request.header(name, value);
    }
    let request = (request.body(body))
        .map_err(|_| failed(ErrorClass::BadInput, "they cannot be asked for".into()))?;
    let config = Agent::config_builder()
        .user_agent("wcol")
        .tls_config(tls())
        .proxy(None)
        .timeout_global(Some(TIMEOUT))
        .http_status_as_error(false)
        // One would take a token elsewhere.
        .max_redirects(0)
        .max_redirects_will_error(false)
        .allow_non_standard_methods(true);
    let mut response = (Agent::from(config.build()).run(request)).map_err(|err| {
        let hint = match url.ends_with("/latest/api/token") {
            true => ". For a container on EC2, the machine's metadata hop limit must be 2",
            false => "",
        };
        failed(ErrorClass::Retryable, format!("no answer: {err}{hint}"))
    })?;
    let status = response.status().as_u16();
    let text = (response.body_mut().read_to_string())
        .map_err(|err| failed(ErrorClass::Retryable, err.to_string()))?;
    if status == 200 {
        return Ok(text);
    }
    let class = match status >= 500 || status == 429 {
        true => ErrorClass::Retryable,
        false => ErrorClass::Refused,
    };
    let code = between(&text, "Code").unwrap_or_default();
    Err(failed(class, format!("its server said {status} {code}")))
}

fn json_keys(text: &str, whose: &str) -> WcolResult<Keys> {
    let given: Value = serde_json::from_str(text).unwrap_or_default();
    keys(|name| given[name].as_str().map(str::to_owned), whose)
}

/// STS's, which calls a token by another name than the others do.
fn xml_keys(text: &str, whose: &str) -> WcolResult<Keys> {
    let given = |name: &str| {
        let name = if name == "Token" {
            "SessionToken"
        } else {
            name
        };
        between(text, name).map(str::to_owned)
    };
    keys(given, whose)
}

/// The text of the first element `name` of `xml`. A key's has nothing that is escaped.
fn between<'t>(xml: &'t str, name: &str) -> Option<&'t str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    Some(rest.split_once(&format!("</{name}>"))?.0)
}

fn keys(given: impl Fn(&str) -> Option<String>, whose: &str) -> WcolResult<Keys> {
    let field = |name: &str| {
        given(name).ok_or_else(|| retryable(&format!("the keys of {whose} came without {name}")))
    };
    let end = field("Expiration")?;
    let end = seconds_at(&end)
        .ok_or_else(|| retryable(&format!("the keys of {whose} end at no time: {end}")))?;
    let (id, secret) = (field("AccessKeyId")?, field("SecretAccessKey")?);
    Ok(Keys {
        credentials: Arc::new(Credentials::checked(id, secret, Some(field("Token")?))?),
        end: UNIX_EPOCH + Duration::from_secs(end),
    })
}

fn retryable(why: &str) -> WcolError {
    WcolError::new(ErrorClass::Retryable, why.to_owned())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use super::{is_beside, retryable, Keys, Next, State, EARLY, PAUSE};
    use crate::sign::Credentials;

    fn state(left: Option<Duration>, asked: Option<Duration>, failed: bool) -> (State, SystemTime) {
        let now = SystemTime::now();
        let credentials = Credentials::checked("ID".into(), "SECRET".into(), None).unwrap();
        let state = State {
            keys: left.map(|left| Keys {
                credentials: Arc::new(credentials),
                end: now + left,
            }),
            asked: asked.map(|ago| (now - ago, failed.then(|| retryable("no answer")))),
        };
        (state, now)
    }

    #[test]
    fn keys_are_asked_for_before_they_end_and_not_all_the_time() {
        let hour = Duration::from_secs(3600);
        let second = Duration::from_secs(1);
        let cases = [
            (None, None, false, "ask"),
            (None, Some(second), true, "fail"),
            (None, Some(PAUSE), true, "ask"),
            (Some(hour), Some(hour), false, "use"),
            (Some(EARLY), Some(hour), false, "ask"),
            // They work still, whatever became of asking for others.
            (Some(EARLY), Some(second), true, "use"),
            (Some(EARLY), Some(second), false, "use"),
            (Some(EARLY), Some(PAUSE), true, "ask"),
            (Some(Duration::ZERO), Some(hour), false, "ask"),
            (Some(Duration::ZERO), Some(second), true, "fail"),
        ];
        for (left, asked, failed, expected) in cases {
            let (state, now) = state(left, asked, failed);
            let next = match state.next(now) {
                Next::Use(_) => "use",
                Next::Fail(_) => "fail",
                Next::Ask => "ask",
            };
            assert_eq!(next, expected, "{left:?} left, asked {asked:?} ago");
        }
    }

    #[test]
    fn a_token_goes_only_to_this_machine_or_over_tls() {
        for url in [
            "http://169.254.170.2/v2/credentials/x",
            "http://169.254.170.23/v1/credentials",
            "http://[fd00:ec2::23]/v1/credentials",
            "http://127.0.0.1:80/x",
            "http://localhost/x",
            "https://keys.test/x",
        ] {
            assert!(is_beside(url), "{url}");
        }
        for url in [
            "http://keys.test/x",
            "http://169.254.169.254/x",
            "ftp://localhost/x",
            "x",
        ] {
            assert!(!is_beside(url), "{url}");
        }
    }
}
