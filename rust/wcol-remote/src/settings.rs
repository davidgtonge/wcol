//! Where AWS is for a process and who asks, found as the AWS tools find them: the environment, then
//! the profile of the shared credentials and config files.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::has_user;
use crate::config::{Config, Credentials};
use crate::identity::{is_beside, Identity, Role, Token};

/// What a profile without keys may have instead, none of which is used: each asks another server
/// or program for keys.
const OTHER_SOURCES: [&str; 8] = [
    "credential_process",
    "credential_source",
    "login_session",
    "role_arn",
    "source_profile",
    "sso_account_id",
    "sso_session",
    "web_identity_token_file",
];

impl Config {
    /// This process's S3: `AWS_ACCESS_KEY_ID` and the variables beside it, or those of a role for
    /// a container, or the profile that `AWS_PROFILE` names, or `default`, in the shared files. No
    /// credentials at all is no error, as a public bucket needs none.
    pub fn of_process() -> WcolResult<Self> {
        let found = Found::of_process()?;
        found.config("s3", found.identity.clone())
    }

    /// Each of `services` for this process, all asked as one: found as [`Config::of_process`]
    /// finds S3's, or else as the role of the machine this runs on.
    pub fn of_services<const N: usize>(services: [&'static str; N]) -> WcolResult<[Self; N]> {
        let found = Found::of_process()?;
        let identity = match &found.identity {
            Some(identity) => identity.clone(),
            None => found.machine()?.into(),
        };
        let configs = services
            .iter()
            .map(|service| found.config(service, Some(identity.clone())))
            .collect::<WcolResult<Vec<_>>>()?;
        Ok(configs
            .try_into()
            .unwrap_or_else(|_| unreachable!("each service has its own")))
    }
}

type Profile = BTreeMap<String, String>;
type Variable<'a> = &'a dyn Fn(&str) -> Option<String>;

/// What the environment and the shared files give.
struct Found<'a> {
    variable: Variable<'a>,
    profile: Profile,
    region: String,
    identity: Option<Identity>,
}

/// An environment variable, unless it is empty: that is as one that is not set, as to the AWS
/// tools.
fn environment(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

impl Found<'static> {
    fn of_process() -> WcolResult<Self> {
        Self::of(&environment, &|path| std::fs::read_to_string(path))
    }
}

impl<'a> Found<'a> {
    /// What `variable`, by name, and the files that `read` reads give.
    fn of(variable: Variable<'a>, read: &dyn Fn(&Path) -> io::Result<String>) -> WcolResult<Self> {
        let profile = profile(variable, read)?;
        let region = ["AWS_REGION", "AWS_DEFAULT_REGION"].iter();
        let region = (region.copied().find_map(variable))
            .or_else(|| profile.get("region").cloned())
            .unwrap_or_else(|| "us-east-1".into());
        if !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err(bad("the AWS region is not a region's name"));
        }
        let mut found = Self {
            variable,
            profile,
            region,
            identity: None,
        };
        found.identity = found.identity()?;
        Ok(found)
    }

    fn config(&self, service: &'static str, identity: Option<Identity>) -> WcolResult<Config> {
        Ok(Config {
            endpoint: self.endpoint(service)?,
            service,
            region: self.region.clone(),
            identity,
        })
    }

    fn endpoint(&self, service: &str) -> WcolResult<String> {
        let own = format!("AWS_ENDPOINT_URL_{}", service.to_ascii_uppercase());
        let given = (self.variable)(&own)
            .or_else(|| (self.variable)("AWS_ENDPOINT_URL"))
            .or_else(|| self.profile.get("endpoint_url").cloned());
        match given {
            Some(endpoint) => checked_endpoint(endpoint),
            None => {
                let region = &self.region;
                let china = if region.starts_with("cn-") { ".cn" } else { "" };
                Ok(format!("https://{service}.{region}.amazonaws.com{china}"))
            }
        }
    }

    fn identity(&self) -> WcolResult<Option<Identity>> {
        let variable = self.variable;
        let keys = (
            variable("AWS_ACCESS_KEY_ID"),
            variable("AWS_SECRET_ACCESS_KEY"),
        );
        match keys {
            (Some(id), Some(secret)) => {
                let key = Credentials::checked(id, secret, variable("AWS_SESSION_TOKEN"))?;
                return Ok(Some(key.into()));
            }
            (None, None) => {}
            _ => {
                let why =
                    "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are set together or not at all";
                return Err(bad(why));
            }
        }
        if let Some(role) = self.web_identity()? {
            return Ok(Some(role.into()));
        }
        if let Some(key) = profile_credentials(&self.profile)? {
            return Ok(Some(key.into()));
        }
        Ok(self.container()?.map(Identity::from))
    }

    fn web_identity(&self) -> WcolResult<Option<Role>> {
        let variable = self.variable;
        let given = (
            variable("AWS_WEB_IDENTITY_TOKEN_FILE"),
            variable("AWS_ROLE_ARN"),
        );
        let (Some(token), Some(role)) = given else {
            return Ok(None);
        };
        Ok(Some(Role::WebIdentity {
            sts: self.endpoint("sts")?,
            role,
            session: variable("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "wcol".into()),
            token: token.into(),
        }))
    }

    fn container(&self) -> WcolResult<Option<Role>> {
        let variable = self.variable;
        let relative = variable("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
            .map(|path| format!("http://169.254.170.2{path}"));
        let Some(url) = relative.or_else(|| variable("AWS_CONTAINER_CREDENTIALS_FULL_URI")) else {
            return Ok(None);
        };
        if !is_beside(&url) {
            let why = "AWS_CONTAINER_CREDENTIALS_FULL_URI must be https:// or of this machine";
            return Err(bad(why));
        }
        let file = variable("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE");
        let token = file.map(|path| Token::File(path.into()));
        let text = || variable("AWS_CONTAINER_AUTHORIZATION_TOKEN").map(Token::Text);
        Ok(Some(Role::Container {
            url,
            token: token.or_else(text),
        }))
    }

    fn machine(&self) -> WcolResult<Role> {
        let off = (self.variable)("AWS_EC2_METADATA_DISABLED");
        if off.is_some_and(|off| off.eq_ignore_ascii_case("true")) {
            let why = "there are no AWS credentials: no access key, and no role for a container; \
                       and AWS_EC2_METADATA_DISABLED rules out a machine's";
            return Err(bad(why));
        }
        let endpoint = (self.variable)("AWS_EC2_METADATA_SERVICE_ENDPOINT");
        Ok(Role::Machine {
            endpoint: endpoint.unwrap_or_else(|| "http://169.254.169.254".into()),
        })
    }
}

/// The settings of the profile the process uses, those of the credentials file first.
fn profile(
    variable: Variable<'_>,
    read: &dyn Fn(&Path) -> io::Result<String>,
) -> WcolResult<Profile> {
    let home = variable("HOME").or_else(|| variable("USERPROFILE"));
    let text = |set: &str, name: &str| {
        let at_home = || Some(Path::new(home.as_ref()?).join(".aws").join(name));
        let path = variable(set).map(PathBuf::from).or_else(at_home);
        let Some(path) = path else {
            return Ok(String::new());
        };
        match read(&path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(String::new()),
            read => read.map_err(|err| bad(format!("{}: {err}", path.display()))),
        }
    };
    let asked = variable("AWS_PROFILE");
    let name = asked.as_deref().unwrap_or("default");
    let shared = section(&text("AWS_SHARED_CREDENTIALS_FILE", "credentials")?, name);
    let config = text("AWS_CONFIG_FILE", "config")?;
    let config = match name {
        "default" => section(&config, name),
        _ => section(&config, &format!("profile {name}")),
    };
    if asked.is_some() && shared.is_none() && config.is_none() {
        let why = "the shared credentials and config files have no profile";
        return Err(bad(format!("{why} {name}, which AWS_PROFILE names")));
    }
    let mut settings = config.unwrap_or_default();
    settings.extend(shared.unwrap_or_default());
    Ok(settings)
}

/// The settings under `[name]` in a shared file's `text`, if it has that section.
fn section(text: &str, name: &str) -> Option<Profile> {
    let mut found = None;
    let mut inside = false;
    // An indented line is of a setting that has settings of its own, none of them used.
    for line in text.lines().filter(|line| !line.starts_with([' ', '\t'])) {
        let line = line.trim_end();
        if let Some(header) = line.strip_prefix('[') {
            let header = header.split(']').next().unwrap_or_default();
            inside = header.split_whitespace().eq(name.split_whitespace());
            if inside {
                found.get_or_insert_with(Profile::new);
            }
        } else if let (true, Some((setting, value))) = (inside, line.split_once('=')) {
            let setting = setting.trim().to_ascii_lowercase();
            if !setting.starts_with(['#', ';']) && !value.trim().is_empty() {
                let settings = found.get_or_insert_with(Profile::new);
                settings.insert(setting, value.trim().to_owned());
            }
        }
    }
    found
}

fn profile_credentials(profile: &Profile) -> WcolResult<Option<Credentials>> {
    let setting = |name: &str| profile.get(name).cloned();
    let keys = (
        setting("aws_access_key_id"),
        setting("aws_secret_access_key"),
    );
    match keys {
        (Some(id), Some(secret)) => {
            Credentials::checked(id, secret, setting("aws_session_token")).map(Some)
        }
        (None, None) => match OTHER_SOURCES
            .iter()
            .find(|name| profile.contains_key(**name))
        {
            None => Ok(None),
            Some(source) => Err(WcolError::new(
                ErrorClass::Refused,
                format!(
                    "the AWS profile gets its credentials by {source}, which WCOL does not use: \
                     it takes an access key, from the profile or from AWS_ACCESS_KEY_ID, \
                     AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN"
                ),
            )),
        },
        _ => Err(bad(
            "the AWS profile has only one of aws_access_key_id and aws_secret_access_key",
        )),
    }
}

fn checked_endpoint(endpoint: String) -> WcolResult<String> {
    let usable = Url::parse(&endpoint).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && !has_user(&url)
            && url.query().is_none()
            && url.fragment().is_none()
    });
    if usable {
        return Ok(endpoint);
    }
    Err(bad(
        "an AWS endpoint must be an https:// or http:// URL without a user name or a query",
    ))
}

fn bad(why: impl Into<String>) -> WcolError {
    WcolError::new(ErrorClass::BadInput, why.into())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::Path;

    use wcol_data::error::{ErrorClass, WcolResult};

    use super::Found;
    use crate::config::Config;
    use crate::identity::{Role, Token};

    /// What a process with `variables` finds, its home holding these two files.
    fn found(
        variables: &[(&str, &str)],
        credentials: Option<&str>,
        config: Option<&str>,
    ) -> WcolResult<Config> {
        let variable = |name: &str| match name {
            "HOME" => Some("/home/me".to_owned()),
            _ => (variables.iter().find(|(known, _)| *known == name))
                .map(|(_, value)| (*value).to_owned()),
        };
        let read = |path: &Path| {
            let text = match path.to_str().unwrap().replace('\\', "/").as_str() {
                "/home/me/.aws/credentials" => credentials,
                "/home/me/.aws/config" => config,
                _ => None,
            };
            text.map(str::to_owned)
                .ok_or_else(|| io::ErrorKind::NotFound.into())
        };
        let found = Found::of(&variable, &read)?;
        found.config("s3", found.identity.clone())
    }

    /// The id, secret and token of a config's credentials.
    fn keys(config: &Config) -> Option<(String, String, Option<String>)> {
        let keys = config.identity.as_ref()?.credentials().unwrap();
        let token = keys.session_token.clone();
        Some((
            keys.access_key_id.clone(),
            keys.secret_access_key.clone(),
            token,
        ))
    }

    fn key(
        id: &str,
        secret: &str,
        token: Option<&str>,
    ) -> Option<(String, String, Option<String>)> {
        Some((id.into(), secret.into(), token.map(str::to_owned)))
    }

    const CREDENTIALS: &str = "[default]\naws_access_key_id = ID\naws_secret_access_key=SE/CR=ET\n\
                               # [work]\n[work]\naws_access_key_id=WID\n\
                               aws_secret_access_key=WSECRET\naws_session_token=WTOKEN\n";
    const CONFIG: &str = "[default]\nregion = eu-west-1\ns3 =\n  endpoint_url = http://nested\n\
                          [ profile  work ]\nregion=eu-north-1\nendpoint_url=http://127.0.0.1:9000\n\
                          [profile sso]\nsso_session = corp\nregion = eu-west-3\n";

    #[test]
    fn nothing_set_is_the_public_s3_of_one_region() {
        let config = found(&[], None, None).unwrap();
        assert_eq!(config.endpoint, "https://s3.us-east-1.amazonaws.com");
        assert_eq!(config.region, "us-east-1");
        assert!(config.identity.is_none());
    }

    #[test]
    fn the_environment_goes_before_the_files() {
        let variables = [
            ("AWS_ACCESS_KEY_ID", "EID"),
            ("AWS_SECRET_ACCESS_KEY", "ESECRET"),
            ("AWS_SESSION_TOKEN", "ETOKEN"),
            ("AWS_DEFAULT_REGION", "ap-south-1"),
            ("AWS_ENDPOINT_URL", "https://all.test"),
        ];
        let config = found(&variables, Some(CREDENTIALS), Some(CONFIG)).unwrap();
        assert_eq!(keys(&config), key("EID", "ESECRET", Some("ETOKEN")));
        assert_eq!(config.region, "ap-south-1");
        assert_eq!(config.endpoint, "https://all.test");

        let first = [
            ("AWS_REGION", "us-west-2"),
            ("AWS_DEFAULT_REGION", "ap-south-1"),
            ("AWS_ENDPOINT_URL_S3", "https://s3.test"),
            ("AWS_ENDPOINT_URL", "https://all.test"),
        ];
        let config = found(&first, None, None).unwrap();
        assert_eq!(config.region, "us-west-2");
        assert_eq!(config.endpoint, "https://s3.test");
    }

    #[test]
    fn a_profile_has_keys_a_region_and_an_endpoint() {
        let config = found(&[], Some(CREDENTIALS), Some(CONFIG)).unwrap();
        assert_eq!(keys(&config), key("ID", "SE/CR=ET", None));
        assert_eq!(config.endpoint, "https://s3.eu-west-1.amazonaws.com");

        let work = [("AWS_PROFILE", "work")];
        let config = found(&work, Some(CREDENTIALS), Some(CONFIG)).unwrap();
        assert_eq!(keys(&config), key("WID", "WSECRET", Some("WTOKEN")));
        assert_eq!(config.region, "eu-north-1");
        assert_eq!(config.endpoint, "http://127.0.0.1:9000");
    }

    #[test]
    fn a_role_is_found_where_ecs_and_eks_name_it() {
        let role = |variables: &[(&str, &str)], credentials| {
            let config = found(variables, credentials, None).unwrap();
            config
                .identity
                .and_then(|identity| identity.role().cloned())
        };
        let ecs = [("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/x")];
        let container = |url: &str, token| {
            let url = url.into();
            Some(Role::Container { url, token })
        };
        let expected = container("http://169.254.170.2/v2/x", None);
        assert_eq!(role(&ecs, None), expected);
        // As to the AWS tools, a profile's keys go before a container's.
        assert_eq!(role(&ecs, Some(CREDENTIALS)), None);

        let eks = "http://169.254.170.23/v1/credentials";
        let pod = [
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", eks),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "text"),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/run/token"),
        ];
        let file = Token::File("/run/token".into());
        assert_eq!(role(&pod, None), container(eks, Some(file)));
        let text = Token::Text("text".into());
        assert_eq!(role(&pod[..2], None), container(eks, Some(text)));

        let web = [
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/run/token"),
            ("AWS_ROLE_ARN", "arn:aws:iam::1:role/r"),
            ("AWS_REGION", "eu-west-1"),
        ];
        let expected = Role::WebIdentity {
            sts: "https://sts.eu-west-1.amazonaws.com".into(),
            role: "arn:aws:iam::1:role/r".into(),
            session: "wcol".into(),
            token: "/run/token".into(),
        };
        assert_eq!(role(&web, Some(CREDENTIALS)), Some(expected));

        let far = [("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://keys.test/")];
        assert!(found(&far, None, None).is_err());
    }

    #[test]
    fn what_cannot_be_used_is_refused_without_showing_it() {
        let failed = |variables: &[(&str, &str)]| {
            let found = found(variables, Some(CREDENTIALS), Some(CONFIG));
            let why = found.map(drop).unwrap_err();
            assert!(!why.as_str().contains("HUSH"), "{why}");
            (why.class(), why.as_str().to_owned())
        };
        let (class, why) = failed(&[("AWS_PROFILE", "sso")]);
        assert_eq!(class, ErrorClass::Refused);
        assert!(why.contains("sso_session"), "{why}");
        let (class, why) = failed(&[("AWS_PROFILE", "none")]);
        assert_eq!(class, ErrorClass::BadInput);
        assert!(why.contains("no profile none"), "{why}");
        for wrong in [
            [("AWS_ACCESS_KEY_ID", "HUSH"), ("AWS_REGION", "x")],
            [
                ("AWS_ACCESS_KEY_ID", "HUSH\n"),
                ("AWS_SECRET_ACCESS_KEY", "HUSH"),
            ],
            [("AWS_REGION", "eu/HUSH"), ("AWS_PROFILE", "work")],
            [
                ("AWS_ENDPOINT_URL", "https://me:HUSH@s3.test"),
                ("AWS_REGION", "x"),
            ],
            [("AWS_ENDPOINT_URL", "s3.test"), ("AWS_REGION", "x")],
        ] {
            assert_eq!(failed(&wrong).0, ErrorClass::BadInput, "{wrong:?}");
        }
    }
}
