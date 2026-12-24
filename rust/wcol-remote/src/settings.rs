//! Where a process's S3 is and who asks, found as the AWS tools find them: the environment, then
//! the profile of the shared credentials and config files.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use url::Url;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::client::has_user;
use crate::s3::{Config, Credentials};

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
    /// This process's: `AWS_ACCESS_KEY_ID` and the variables beside it, then the profile that
    /// `AWS_PROFILE` names, or `default`, in the shared files. No credentials at all is no error,
    /// as a public bucket needs none.
    pub fn of_process() -> WcolResult<Self> {
        let variable = |name: &str| std::env::var(name).ok();
        find(&variable, &|path| std::fs::read_to_string(path))
    }
}

type Profile = BTreeMap<String, String>;

/// The config that the environment, `variable` by name, and the files that `read` reads give.
fn find(
    variable: &dyn Fn(&str) -> Option<String>,
    read: &dyn Fn(&Path) -> io::Result<String>,
) -> WcolResult<Config> {
    // One that is empty is as one that is not set, as to the AWS tools.
    let variable = |name: &str| variable(name).filter(|value| !value.is_empty());
    let keys = (
        variable("AWS_ACCESS_KEY_ID"),
        variable("AWS_SECRET_ACCESS_KEY"),
    );
    let from_environment = match keys {
        (Some(id), Some(secret)) => Some(credentials(id, secret, variable("AWS_SESSION_TOKEN"))?),
        (None, None) => None,
        _ => {
            let why = "AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are set together or not at all";
            return Err(bad(why));
        }
    };
    let profile = profile(&variable, read)?;
    let found = |names: &[&str], setting: &str| {
        let set = names.iter().find_map(|name| variable(name));
        set.or_else(|| profile.get(setting).cloned())
    };
    let region = found(&["AWS_REGION", "AWS_DEFAULT_REGION"], "region");
    let region = region.unwrap_or_else(|| "us-east-1".into());
    if !region
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(bad("the AWS region is not a region's name"));
    }
    let endpoint = found(&["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"], "endpoint_url");
    Ok(Config {
        endpoint: match endpoint {
            Some(endpoint) => checked_endpoint(endpoint)?,
            None => format!("https://s3.{region}.amazonaws.com"),
        },
        region,
        credentials: match from_environment {
            Some(credentials) => Some(credentials),
            None => profile_credentials(&profile)?,
        },
    })
}

/// The settings of the profile the process uses, those of the credentials file first.
fn profile(
    variable: &dyn Fn(&str) -> Option<String>,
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
        (Some(id), Some(secret)) => credentials(id, secret, setting("aws_session_token")).map(Some),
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

/// Credentials that can be a header: the text of an HTTP client's refusal would show them.
fn credentials(id: String, secret: String, token: Option<String>) -> WcolResult<Credentials> {
    let plain = |text: &str| text.bytes().all(|byte| byte.is_ascii_graphic());
    if !plain(&id) || !token.as_deref().is_none_or(plain) {
        let why = "the AWS access key's id or session token has a character that none has";
        return Err(bad(why));
    }
    Ok(Credentials {
        access_key_id: id,
        secret_access_key: secret,
        session_token: token,
    })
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
        "the S3 endpoint must be an https:// or http:// URL without a user name or a query",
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

    use super::find;
    use crate::s3::Config;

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
        find(&variable, &read)
    }

    /// The id, secret and token of a config's credentials.
    fn keys(config: &Config) -> Option<(&str, &str, Option<&str>)> {
        let keys = config.credentials.as_ref()?;
        let token = keys.session_token.as_deref();
        Some((&keys.access_key_id, &keys.secret_access_key, token))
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
        assert!(config.credentials.is_none());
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
        assert_eq!(keys(&config), Some(("EID", "ESECRET", Some("ETOKEN"))));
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
        assert_eq!(keys(&config), Some(("ID", "SE/CR=ET", None)));
        assert_eq!(config.endpoint, "https://s3.eu-west-1.amazonaws.com");

        let work = [("AWS_PROFILE", "work")];
        let config = found(&work, Some(CREDENTIALS), Some(CONFIG)).unwrap();
        assert_eq!(keys(&config), Some(("WID", "WSECRET", Some("WTOKEN"))));
        assert_eq!(config.region, "eu-north-1");
        assert_eq!(config.endpoint, "http://127.0.0.1:9000");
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
