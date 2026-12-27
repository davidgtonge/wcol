//! Where Athena would leave a query's answer in S3, by the query's request and its workgroup.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_remote::s3::{Headers, Object};

use crate::client::Athena;
use crate::request::{ResultConfiguration, Start};

/// How long a workgroup's settings are used before they are asked for again.
const FRESH: Duration = Duration::from_secs(60);

/// The workgroups' settings, as Athena last gave them.
#[derive(Default)]
pub struct Workgroups(Mutex<HashMap<String, (Instant, Workgroup)>>);

#[derive(Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Workgroup {
    state: Option<String>,
    #[serde(default)]
    configuration: Settings,
}

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Settings {
    #[serde(default)]
    result_configuration: ResultConfiguration,
    enforce_work_group_configuration: Option<bool>,
    managed_query_results_configuration: Option<Managed>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Managed {
    enabled: bool,
}

impl Workgroups {
    fn get(&self, athena: &Athena, name: &str, until: &Until) -> WcolResult<Workgroup> {
        let lock = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((asked, settings)) = lock().get(name) {
            if asked.elapsed() < FRESH {
                return Ok(settings.clone());
            }
        }
        let mut answer = athena
            .api
            .ask("GetWorkGroup", &json!({ "WorkGroup": name }), until)?;
        let settings = Workgroup::read(answer["WorkGroup"].take())?;
        lock().insert(name.into(), (Instant::now(), settings.clone()));
        Ok(settings)
    }
}

impl Workgroup {
    fn read(settings: Value) -> WcolResult<Self> {
        serde_json::from_value(settings).map_err(|why| {
            WcolError::new(ErrorClass::BadInput, why.to_string())
                .context("its workgroup's settings")
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Output {
    pub object: Object,
    /// Of the request that writes it.
    pub headers: Headers,
}

impl Output {
    /// Where the answer of query `id`, which `start` started, goes: `None` where Athena keeps
    /// answers itself.
    pub fn of(
        workgroups: &Workgroups,
        athena: &Athena,
        start: &Start,
        id: &str,
        until: &Until,
    ) -> WcolResult<Option<Self>> {
        let workgroup = workgroups.get(athena, start.work_group(), until)?;
        output(&workgroup, start.result_configuration.as_ref(), id)
    }
}

/// `theirs` is what the query's client asks for.
fn output(
    workgroup: &Workgroup,
    theirs: Option<&ResultConfiguration>,
    id: &str,
) -> WcolResult<Option<Output>> {
    let refused = |why: &'static str| Err(WcolError::new(ErrorClass::Refused, why));
    if workgroup.state.as_deref() == Some("DISABLED") {
        return refused("its workgroup is disabled");
    }
    let settings = &workgroup.configuration;
    let managed = settings.managed_query_results_configuration.as_ref();
    if managed.is_some_and(|managed| managed.enabled) {
        return Ok(None);
    }
    let chosen = match (settings.enforce_work_group_configuration, theirs) {
        (None | Some(false), Some(theirs)) if theirs.output_location.is_some() => theirs,
        _ => &settings.result_configuration,
    };
    let Some(location) = &chosen.output_location else {
        return refused("no place is given for its answer");
    };
    let mut headers: Headers = Vec::new();
    let encryption = chosen.encryption_configuration.as_ref();
    match encryption.map(|encryption| encryption.encryption_option.as_str()) {
        None => {}
        Some("SSE_S3") => headers.push(("x-amz-server-side-encryption", "AES256".into())),
        Some("SSE_KMS") => {
            headers.push(("x-amz-server-side-encryption", "aws:kms".into()));
            let key = encryption.and_then(|encryption| encryption.kms_key.clone());
            let header = "x-amz-server-side-encryption-aws-kms-key-id";
            headers.extend(key.map(|key| (header, key)));
        }
        Some(_) => return refused("its answer is to be encrypted before it is written"),
    }
    if let Some(owner) = &chosen.expected_bucket_owner {
        headers.push(("x-amz-expected-bucket-owner", owner.clone()));
    }
    let acl = chosen.acl_configuration.as_ref();
    match acl.map(|acl| acl.s3_acl_option.as_str()) {
        None => {}
        Some("BUCKET_OWNER_FULL_CONTROL") => {
            headers.push(("x-amz-acl", "bucket-owner-full-control".into()));
        }
        Some(_) => return refused("its answer is to have an unknown ACL"),
    }
    let folder = location.trim_end_matches('/');
    let object = Object::parse(&format!("{folder}/{id}.csv"))?;
    Ok(Some(Output { object, headers }))
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::{output, Workgroup};

    /// Where it goes, and with which headers.
    fn chosen(settings: Value, request: Value) -> Result<Option<(String, usize)>, String> {
        let workgroup = json!({ "State": "ENABLED", "Configuration": settings });
        let workgroup = Workgroup::read(workgroup).unwrap();
        let theirs = serde_json::from_value(request["ResultConfiguration"].clone()).unwrap();
        let theirs: Option<_> = theirs;
        let output = output(&workgroup, theirs.as_ref(), "id").map_err(|why| why.to_string())?;
        Ok(output.map(|output| (output.object.to_string(), output.headers.len())))
    }

    #[test]
    fn an_answer_goes_where_athena_would_leave_it() {
        let at = |place: &str| json!({ "OutputLocation": place });
        let theirs = json!({ "ResultConfiguration": at("s3://client/a") });
        let none = json!({});
        let own = json!({ "ResultConfiguration": at("s3://group/b/") });
        let place = |path: &str| Ok(Some((path.to_owned(), 0)));
        assert_eq!(
            chosen(own.clone(), none.clone()),
            place("s3://group/b/id.csv")
        );
        assert_eq!(
            chosen(own.clone(), theirs.clone()),
            place("s3://client/a/id.csv")
        );
        let mut enforced = own.clone();
        enforced["EnforceWorkGroupConfiguration"] = json!(true);
        assert_eq!(
            chosen(enforced, theirs.clone()),
            place("s3://group/b/id.csv")
        );
        let managed = json!({ "ManagedQueryResultsConfiguration": { "Enabled": true } });
        assert_eq!(chosen(managed, theirs), Ok(None));
        assert!(chosen(none.clone(), none).is_err());
    }

    #[test]
    fn an_answer_is_encrypted_as_asked() {
        let with = |option: &str| {
            let encryption = json!({ "EncryptionOption": option, "KmsKey": "k" });
            chosen(
                json!({ "ResultConfiguration": {
                    "OutputLocation": "s3://b",
                    "EncryptionConfiguration": encryption,
                } }),
                json!({}),
            )
        };
        assert_eq!(with("SSE_S3"), Ok(Some(("s3://b/id.csv".into(), 1))));
        assert_eq!(with("SSE_KMS"), Ok(Some(("s3://b/id.csv".into(), 2))));
        assert!(with("CSE_KMS").is_err());
    }
}
