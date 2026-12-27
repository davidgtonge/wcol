//! Where Athena would leave a query's answer in S3, by the query's request and its workgroup.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_remote::s3::{Headers, Object};
use wcol_remote::stop::Until;

use super::Athena;

/// How long a workgroup's settings are used before they are asked for again.
const FRESH: Duration = Duration::from_secs(60);

/// The workgroups' settings, as Athena last gave them.
#[derive(Default)]
pub struct Workgroups(Mutex<HashMap<String, (Instant, Value)>>);

impl Workgroups {
    fn get(&self, athena: &Athena, name: &str, until: &Until) -> WcolResult<Value> {
        let lock = || self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((asked, settings)) = lock().get(name) {
            if asked.elapsed() < FRESH {
                return Ok(settings.clone());
            }
        }
        let mut answer = athena
            .api
            .ask("GetWorkGroup", &json!({ "WorkGroup": name }), until)?;
        let settings = answer["WorkGroup"].take();
        lock().insert(name.into(), (Instant::now(), settings.clone()));
        Ok(settings)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Output {
    pub object: Object,
    /// Of the request that writes it.
    pub headers: Headers,
}

impl Output {
    /// Where the answer of query `id`, which `request` started, goes: `None` where Athena keeps
    /// answers itself.
    pub fn of(
        workgroups: &Workgroups,
        athena: &Athena,
        request: &Value,
        id: &str,
        until: &Until,
    ) -> WcolResult<Option<Self>> {
        let name = request["WorkGroup"].as_str().unwrap_or("primary");
        output(&workgroups.get(athena, name, until)?, request, id)
    }
}

fn output(workgroup: &Value, request: &Value, id: &str) -> WcolResult<Option<Output>> {
    let refused = |why: &'static str| Err(WcolError::new(ErrorClass::Refused, why));
    if workgroup["State"] == "DISABLED" {
        return refused("its workgroup is disabled");
    }
    let settings = &workgroup["Configuration"];
    if settings["ManagedQueryResultsConfiguration"]["Enabled"] == true {
        return Ok(None);
    }
    let theirs = &request["ResultConfiguration"];
    let enforced = settings["EnforceWorkGroupConfiguration"] == true;
    let chosen = match enforced || theirs["OutputLocation"].is_null() {
        true => &settings["ResultConfiguration"],
        false => theirs,
    };
    let Some(location) = chosen["OutputLocation"].as_str() else {
        return refused("no place is given for its answer");
    };
    let mut headers: Headers = Vec::new();
    let encryption = &chosen["EncryptionConfiguration"];
    match encryption["EncryptionOption"].as_str() {
        None => {}
        Some("SSE_S3") => headers.push(("x-amz-server-side-encryption", "AES256".into())),
        Some("SSE_KMS") => {
            headers.push(("x-amz-server-side-encryption", "aws:kms".into()));
            let key = encryption["KmsKey"].as_str();
            let header = "x-amz-server-side-encryption-aws-kms-key-id";
            headers.extend(key.map(|key| (header, key.into())));
        }
        Some(_) => return refused("its answer is to be encrypted before it is written"),
    }
    if let Some(owner) = chosen["ExpectedBucketOwner"].as_str() {
        headers.push(("x-amz-expected-bucket-owner", owner.into()));
    }
    match chosen["AclConfiguration"]["S3AclOption"].as_str() {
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

    use super::output;

    /// Where it goes, and with which headers.
    fn chosen(settings: Value, request: Value) -> Result<Option<(String, usize)>, String> {
        let workgroup = json!({ "State": "ENABLED", "Configuration": settings });
        let output = output(&workgroup, &request, "id").map_err(|why| why.to_string())?;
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
