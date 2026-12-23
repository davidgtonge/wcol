//! Day-1 coordinator job request: one source object, a sink, and attempt publication.
//!
//! SQL still chooses the rows. This module checks the request and, once the caller
//! has the query's output field names, binds `partitionBy` to those fields.

use std::collections::BTreeMap;

use serde_json::Value;
use wcol_data::catalog::{Logical, TimeUnit};

use crate::plan::distributed::ParquetOutputPolicy;
use crate::plan::output_plan::OutputLayout;
use crate::plan::sql_parser::{inline, parse_statement, unnest, KMeansOptions, Names, Statement};

/// One object. A prefix, a glob, and a list are not a source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectLocation {
    Bucket { bucket: String, key: String },
    Url(String),
}

/// An Iceberg table, as a catalog the host knows by name names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergName {
    pub catalog: String,
    /// Its levels, outermost first.
    pub namespace: Vec<String>,
    pub table: String,
}

/// Where a table's rows are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableLocation {
    /// One object, or several with one schema (`"keys": [...]` in one bucket, or http(s) URLs
    /// with no bucket). Order is the job's source order.
    Objects(Vec<ObjectLocation>),
    /// The data files of its current snapshot, which the host finds
    /// ([`read_table`](crate::plan::iceberg_table::read_table)).
    Iceberg(IcebergName),
}

/// The single table a json or parquet job reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedObject {
    pub table: String,
    pub location: TableLocation,
    /// Its integer columns read as another type ([`parse_types`]).
    pub types: Vec<(String, Logical)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum JobRequest {
    CreateModel {
        idempotency_key: Option<String>,
        name: String,
        options: KMeansOptions,
        source: NamedObject,
        query_sql: String,
    },
    Json {
        idempotency_key: Option<String>,
        source: NamedObject,
        sql: String,
        row_cap: u32,
    },
    Parquet {
        idempotency_key: Option<String>,
        source: NamedObject,
        sql: Option<String>,
        bucket: String,
        prefix: String,
        partition_by: Vec<String>,
        /// The files the job asks for; `None` leaves them to the planner.
        layout: Option<OutputLayout>,
        target_file_bytes: u64,
        target_row_group_rows: u32,
    },
}

impl JobRequest {
    pub fn source(&self) -> &NamedObject {
        match self {
            JobRequest::Json { source, .. }
            | JobRequest::CreateModel { source, .. }
            | JobRequest::Parquet { source, .. } => source,
        }
    }

    /// Its query; none for an export of its whole table.
    pub fn sql(&self) -> Option<&str> {
        match self {
            JobRequest::Json { sql, .. } => Some(sql),
            JobRequest::CreateModel { query_sql, .. } => Some(query_sql),
            JobRequest::Parquet { sql, .. } => sql.as_deref(),
        }
    }

    pub fn idempotency_key(&self) -> Option<&str> {
        match self {
            JobRequest::Json {
                idempotency_key, ..
            }
            | JobRequest::CreateModel {
                idempotency_key, ..
            }
            | JobRequest::Parquet {
                idempotency_key, ..
            } => idempotency_key.as_deref(),
        }
    }

    /// Output ordinals for a parquet `partitionBy`. Empty means one file per task.
    pub fn bind_partition_by(&self, output_fields: &[String]) -> Result<Vec<u32>, String> {
        match self {
            JobRequest::Parquet { partition_by, .. } => {
                bind_partition_columns(partition_by, output_fields)
            }
            JobRequest::Json { .. } | JobRequest::CreateModel { .. } => {
                Err("partitionBy is only valid on a parquet sink".into())
            }
        }
    }
}

/// Parse a `POST /jobs` body. Day 1 executes one source table.
pub fn parse_job_request(body: &str) -> Result<JobRequest, String> {
    let value: Value = serde_json::from_str(body).map_err(|err| format!("job json: {err}"))?;
    let obj = value
        .as_object()
        .ok_or_else(|| "job body must be an object".to_string())?;
    let idempotency_key = optional_string(obj.get("idempotencyKey"), "idempotencyKey")?;
    if matches!(idempotency_key.as_deref(), Some("")) {
        return Err("idempotencyKey is empty".into());
    }
    let sql = optional_string(obj.get("sql"), "sql")?;
    let sql = sql.filter(|text| !text.trim().is_empty());
    let sources = parse_sources(obj.get("sources"))?;
    if let Some(sql_text) = sql
        .as_deref()
        .filter(|text| text.trim_start().to_ascii_uppercase().starts_with("CREATE"))
    {
        let names = Names::default();
        if let Statement::CreateModel {
            name,
            options,
            query,
            query_sql,
        } = parse_statement(sql_text)
            .map_err(|err| format!("sql parse error at {}: {}", err.at, err.msg))?
        {
            if obj.get("output").is_some() {
                return Err("CREATE MODEL does not take an output sink".into());
            }
            let source = one_source(sources)?;
            // A query the planner does not read is refused as planning refuses it.
            if let Ok((query, _)) = unnest(*query, &names).and_then(|query| inline(&query, &[])) {
                if let Some(table) = query.from.table().filter(|table| table.0 != source.table) {
                    return Err(format!("FROM {} is not a table in sources", table.0));
                }
            }
            if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
                return Err("invalid model name".into());
            }
            return Ok(JobRequest::CreateModel {
                idempotency_key,
                name,
                options,
                source,
                query_sql: query_sql.trim().to_string(),
            });
        }
    }
    let output = obj
        .get("output")
        .ok_or_else(|| "output is required".to_string())?;
    let format = output
        .get("format")
        .and_then(Value::as_str)
        .ok_or_else(|| "output.format is required".to_string())?;
    match format {
        "json" => parse_json(idempotency_key, sql, sources, output),
        "parquet" => parse_parquet(idempotency_key, sql, sources, output),
        other => Err(format!("unknown output format {other}")),
    }
}

/// Bind `partitionBy` names to the final output schema. Names are exact, including aliases.
pub fn bind_partition_columns(
    requested: &[String],
    output_fields: &[String],
) -> Result<Vec<u32>, String> {
    let mut indexes = Vec::with_capacity(requested.len());
    for name in requested {
        if name.is_empty() {
            return Err("partitionBy name is empty".into());
        }
        if indexes.iter().any(|index| {
            output_fields
                .get(*index as usize)
                .is_some_and(|field| field == name)
        }) {
            return Err(format!("partitionBy lists {name} twice"));
        }
        let mut found = output_fields
            .iter()
            .enumerate()
            .filter(|(_, field)| *field == name);
        let Some((index, _)) = found.next() else {
            return Err(format!(
                "partitionBy {name} is not an output column ({})",
                output_fields.join(", ")
            ));
        };
        if found.next().is_some() {
            return Err(format!("output column {name} is ambiguous"));
        }
        indexes.push(u32::try_from(index).map_err(|_| "output column index does not fit")?);
    }
    Ok(indexes)
}

fn parse_json(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: BTreeMap<String, NamedObject>,
    output: &Value,
) -> Result<JobRequest, String> {
    if output.get("partitionBy").is_some() {
        return Err("partitionBy is only valid on a parquet sink".into());
    }
    let sql = sql.ok_or_else(|| "json output requires sql".to_string())?;
    let source = one_source(sources)?;
    let row_cap = match output.get("rowCap") {
        None => 1000,
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| "rowCap must be a whole number, 0 for no cap".to_string())?,
        Some(_) => return Err("rowCap must be a whole number, 0 for no cap".into()),
    };
    Ok(JobRequest::Json {
        idempotency_key,
        source,
        sql,
        row_cap,
    })
}

fn parse_parquet(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: BTreeMap<String, NamedObject>,
    output: &Value,
) -> Result<JobRequest, String> {
    let source = one_source(sources)?;
    let bucket = required_string(output, "bucket")?;
    let prefix = required_string(output, "prefix")?;
    if prefix.is_empty() {
        return Err("output.prefix is empty".into());
    }
    // The export is published at `{prefix}/_manifest.json`, and an R2 key holds 1024 bytes.
    let longest = 1024 - "/_manifest.json".len();
    if prefix.len() > longest {
        return Err(format!("output.prefix is longer than {longest} bytes"));
    }
    let partition_by = match output.get("partitionBy") {
        None => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| "partitionBy entries must be strings".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err("partitionBy must be an array of column names".into()),
    };
    let layout = match optional_string(output.get("layout"), "output.layout")?.as_deref() {
        None => None,
        Some("single-file" | "single_file") => Some(OutputLayout::SingleFile),
        Some("partitioned") => Some(OutputLayout::Partitioned),
        Some(_) => return Err("output.layout must be single-file or partitioned".into()),
    };
    let defaults = ParquetOutputPolicy::default();
    let target_file_bytes = optional_u64(output.get("targetFileBytes"), "targetFileBytes")?
        .unwrap_or(defaults.target_file_bytes);
    let target_row_group_rows =
        optional_u64(output.get("targetRowGroupRows"), "targetRowGroupRows")?
            .unwrap_or(defaults.target_row_group_rows as u64);
    if target_file_bytes == 0 || target_row_group_rows == 0 {
        return Err("parquet sizes must be positive".into());
    }
    let target_row_group_rows = u32::try_from(target_row_group_rows)
        .map_err(|_| "targetRowGroupRows does not fit".to_string())?;
    Ok(JobRequest::Parquet {
        idempotency_key,
        source,
        sql,
        bucket,
        prefix,
        partition_by,
        layout,
        target_file_bytes,
        target_row_group_rows,
    })
}

fn parse_sources(value: Option<&Value>) -> Result<BTreeMap<String, NamedObject>, String> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    let obj = value
        .as_object()
        .ok_or_else(|| "sources must be an object of table names".to_string())?;
    let mut sources = BTreeMap::new();
    for (table, location) in obj {
        if table.is_empty() {
            return Err("source table name is empty".into());
        }
        let what = format!("sources.{table}");
        let source = NamedObject {
            table: table.clone(),
            types: parse_types(location.get("types"), &what)?,
            location: match location.get("iceberg") {
                Some(name) => TableLocation::Iceberg(parse_iceberg(name, location, &what)?),
                None => TableLocation::Objects(parse_table_objects(location, &what)?),
            },
        };
        sources.insert(table.clone(), source);
    }
    Ok(sources)
}

fn one_source(sources: BTreeMap<String, NamedObject>) -> Result<NamedObject, String> {
    if sources.len() != 1 {
        return Err("day 1 runs one source table".into());
    }
    Ok(sources.into_values().next().unwrap())
}

/// `"types": {"EventDate": "DATE", "EventTime": "TIMESTAMP_S"}`: integer columns read as days
/// since 1970-01-01, or as seconds since 1970-01-01 00:00, as a view's casts would read them.
/// ClickBench's tables so type the integers its Parquet file stores.
fn parse_types(value: Option<&Value>, what: &str) -> Result<Vec<(String, Logical)>, String> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let types = value
        .as_object()
        .ok_or_else(|| format!("{what}.types must be an object of column names"))?;
    let typed = |(column, ty): (&String, &Value)| {
        let logical = match ty.as_str() {
            Some("DATE") => Logical::Date,
            Some("TIMESTAMP_S") => Logical::Timestamp {
                unit: TimeUnit::Seconds,
                utc: false,
            },
            _ => return Err(format!("{what}.types.{column} must be DATE or TIMESTAMP_S")),
        };
        Ok((column.clone(), logical))
    };
    types.iter().map(typed).collect()
}

/// `{"iceberg": {"catalog": .., "namespace": .. | [.., ..], "table": ..}}`, alone in `source`:
/// the table's own schema types its columns.
fn parse_iceberg(name: &Value, source: &Value, what: &str) -> Result<IcebergName, String> {
    if source.as_object().is_none_or(|fields| fields.len() != 1) {
        return Err(format!("{what} takes iceberg and nothing else"));
    }
    let text = |value: &Value, field: &str| {
        let text = value.as_str().filter(|text| !text.is_empty());
        text.map(str::to_owned)
            .ok_or_else(|| format!("{what}.iceberg.{field} is required"))
    };
    let namespace = match &name["namespace"] {
        Value::Array(levels) if !levels.is_empty() => levels
            .iter()
            .map(|level| text(level, "namespace"))
            .collect::<Result<_, _>>()?,
        level => vec![text(level, "namespace")?],
    };
    Ok(IcebergName {
        catalog: text(&name["catalog"], "catalog")?,
        namespace,
        table: text(&name["table"], "table")?,
    })
}

/// `{bucket, key}`, `{key: url}`, `{bucket, keys: [...]}`, or `{keys: [url, ...]}`.
fn parse_table_objects(value: &Value, what: &str) -> Result<Vec<ObjectLocation>, String> {
    let Some(keys) = value.get("keys") else {
        return Ok(vec![parse_object(value, what)?]);
    };
    if value.get("key").is_some() {
        return Err(format!("{what} takes key or keys, not both"));
    }
    let keys = keys
        .as_array()
        .filter(|keys| !keys.is_empty())
        .ok_or_else(|| format!("{what}.keys must be a non-empty list"))?;
    let mut locations = Vec::with_capacity(keys.len());
    for key in keys {
        let object = match value.get("bucket") {
            Some(bucket) => serde_json::json!({ "bucket": bucket, "key": key }),
            None => serde_json::json!({ "key": key }),
        };
        let location = parse_object(&object, &format!("{what}.keys"))?;
        if locations.contains(&location) {
            return Err(format!("{what}.keys lists {key} twice"));
        }
        locations.push(location);
    }
    Ok(locations)
}

/// `"rowGroups": [start, end]`, half-open and non-empty.
fn parse_object(value: &Value, what: &str) -> Result<ObjectLocation, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| format!("{what} must be an object"))?;
    let key = obj
        .get("key")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{what}.key is required"))?;
    if key.is_empty() || key.contains('*') || key.ends_with('/') {
        return Err(format!(
            "{what}.key must be one object, not a prefix or glob"
        ));
    }
    match obj.get("bucket").and_then(Value::as_str) {
        None => {
            if !(key.starts_with("https://") || key.starts_with("http://")) {
                return Err(format!("{what} needs a bucket or an http(s) url"));
            }
            Ok(ObjectLocation::Url(key.to_string()))
        }
        Some("") => Err(format!("{what}.bucket is empty")),
        Some(bucket) => Ok(ObjectLocation::Bucket {
            bucket: bucket.to_string(),
            key: key.to_string(),
        }),
    }
}

fn optional_string(value: Option<&Value>, name: &str) -> Result<Option<String>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(format!("{name} must be a string")),
    }
}

fn required_string(value: &Value, name: &str) -> Result<String, String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() || name == "prefix")
        .map(str::to_string)
        .ok_or_else(|| format!("output.{name} is required"))
}

pub(crate) fn optional_u64(value: Option<&Value>, name: &str) -> Result<Option<u64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Some(_) => Err(format!("{name} must be a positive integer")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hits() -> &'static str {
        r#"{
          "idempotencyKey": "client-token",
          "sources": { "hits": { "bucket": "in", "key": "hits.parquet" } },
          "sql": "SELECT CAST(EventTime AS DATE) AS Day, UserID FROM hits",
          "output": {
            "format": "parquet",
            "bucket": "out",
            "prefix": "hits/",
            "partitionBy": ["Day"]
          }
        }"#
    }

    #[test]
    fn parquet_request_binds_the_output_alias() {
        let job = parse_job_request(hits()).unwrap();
        let fields = vec!["Day".into(), "UserID".into()];
        assert_eq!(job.bind_partition_by(&fields).unwrap(), vec![0]);
        let err = job.bind_partition_by(&["UserID".into()]).unwrap_err();
        assert!(err.contains("not an output column"), "{err}");
        assert_eq!(job.idempotency_key(), Some("client-token"));
    }

    #[test]
    fn request_shape_rejections() {
        assert!(parse_job_request(r#"{"sources":{"a":{"bucket":"b","key":"a"},"c":{"bucket":"b","key":"c"}},"sql":"select 1","output":{"format":"json"}}"#).is_err());
        assert!(parse_job_request(r#"{"sources":{"hits":{"bucket":"in","key":"hits/*"}},"output":{"format":"parquet","bucket":"out","prefix":"hits/"}}"#).is_err());
        assert!(parse_job_request(r#"{"output":{"format":"concat","bucket":"out","key":"merged.parquet"},"inputs":[{"bucket":"out","key":"a.parquet"}]}"#).is_err());
    }

    #[test]
    fn a_layout_it_does_not_know_is_rejected() {
        let body = |layout: &str| {
            hits().replace(
                r#""bucket": "out""#,
                &format!(r#""bucket": "out", "layout": {layout}"#),
            )
        };
        assert!(parse_job_request(&body(r#""single-file""#)).is_ok());
        for wrong in [r#""one-file""#, "1"] {
            let err = parse_job_request(&body(wrong)).unwrap_err();
            assert!(err.contains("output.layout"), "{err}");
        }
    }

    #[test]
    fn a_source_types_its_integers_as_dates_and_seconds() {
        let typed = |types: &str| {
            let body = hits().replace(
                r#""key": "hits.parquet""#,
                &format!(r#""key": "hits.parquet", "types": {types}"#),
            );
            parse_job_request(&body).map(|job| match job {
                JobRequest::Parquet { source, .. } => source.types,
                _ => panic!("a parquet job"),
            })
        };
        let seconds = Logical::Timestamp {
            unit: TimeUnit::Seconds,
            utc: false,
        };
        assert_eq!(
            typed(r#"{"d": "DATE", "t": "TIMESTAMP_S"}"#).unwrap(),
            [("d".into(), Logical::Date), ("t".into(), seconds)]
        );
        let err = typed(r#"{"t": "TIMESTAMP"}"#).unwrap_err();
        assert_eq!(err, "sources.hits.types.t must be DATE or TIMESTAMP_S");
        assert!(typed(r#"["d"]"#).is_err());
    }

    #[test]
    fn an_output_prefix_whose_manifest_key_r2_cannot_hold_is_rejected() {
        let body = |prefix: &str| {
            format!(
                r#"{{"sources":{{"hits":{{"bucket":"in","key":"hits.parquet"}}}},"sql":"select * from hits","output":{{"format":"parquet","bucket":"out","prefix":"{prefix}"}}}}"#
            )
        };
        let longest = "p".repeat(1024 - "/_manifest.json".len());
        assert!(parse_job_request(&body(&longest)).is_ok());
        let err = parse_job_request(&body(&format!("{longest}p"))).unwrap_err();
        assert!(err.contains("output.prefix"), "{err}");
    }

    #[test]
    fn create_model_is_a_sinkless_job_request() {
        let body = r#"{
          "idempotencyKey":"train-1",
          "sources":{"customers":{"bucket":"input","key":"customers.parquet"}},
          "sql":"CREATE MODEL customer_segments OPTIONS (model_type='kmeans', num_clusters=12) AS SELECT income, spending FROM customers WHERE income > 0"
        }"#;
        let JobRequest::CreateModel {
            name,
            options,
            source,
            query_sql,
            ..
        } = parse_job_request(body).unwrap()
        else {
            panic!("expected create model request");
        };
        assert_eq!(name, "customer_segments");
        assert_eq!(options.clusters, 12);
        assert_eq!(source.table, "customers");
        assert!(query_sql.starts_with("SELECT"));
        let bad = body.replace("FROM customers", "FROM missing");
        assert!(parse_job_request(&bad)
            .unwrap_err()
            .contains("not a table in sources"));
    }

    #[test]
    fn a_table_source_may_list_its_objects() {
        let body = |source: &str| {
            format!(
                r#"{{"sources":{{"hits":{source}}},"sql":"select count(*) from hits","output":{{"format":"json"}}}}"#
            )
        };
        let JobRequest::Json { source, .. } = parse_job_request(&body(
            r#"{"bucket":"b","keys":["p/0.parquet","p/1.parquet"]}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            source.location,
            TableLocation::Objects(vec![
                ObjectLocation::Bucket {
                    bucket: "b".into(),
                    key: "p/0.parquet".into()
                },
                ObjectLocation::Bucket {
                    bucket: "b".into(),
                    key: "p/1.parquet".into()
                },
            ])
        );
        let JobRequest::Json { source, .. } = parse_job_request(&body(
            r#"{"keys":["https://data.example/a.parquet","http://data.example/b.parquet"]}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            source.location,
            TableLocation::Objects(vec![
                ObjectLocation::Url("https://data.example/a.parquet".into()),
                ObjectLocation::Url("http://data.example/b.parquet".into()),
            ])
        );
        let JobRequest::Json { source, .. } = parse_job_request(&body(
            r#"{"iceberg":{"catalog":"c","namespace":["a","b"],"table":"t"}}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            source.location,
            TableLocation::Iceberg(IcebergName {
                catalog: "c".into(),
                namespace: vec!["a".into(), "b".into()],
                table: "t".into(),
            })
        );
        for bad in [
            r#"{"iceberg":{"catalog":"c","namespace":[],"table":"t"}}"#,
            r#"{"iceberg":{"catalog":"c","namespace":"a"}}"#,
            r#"{"iceberg":{"catalog":"c","namespace":"a","table":"t"},"types":{"d":"DATE"}}"#,
            r#"{"iceberg":"t"}"#,
            r#"{"bucket":"b","keys":[]}"#,
            r#"{"keys":["p/0.parquet"]}"#,
            r#"{"bucket":"b","key":"a","keys":["c"]}"#,
            r#"{"bucket":"b","keys":["p/0.parquet","p/0.parquet"]}"#,
            r#"{"bucket":"b","keys":["p/*"]}"#,
            r#"{"keys":["https://data.example/a.parquet","https://data.example/a.parquet"]}"#,
        ] {
            assert!(parse_job_request(&body(bad)).is_err(), "{bad}");
        }
    }
}
