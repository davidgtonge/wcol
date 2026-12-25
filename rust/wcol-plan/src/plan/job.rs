//! A coordinator job request: its source tables, a sink, and attempt publication.
//! A host in the same process makes a [`Job`]; the others send its JSON ([`parse_job`]).
//!
//! SQL still chooses the rows. This module checks the request and, once the caller
//! has the query's output field names, binds `partitionBy` to those fields.

use crate::plan::refusal::bad_input;
use std::collections::BTreeSet;

use serde_json::Value;
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::WcolResult;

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

/// Where an export's Parquet files go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExportTo {
    /// Under `prefix` of `bucket`, named by a manifest published there.
    Prefix { bucket: String, prefix: String },
    /// Into an Iceberg table's own location, appended to it by a commit to its catalog.
    Append(IcebergName),
}

/// A table a job reads. A job's objects are its tables' in the tables' order, each one's in the
/// order listed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedObject {
    pub table: String,
    pub location: TableLocation,
    /// Its columns read as another type ([`parse_types`]).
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
        sources: Vec<NamedObject>,
        sql: String,
        row_cap: u32,
    },
    Parquet {
        idempotency_key: Option<String>,
        sources: Vec<NamedObject>,
        sql: Option<String>,
        to: ExportTo,
        partition_by: Vec<String>,
        /// The files the job asks for; `None` leaves them to the planner.
        layout: Option<OutputLayout>,
        target_file_bytes: u64,
        target_row_group_rows: u32,
    },
}

/// A job: what it asks for, and its hints to the planner.
#[derive(Clone, Debug, PartialEq)]
pub struct Job {
    pub request: JobRequest,
    pub hints: PlannerHints,
}

/// What runs a job's plan: Wasm in a Durable Object or a browser, or the native host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Host {
    #[default]
    Wasm,
    Native,
}

/// What a job tells the planner beside its request. An unset hint, `None`, is the planner's to
/// choose; no count is 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlannerHints {
    pub host: Host,
    /// Spill is the default; `false` keeps reducers in memory and fails on budget.
    pub group_spill: Option<bool>,
    pub target_group_bytes: Option<u64>,
    pub hash_reducers: Option<u32>,
    /// The memory the host runs each graph within, every task's floor reserved at once.
    pub memory_bytes: Option<u64>,
    /// The fewest rows a query reads for a text key to be grouped by its fingerprint.
    pub fingerprint_rows: Option<u64>,
}

impl PlannerHints {
    /// The native host's, which runs each graph within `memory` bytes (none: no limit).
    pub fn native(memory: Option<u64>) -> Self {
        Self {
            host: Host::Native,
            memory_bytes: memory.filter(|&bytes| bytes > 0),
            ..Self::default()
        }
    }
}

impl JobRequest {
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

    /// The tables the job reads, at least one, in the order their objects are listed to the host.
    pub fn sources(&self) -> &[NamedObject] {
        match self {
            JobRequest::CreateModel { source, .. } => std::slice::from_ref(source),
            JobRequest::Json { sources, .. } | JobRequest::Parquet { sources, .. } => sources,
        }
    }

    /// Output ordinals for a parquet `partitionBy`. Empty means one file per task.
    pub fn bind_partition_by(&self, output_fields: &[String]) -> WcolResult<Vec<u32>> {
        match self {
            JobRequest::Parquet { partition_by, .. } => {
                bind_partition_columns(partition_by, output_fields)
            }
            JobRequest::Json { .. } | JobRequest::CreateModel { .. } => {
                Err(bad_input("partitionBy is only valid on a parquet sink"))
            }
        }
    }
}

/// Parse a `POST /jobs` body.
pub fn parse_job(body: &str) -> WcolResult<Job> {
    let value: Value =
        serde_json::from_str(body).map_err(|err| bad_input(format!("job json: {err}")))?;
    Ok(Job {
        request: parse_request(&value)?,
        hints: parse_hints(&value)?,
    })
}

/// The hints among a job body's fields. A count of 0 is none, as when the field is left out.
pub fn parse_hints(value: &Value) -> WcolResult<PlannerHints> {
    let host = match value.get("host") {
        None => Host::Wasm,
        Some(host) if host.as_str() == Some("native") => Host::Native,
        Some(host) => {
            return Err(bad_input(format!(
                "unknown host {host}: only \"native\" is a host"
            )))
        }
    };
    let group_spill = match value.get("groupSpill") {
        None | Some(Value::Null) => None,
        Some(&Value::Bool(enabled)) => Some(enabled),
        Some(_) => return Err(bad_input("groupSpill must be true or false")),
    };
    let count = |name: &str| {
        optional_u64(value.get(name), name).map(|count| count.filter(|&count| count > 0))
    };
    Ok(PlannerHints {
        host,
        group_spill,
        target_group_bytes: count("targetGroupBytes")?,
        hash_reducers: count("hashReducers")?
            .map(u32::try_from)
            .transpose()
            .map_err(|_| bad_input("hashReducers does not fit"))?,
        memory_bytes: count("memoryBytes")?,
        fingerprint_rows: count("fingerprintRows")?,
    })
}

fn parse_request(value: &Value) -> WcolResult<JobRequest> {
    let obj = value
        .as_object()
        .ok_or_else(|| bad_input("job body must be an object"))?;
    let idempotency_key = optional_string(obj.get("idempotencyKey"), "idempotencyKey")?;
    if matches!(idempotency_key.as_deref(), Some("")) {
        return Err(bad_input("idempotencyKey is empty"));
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
            .map_err(|err| bad_input(format!("sql parse error at {}: {}", err.at, err.msg)))?
        {
            if obj.get("output").is_some() {
                return Err(bad_input("CREATE MODEL does not take an output sink"));
            }
            let [source] = <[NamedObject; 1]>::try_from(sources)
                .map_err(|_| bad_input("CREATE MODEL reads one source table"))?;
            // A query the planner does not read is refused as planning refuses it.
            if let Ok((query, _)) = unnest(*query, &names).and_then(|query| inline(&query, &[])) {
                if let Some(table) = query.from.table().filter(|table| table.0 != source.table) {
                    return Err(bad_input(format!(
                        "FROM {} is not a table in sources",
                        table.0
                    )));
                }
            }
            if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
                return Err(bad_input("invalid model name"));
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
        .ok_or_else(|| bad_input("output is required"))?;
    let format = output
        .get("format")
        .and_then(Value::as_str)
        .ok_or_else(|| bad_input("output.format is required"))?;
    match format {
        "json" => parse_json(idempotency_key, sql, sources, output),
        "parquet" => parse_parquet(idempotency_key, sql, sources, output),
        "iceberg" => parse_append(idempotency_key, sql, sources, output),
        other => Err(bad_input(format!("unknown output format {other}"))),
    }
}

/// Bind `partitionBy` names to the final output schema. Names are exact, including aliases.
pub fn bind_partition_columns(
    requested: &[String],
    output_fields: &[String],
) -> WcolResult<Vec<u32>> {
    let mut indexes = Vec::with_capacity(requested.len());
    for name in requested {
        if name.is_empty() {
            return Err(bad_input("partitionBy name is empty"));
        }
        if indexes.iter().any(|index| {
            output_fields
                .get(*index as usize)
                .is_some_and(|field| field == name)
        }) {
            return Err(bad_input(format!("partitionBy lists {name} twice")));
        }
        let mut found = output_fields
            .iter()
            .enumerate()
            .filter(|(_, field)| *field == name);
        let Some((index, _)) = found.next() else {
            return Err(bad_input(format!(
                "partitionBy {name} is not an output column ({})",
                output_fields.join(", ")
            )));
        };
        if found.next().is_some() {
            return Err(bad_input(format!("output column {name} is ambiguous")));
        }
        indexes
            .push(u32::try_from(index).map_err(|_| bad_input("output column index does not fit"))?);
    }
    Ok(indexes)
}

fn parse_json(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: Vec<NamedObject>,
    output: &Value,
) -> WcolResult<JobRequest> {
    if output.get("partitionBy").is_some() {
        return Err(bad_input("partitionBy is only valid on a parquet sink"));
    }
    let sql = sql.ok_or_else(|| bad_input("json output requires sql"))?;
    let row_cap = match output.get("rowCap") {
        None => 1000,
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(|| bad_input("rowCap must be a whole number, 0 for no cap"))?,
        Some(_) => return Err(bad_input("rowCap must be a whole number, 0 for no cap")),
    };
    Ok(JobRequest::Json {
        idempotency_key,
        sources,
        sql,
        row_cap,
    })
}

fn parse_parquet(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: Vec<NamedObject>,
    output: &Value,
) -> WcolResult<JobRequest> {
    let bucket = required_string(output, "bucket")?;
    let prefix = required_string(output, "prefix")?;
    if prefix.is_empty() {
        return Err(bad_input("output.prefix is empty"));
    }
    // The export is published at `{prefix}/_manifest.json`, and an R2 key holds 1024 bytes.
    let longest = 1024 - "/_manifest.json".len();
    if prefix.len() > longest {
        return Err(bad_input(format!(
            "output.prefix is longer than {longest} bytes"
        )));
    }
    let partition_by = match output.get("partitionBy") {
        None => Vec::new(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| bad_input("partitionBy entries must be strings"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err(bad_input("partitionBy must be an array of column names")),
    };
    let layout = match optional_string(output.get("layout"), "output.layout")?.as_deref() {
        None => None,
        Some("single-file" | "single_file") => Some(OutputLayout::SingleFile),
        Some("partitioned") => Some(OutputLayout::Partitioned),
        Some(_) => {
            return Err(bad_input(
                "output.layout must be single-file or partitioned",
            ))
        }
    };
    let to = ExportTo::Prefix { bucket, prefix };
    export_request(
        idempotency_key,
        sql,
        sources,
        output,
        to,
        partition_by,
        layout,
    )
}

/// `{"format": "iceberg", "iceberg": {"catalog", "namespace", "table"}, "mode": "append"}`: the
/// table is named as a source names one.
fn parse_append(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: Vec<NamedObject>,
    output: &Value,
) -> WcolResult<JobRequest> {
    const FIELDS: [&str; 5] = [
        "format",
        "iceberg",
        "mode",
        "targetFileBytes",
        "targetRowGroupRows",
    ];
    let fields = output.as_object().into_iter().flatten();
    if let Some((field, _)) = fields
        .into_iter()
        .find(|(field, _)| !FIELDS.contains(&field.as_str()))
    {
        return Err(bad_input(format!("an Iceberg output takes no {field}")));
    }
    if output.get("mode").and_then(Value::as_str) != Some("append") {
        return Err(bad_input(
            "output.mode must be \"append\": WCOL does not create, replace or overwrite an \
             Iceberg table",
        ));
    }
    let name = parse_iceberg_name(&output["iceberg"], "output")?;
    let to = ExportTo::Append(name);
    export_request(idempotency_key, sql, sources, output, to, Vec::new(), None)
}

/// An export to `to`, of files sized as `output` asks.
fn export_request(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: Vec<NamedObject>,
    output: &Value,
    to: ExportTo,
    partition_by: Vec<String>,
    layout: Option<OutputLayout>,
) -> WcolResult<JobRequest> {
    if sql.is_none() && sources.len() > 1 {
        return Err(bad_input("an export of several tables needs sql"));
    }
    let defaults = ParquetOutputPolicy::default();
    let target_file_bytes = optional_u64(output.get("targetFileBytes"), "targetFileBytes")?
        .unwrap_or(defaults.target_file_bytes);
    let target_row_group_rows =
        optional_u64(output.get("targetRowGroupRows"), "targetRowGroupRows")?
            .unwrap_or(defaults.target_row_group_rows as u64);
    if target_file_bytes == 0 || target_row_group_rows == 0 {
        return Err(bad_input("parquet sizes must be positive"));
    }
    let target_row_group_rows = u32::try_from(target_row_group_rows)
        .map_err(|_| bad_input("targetRowGroupRows does not fit"))?;
    Ok(JobRequest::Parquet {
        idempotency_key,
        sources,
        sql,
        to,
        partition_by,
        layout,
        target_file_bytes,
        target_row_group_rows,
    })
}

/// Checks the names of a job's tables. A query finds a table by its name in either case of ASCII
/// letters, and names of `#` are the planner's own, a step's table's.
pub fn check_table_names<'a>(names: impl IntoIterator<Item = &'a str>) -> WcolResult<()> {
    let mut seen = BTreeSet::new();
    for name in names {
        if name.is_empty() {
            return Err(bad_input("source table name is empty"));
        }
        if name.starts_with('#') {
            return Err(bad_input(format!(
                "table {name}: a table's name cannot start with #"
            )));
        }
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(bad_input(format!(
                "table {name}: another table's name but for case"
            )));
        }
    }
    Ok(())
}

/// The tables of `sources`, by name.
fn parse_sources(value: Option<&Value>) -> WcolResult<Vec<NamedObject>> {
    let tables = value
        .ok_or_else(|| bad_input("sources is required"))?
        .as_object()
        .filter(|tables| !tables.is_empty())
        .ok_or_else(|| bad_input("sources must be an object of table names"))?;
    check_table_names(tables.keys().map(String::as_str))?;
    let source = |(table, location): (&String, &Value)| {
        let what = format!("sources.{table}");
        Ok(NamedObject {
            table: table.clone(),
            types: parse_types(location.get("types"), &what)?,
            location: match location.get("iceberg") {
                Some(name) => TableLocation::Iceberg(parse_iceberg(name, location, &what)?),
                None => TableLocation::Objects(parse_table_objects(location, &what)?),
            },
        })
    };
    tables.iter().map(source).collect()
}

/// `"types": {"EventDate": "DATE", "EventTime": "TIMESTAMP_S"}`: integer columns read as days
/// since 1970-01-01, or as seconds since 1970-01-01 00:00, as a view's casts would read them.
/// ClickBench's tables so type the integers its Parquet file stores. A CSV file's columns can be
/// typed `VARCHAR`, whatever its samples hold.
fn parse_types(value: Option<&Value>, what: &str) -> WcolResult<Vec<(String, Logical)>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let types = value
        .as_object()
        .ok_or_else(|| bad_input(format!("{what}.types must be an object of column names")))?;
    let typed = |(column, ty): (&String, &Value)| {
        let logical = ty.as_str().and_then(source_type);
        let logical = logical
            .ok_or_else(|| bad_input(format!("{what}.types.{column} must be {SOURCE_TYPES}")))?;
        Ok((column.clone(), logical))
    };
    types.iter().map(typed).collect()
}

/// `{"iceberg": {"catalog": .., "namespace": .. | [.., ..], "table": ..}}`, alone in `source`:
/// the table's own schema types its columns.
fn parse_iceberg(name: &Value, source: &Value, what: &str) -> WcolResult<IcebergName> {
    if source.as_object().is_none_or(|fields| fields.len() != 1) {
        return Err(bad_input(format!("{what} takes iceberg and nothing else")));
    }
    parse_iceberg_name(name, what)
}

/// `{"catalog": .., "namespace": .. | [.., ..], "table": ..}`, of `what`'s `iceberg`.
fn parse_iceberg_name(name: &Value, what: &str) -> WcolResult<IcebergName> {
    let text = |value: &Value, field: &str| {
        let text = value.as_str().filter(|text| !text.is_empty());
        text.map(str::to_owned)
            .ok_or_else(|| bad_input(format!("{what}.iceberg.{field} is required")))
    };
    // Both are parts of a URL of the catalog, which these would make another of.
    let name_in_url = |value: &Value, field: &str| match text(value, field)?.as_str() {
        dots @ ("." | "..") => Err(bad_input(format!(
            "{what}.iceberg.{field} cannot be {dots}"
        ))),
        name => Ok(name.to_owned()),
    };
    let namespace = match &name["namespace"] {
        Value::Array(levels) if !levels.is_empty() => levels
            .iter()
            .map(|level| name_in_url(level, "namespace"))
            .collect::<Result<_, _>>()?,
        level => vec![name_in_url(level, "namespace")?],
    };
    Ok(IcebergName {
        catalog: text(&name["catalog"], "catalog")?,
        namespace,
        table: name_in_url(&name["table"], "table")?,
    })
}

/// The types a source's `types` may name.
pub const SOURCE_TYPES: &str = "DATE, TIMESTAMP_S or VARCHAR";

/// The type a source's `types` names: one of [`SOURCE_TYPES`].
pub fn source_type(name: &str) -> Option<Logical> {
    match name {
        "DATE" => Some(Logical::Date),
        "TIMESTAMP_S" => Some(Logical::Timestamp {
            unit: TimeUnit::Seconds,
            utc: false,
        }),
        "VARCHAR" => Some(Logical::String),
        _ => None,
    }
}

/// `{bucket, key}`, `{key: url}`, `{bucket, keys: [...]}`, or `{keys: [url, ...]}`.
fn parse_table_objects(value: &Value, what: &str) -> WcolResult<Vec<ObjectLocation>> {
    let Some(keys) = value.get("keys") else {
        return Ok(vec![parse_object(value, what)?]);
    };
    if value.get("key").is_some() {
        return Err(bad_input(format!("{what} takes key or keys, not both")));
    }
    let keys = keys
        .as_array()
        .filter(|keys| !keys.is_empty())
        .ok_or_else(|| bad_input(format!("{what}.keys must be a non-empty list")))?;
    let mut locations = Vec::with_capacity(keys.len());
    for key in keys {
        let object = match value.get("bucket") {
            Some(bucket) => serde_json::json!({ "bucket": bucket, "key": key }),
            None => serde_json::json!({ "key": key }),
        };
        let location = parse_object(&object, &format!("{what}.keys"))?;
        if locations.contains(&location) {
            return Err(bad_input(format!("{what}.keys lists {key} twice")));
        }
        locations.push(location);
    }
    Ok(locations)
}

/// `"rowGroups": [start, end]`, half-open and non-empty.
fn parse_object(value: &Value, what: &str) -> WcolResult<ObjectLocation> {
    let obj = value
        .as_object()
        .ok_or_else(|| bad_input(format!("{what} must be an object")))?;
    let key = obj
        .get("key")
        .and_then(Value::as_str)
        .ok_or_else(|| bad_input(format!("{what}.key is required")))?;
    if key.is_empty() || key.contains('*') || key.ends_with('/') {
        return Err(bad_input(format!(
            "{what}.key must be one object, not a prefix or glob"
        )));
    }
    match obj.get("bucket").and_then(Value::as_str) {
        None => {
            if !(key.starts_with("https://") || key.starts_with("http://")) {
                return Err(bad_input(format!(
                    "{what} needs a bucket or an http(s) url"
                )));
            }
            Ok(ObjectLocation::Url(key.to_string()))
        }
        Some("") => Err(bad_input(format!("{what}.bucket is empty"))),
        Some(bucket) => Ok(ObjectLocation::Bucket {
            bucket: bucket.to_string(),
            key: key.to_string(),
        }),
    }
}

fn optional_string(value: Option<&Value>, name: &str) -> WcolResult<Option<String>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Ok(Some(text.clone())),
        Some(_) => Err(bad_input(format!("{name} must be a string"))),
    }
}

fn required_string(value: &Value, name: &str) -> WcolResult<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty() || name == "prefix")
        .map(str::to_string)
        .ok_or_else(|| bad_input(format!("output.{name} is required")))
}

fn optional_u64(value: Option<&Value>, name: &str) -> WcolResult<Option<u64>> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(number)) => number
            .as_u64()
            .map(Some)
            .ok_or_else(|| bad_input(format!("{name} must be a positive integer"))),
        Some(_) => Err(bad_input(format!("{name} must be a positive integer"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_data::error::ErrorClass;

    /// The request of `body`, or why it is not one: always its sender's to change.
    fn parse_job_request(body: &str) -> Result<JobRequest, String> {
        let job = parse_job(body).map_err(|err| {
            assert_eq!(err.class(), ErrorClass::BadInput, "{err}");
            err.as_str().to_owned()
        })?;
        Ok(job.request)
    }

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
    fn an_iceberg_output_is_an_append_and_nothing_else() {
        let request = |output: &str| {
            let body = format!(
                r#"{{"sources": {{"t": {{"bucket": "output", "key": "t.parquet"}}}}, "output": {output}}}"#
            );
            parse_job_request(&body)
        };
        let table = r#""iceberg": {"catalog": "c", "namespace": "db", "table": "t"}"#;
        let append = format!(r#"{{"format": "iceberg", {table}, "mode": "append"}}"#);
        assert!(matches!(
            request(&append).unwrap(),
            JobRequest::Parquet {
                to: ExportTo::Append(_),
                ..
            }
        ));
        for (more, why) in [
            ("", "output.mode must be"),
            (r#", "mode": "overwrite""#, "output.mode must be"),
            (r#", "mode": "append", "prefix": "p/""#, "takes no prefix"),
            (
                r#", "mode": "append", "partitionBy": ["a"]"#,
                "takes no partitionBy",
            ),
        ] {
            let output = format!(r#"{{"format": "iceberg", {table}{more}}}"#);
            let error = request(&output).unwrap_err();
            assert!(error.contains(why), "{error}");
        }
    }

    #[test]
    fn parquet_request_binds_the_output_alias() {
        let job = parse_job_request(hits()).unwrap();
        let fields = vec!["Day".into(), "UserID".into()];
        assert_eq!(job.bind_partition_by(&fields).unwrap(), vec![0]);
        let err = job.bind_partition_by(&["UserID".into()]).unwrap_err();
        assert_eq!(err.class(), ErrorClass::BadInput);
        assert!(err.as_str().contains("not an output column"), "{err}");
        assert_eq!(job.idempotency_key(), Some("client-token"));
    }

    #[test]
    fn request_shape_rejections() {
        assert!(parse_job_request(r#"{"sources":{"hits":{"bucket":"in","key":"hits/*"}},"output":{"format":"parquet","bucket":"out","prefix":"hits/"}}"#).is_err());
        assert!(parse_job_request(r#"{"output":{"format":"concat","bucket":"out","key":"merged.parquet"},"inputs":[{"bucket":"out","key":"a.parquet"}]}"#).is_err());
    }

    #[test]
    fn a_job_may_name_several_tables() {
        let body = |tables: &[&str], rest: &str| {
            let source =
                |name: &&str| format!(r#""{name}":{{"bucket":"b","key":"{name}.parquet"}}"#);
            let sources: Vec<String> = tables.iter().map(source).collect();
            parse_job_request(&format!(
                r#"{{"sources":{{{}}},{rest}}}"#,
                sources.join(",")
            ))
        };
        let json = r#""sql":"select 1","output":{"format":"json"}"#;
        let job = body(&["orders", "customer"], json).unwrap();
        let names: Vec<_> = job.sources().iter().map(|source| &source.table).collect();
        assert_eq!(names, ["customer", "orders"]);
        for (tables, why) in [
            (&["orders", "Orders"][..], "but for case"),
            (&["#0"][..], "cannot start with #"),
            (&[][..], "sources must be"),
        ] {
            let err = body(tables, json).unwrap_err();
            assert!(err.contains(why), "{tables:?}: {err}");
        }
        let export = r#""output":{"format":"parquet","bucket":"out","prefix":"p/"}"#;
        assert!(body(&["a"], export).is_ok());
        let err = body(&["a", "b"], export).unwrap_err();
        assert!(err.contains("needs sql"), "{err}");
        let model = r#""sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT x FROM a""#;
        let err = body(&["a", "b"], model).unwrap_err();
        assert!(err.contains("one source table"), "{err}");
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
                JobRequest::Parquet { mut sources, .. } => sources.remove(0).types,
                _ => panic!("a parquet job"),
            })
        };
        let seconds = Logical::Timestamp {
            unit: TimeUnit::Seconds,
            utc: false,
        };
        assert_eq!(
            typed(r#"{"d": "DATE", "s": "VARCHAR", "t": "TIMESTAMP_S"}"#).unwrap(),
            [
                ("d".into(), Logical::Date),
                ("s".into(), Logical::String),
                ("t".into(), seconds)
            ]
        );
        let err = typed(r#"{"t": "TIMESTAMP"}"#).unwrap_err();
        assert!(err.contains("types.t must be DATE, TIMESTAMP_S or VARCHAR"));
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
        let JobRequest::Json { sources, .. } = parse_job_request(&body(
            r#"{"bucket":"b","keys":["p/0.parquet","p/1.parquet"]}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            sources[0].location,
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
        let JobRequest::Json { sources, .. } = parse_job_request(&body(
            r#"{"keys":["https://data.example/a.parquet","http://data.example/b.parquet"]}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            sources[0].location,
            TableLocation::Objects(vec![
                ObjectLocation::Url("https://data.example/a.parquet".into()),
                ObjectLocation::Url("http://data.example/b.parquet".into()),
            ])
        );
        let JobRequest::Json { sources, .. } = parse_job_request(&body(
            r#"{"iceberg":{"catalog":"c","namespace":["a","b"],"table":"t"}}"#,
        ))
        .unwrap() else {
            panic!("not json");
        };
        assert_eq!(
            sources[0].location,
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
            r#"{"iceberg":{"catalog":"c","namespace":"..","table":"t"}}"#,
            r#"{"iceberg":{"catalog":"c","namespace":["a","."],"table":"t"}}"#,
            r#"{"iceberg":{"catalog":"c","namespace":"a","table":".."}}"#,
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
