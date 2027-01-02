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

use crate::plan::output_plan::{TARGET_FILE_BYTES, TARGET_ROW_GROUP_ROWS};
use crate::plan::sql_parser::{
    bind, inline, parse_statement, sql_reads_clock, unnest, KMeansOptions, Names, Statement,
};

pub use crate::plan::sql_parser::{at_home, Dialect, JobTime, Params, Sql, Value as ParamValue};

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
    /// So many files, or a table in memory as one, that the host holds and opens itself. No
    /// request can ask for them: [`parse_job`] never makes one.
    Host { files: usize },
}

/// Where an export's Parquet files go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExportTo {
    /// Under `prefix` of `bucket`, named by a manifest published there.
    Prefix { bucket: String, prefix: String },
    /// Into an Iceberg table's own location, appended to it by a commit to its catalog.
    Append(IcebergName),
    /// Where the host that runs the job puts them. No request can ask for it: [`parse_job`]
    /// never makes one.
    Host,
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
        files: ExportFiles,
        target_file_bytes: u64,
        target_row_group_rows: u32,
    },
}

/// The files an export asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExportFiles {
    /// As many as the planner chooses.
    Planned,
    /// One, whatever the query.
    Single,
    /// One for each task that writes.
    Partitioned,
    /// One or more for each value of the output columns so named (`partitionBy`), of each task.
    By(Vec<String>),
}

/// A job: what it asks for, and its hints to the planner.
#[derive(Clone, Debug, PartialEq)]
pub struct Job {
    pub request: JobRequest,
    /// Its SQL's.
    pub dialect: Dialect,
    /// The catalog and schema that its SQL's tables are all in, each table listed by its name there
    /// ([`at_home`]): the SQL may then say as much of that as it likes. Empty where a table is
    /// named as it is listed. No request can ask for it.
    pub home: Vec<String>,
    /// When it was accepted, which is what its SQL reads the clock as in every graph of every
    /// attempt. A query that does is refused without it.
    pub now: Option<JobTime>,
    /// The values its SQL's parameters stand for: `None` where the host takes none, and no request
    /// can give any.
    pub params: Option<Params>,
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
    /// `false` writes no group to R2: a plan that groups on reducers, which may need to, is refused.
    pub group_spill: Option<bool>,
    pub target_group_bytes: Option<u64>,
    pub hash_reducers: Option<u32>,
    /// The reducers the host would run where the job fixes none, or fewer where a scan has too few
    /// output streams for as many. No field of a job's body: a host says it.
    pub preferred_reducers: Option<u32>,
    /// The most reducers the host runs for one aggregate, whoever counts them. A host's too.
    pub host_reducers: Option<u32>,
    /// The memory the host runs each graph within, every task's floor reserved at once.
    pub memory_bytes: Option<u64>,
    /// What waiting for one more graph is worth to the host, in rows sent to a join: unset, more
    /// than any it would spare. A host says it where nothing its graphs read is over a network.
    pub graph_rows: Option<u64>,
    /// The threads the host runs a graph's tasks on together (none: it does not say).
    pub threads: Option<u32>,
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

impl Job {
    /// `text`, SQL of its request.
    pub fn written<'a>(&'a self, text: &'a str) -> Sql<'a> {
        Sql {
            text,
            dialect: self.dialect,
            home: &self.home,
            now: self.now,
            params: self.params.as_ref(),
        }
    }

    /// Whether its SQL reads the clock, or may: a column too can have such a name.
    pub fn reads_clock(&self) -> WcolResult<bool> {
        Ok(match self.request.sql() {
            Some(sql) => sql_reads_clock(sql, bind(self.written(sql), &Names::default())?)?,
            None => false,
        })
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
}

/// Parse a `POST /jobs` body.
pub fn parse_job(body: &str) -> WcolResult<Job> {
    let value: Value =
        serde_json::from_str(body).map_err(|err| bad_input(format!("job json: {err}")))?;
    Ok(Job {
        request: parse_request(&value)?,
        dialect: Dialect::default(),
        home: Vec::new(),
        now: parse_now(value.get("now"))?,
        params: None,
        hints: parse_hints(&value)?,
    })
}

/// The instant in a job body's `"now"`.
fn parse_now(now: Option<&Value>) -> WcolResult<Option<JobTime>> {
    let now = match now {
        None | Some(Value::Null) => return Ok(None),
        Some(now) => now.as_i64().and_then(JobTime::of_micros),
    };
    now.map(Some).ok_or_else(|| {
        bad_input("now must be whole microseconds from 1970-01-01 in UTC, of the years 1 to 9999")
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
        preferred_reducers: None,
        host_reducers: None,
        memory_bytes: count("memoryBytes")?,
        graph_rows: None,
        threads: None,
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
            // Classed and worded as a query the parser stops at is (`parse_arranged`).
        } = parse_statement(sql_text)?
        {
            if obj.get("output").is_some() {
                return Err(bad_input("CREATE MODEL does not take an output sink"));
            }
            let [source] = <[NamedObject; 1]>::try_from(sources)
                .map_err(|_| bad_input("CREATE MODEL reads one source table"))?;
            // A query the planner does not read is refused as planning refuses it.
            if let Ok((query, _)) =
                unnest(*query, &[], &names).and_then(|query| inline(&query, &[]))
            {
                if let Some(table) = (query.from.table())
                    .filter(|table| !table.0.eq_ignore_ascii_case(&source.table))
                {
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
pub(crate) fn bind_partition_columns(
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
    let layout = optional_string(output.get("layout"), "output.layout")?;
    let files =
        match (layout.as_deref(), partition_by.is_empty()) {
            (None, true) => ExportFiles::Planned,
            (Some("single-file" | "single_file"), true) => ExportFiles::Single,
            (Some("single-file" | "single_file"), false) => return Err(bad_input(
                "output.layout single-file writes one file, and partitionBy at least one for each \
                 value: a job takes one of the two",
            )),
            (Some("partitioned"), true) => ExportFiles::Partitioned,
            (None | Some("partitioned"), false) => ExportFiles::By(partition_by),
            (Some(_), _) => {
                return Err(bad_input(
                    "output.layout must be single-file or partitioned",
                ))
            }
        };
    let to = ExportTo::Prefix { bucket, prefix };
    export_request(idempotency_key, sql, sources, output, to, files)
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
    export_request(
        idempotency_key,
        sql,
        sources,
        output,
        to,
        ExportFiles::Partitioned,
    )
}

/// An export to `to`, of files sized as `output` asks.
fn export_request(
    idempotency_key: Option<String>,
    sql: Option<String>,
    sources: Vec<NamedObject>,
    output: &Value,
    to: ExportTo,
    files: ExportFiles,
) -> WcolResult<JobRequest> {
    if sql.is_none() && sources.len() > 1 {
        return Err(bad_input("an export of several tables needs sql"));
    }
    let target_file_bytes = optional_u64(output.get("targetFileBytes"), "targetFileBytes")?
        .unwrap_or(TARGET_FILE_BYTES);
    let target_row_group_rows =
        optional_u64(output.get("targetRowGroupRows"), "targetRowGroupRows")?
            .unwrap_or(u64::from(TARGET_ROW_GROUP_ROWS));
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
        files,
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
    let mut listed = BTreeSet::new();
    for key in keys {
        let object = match value.get("bucket") {
            Some(bucket) => serde_json::json!({ "bucket": bucket, "key": key }),
            None => serde_json::json!({ "key": key }),
        };
        let location = parse_object(&object, &format!("{what}.keys"))?;
        if !listed.insert(key.as_str()) {
            return Err(bad_input(format!("{what}.keys lists {key} twice")));
        }
        locations.push(location);
    }
    Ok(locations)
}

/// One object, `{"bucket":..,"key":..}`, or `{"key":..}` of an http(s) URL; `what` names it.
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
mod tests;
