use super::*;
use wcol_data::error::ErrorClass;

/// The request of `body`, or why it is not one: its sender's to change, but for a statement the
/// SQL parser does not read
/// ([`a_statement_the_parser_does_not_read_is_refused_and_one_no_sql_reads_is_bad_input`]).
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
    let JobRequest::Parquet {
        files: ExportFiles::By(by),
        ..
    } = &job
    else {
        panic!("{job:?}");
    };
    let fields = ["Day".into(), "UserID".into()];
    assert_eq!(bind_partition_columns(by, &fields).unwrap(), vec![0]);
    let err = bind_partition_columns(by, &["UserID".into()]).unwrap_err();
    assert_eq!(err.class(), ErrorClass::BadInput);
    assert!(err.as_str().contains("not an output column"), "{err}");
    let key = parse_job(hits()).unwrap().idempotency_key;
    assert_eq!(key.as_deref(), Some("client-token"));
}

#[test]
fn request_shape_rejections() {
    assert!(parse_job_request(r#"{"sources":{"hits":{"bucket":"in","key":"hits/*"}},"output":{"format":"parquet","bucket":"out","prefix":"hits/"}}"#).is_err());
    assert!(parse_job_request(r#"{"output":{"format":"concat","bucket":"out","key":"merged.parquet"},"inputs":[{"bucket":"out","key":"a.parquet"}]}"#).is_err());
}

#[test]
fn a_job_may_name_several_tables() {
    let body = |tables: &[&str], rest: &str| {
        let source = |name: &&str| format!(r#""{name}":{{"bucket":"b","key":"{name}.parquet"}}"#);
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

/// One class and wording for SQL the parser stops at, in a job's request as in its planning:
/// refused where it may be SQL, and the request's where no SQL reads so.
#[test]
fn a_statement_the_parser_does_not_read_is_refused_and_one_no_sql_reads_is_bad_input() {
    let said = |sql: &str| {
        let body = format!(
            r#"{{"sources": {{"a": {{"bucket": "in", "key": "a.parquet"}}}}, "sql": "{sql}"}}"#
        );
        let error = parse_job(&body).map(|job| job.request).unwrap_err();
        (error.class(), error.as_str().to_owned())
    };
    let refused = "sql is not supported by the planner: unexpected token at 7";
    assert_eq!(
        said("CREATE TABLE t AS SELECT x FROM a"),
        (ErrorClass::Refused, refused.to_owned())
    );
    let invalid = "invalid sql: unterminated string literal at 37";
    assert_eq!(
        said("CREATE MODEL m OPTIONS (model_type = 'kmeans) AS SELECT x FROM a"),
        (ErrorClass::BadInput, invalid.to_owned())
    );
}

#[test]
fn a_layout_it_does_not_know_is_rejected() {
    let body = |layout: &str| {
        hits().replace(
            r#""bucket": "out""#,
            &format!(r#""bucket": "out", "layout": {layout}"#),
        )
    };
    let files = |body: &str| match parse_job_request(body).unwrap() {
        JobRequest::Parquet { files, .. } => files,
        other => panic!("{other:?}"),
    };
    let unsplit = |body: String| body.replace(r#""partitionBy": ["Day"]"#, r#""partitionBy": []"#);
    let day = || ExportFiles::By(vec!["Day".into()]);
    assert_eq!(files(hits()), day());
    assert_eq!(files(&body(r#""partitioned""#)), day());
    assert_eq!(files(&unsplit(hits().into())), ExportFiles::Planned);
    for (layout, asked) in [
        (r#""single-file""#, ExportFiles::Single),
        (r#""partitioned""#, ExportFiles::Partitioned),
    ] {
        assert_eq!(files(&unsplit(body(layout))), asked);
    }
    // One file cannot be one for each value.
    let both = parse_job_request(&body(r#""single-file""#)).unwrap_err();
    assert!(
        both.contains("single-file") && both.contains("partitionBy"),
        "{both}"
    );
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
          "sql":"CREATE MODEL customer_segments OPTIONS (model_type='kmeans', num_clusters=12) AS SELECT income, spending FROM Customers WHERE income > 0"
        }"#;
    let JobRequest::CreateModel {
        name,
        options,
        source,
        query_sql,
    } = parse_job_request(body).unwrap()
    else {
        panic!("expected create model request");
    };
    assert_eq!(name, "customer_segments");
    assert_eq!(options.clusters, 12);
    assert_eq!(source.table, "customers");
    assert!(query_sql.starts_with("SELECT"));
    let bad = body.replace("FROM Customers", "FROM missing");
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
