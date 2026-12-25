use super::*;
use crate::plan::job::parse_hints;
use wcol_data::error::ErrorClass;

pub(super) fn hint(config: &mut PhysicalPlannerConfig, body: &str) -> WcolResult<()> {
    let hints = parse_hints(&serde_json::from_str(body).unwrap())?;
    apply_planner_hints(config, &hints);
    Ok(())
}

fn hinted(body: &str) -> WcolResult<crate::plan::physical_plan::HashAggregateConfig> {
    let mut config = PhysicalPlannerConfig::default();
    hint(&mut config, body)?;
    Ok(config.hash_aggregate)
}

fn spill_after(body: &str) -> bool {
    hinted(body).unwrap().group_spill_enabled
}

/// Without the `kmeans` feature, CREATE MODEL is refused at planning, saying why.
#[cfg(not(feature = "kmeans"))]
#[test]
fn create_model_without_kmeans_is_refused() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t"}"#;
    let (job, _) = job_sources(body).unwrap();
    let Err(error) = plan_job(&job, &[], 4, 1024, None, None) else {
        panic!("CREATE MODEL planned without the kmeans feature");
    };
    assert_eq!(error.class(), ErrorClass::Refused);
    assert!(error.to_string().contains("kmeans feature"), "{error}");
}

/// A host's zero bytes per node is refused, whether the wire or a caller hands it over; before a
/// hash-reducer override the wire's zero leaves it out.
#[test]
fn zero_bytes_per_node_is_refused_unless_the_wire_omits_it() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT 1 FROM t","output":{"format":"json"}}"#;
    let (job, _) = job_sources(body).unwrap();
    let refused = |planned: WcolResult<()>| {
        let error = planned.unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput);
        assert_eq!(error.as_str(), "min_bytes_per_node must be at least 1");
    };
    refused(plan_job(&job, &[], 4, 1024, Some(0), None).map(drop));

    // No steps; 4 nodes, 1024 rows a batch, the job; no footers, Iceberg tables or append.
    let mut request = [0u32, 4, 1024, body.len() as u32]
        .map(u32::to_le_bytes)
        .concat();
    request.extend_from_slice(body.as_bytes());
    request.extend_from_slice(&[0; 12]);
    let with = |trailer: &[u32]| {
        let trailer = trailer.iter().flat_map(|field| field.to_le_bytes());
        let request: Vec<u8> = request.iter().copied().chain(trailer).collect();
        plan_job_wire(&request).map(drop)
    };
    refused(with(&[0]));
    let omitted = with(&[0, 2]).unwrap_err();
    assert_eq!(
        omitted.as_str(),
        "fewer files than the job has source objects"
    );
}

#[test]
fn group_spill_defaults_on_and_job_can_turn_it_off() {
    assert!(spill_after(r#"{"sql":"SELECT 1"}"#));
    assert!(spill_after(r#"{"groupSpill":true}"#));
    assert!(!spill_after(r#"{"groupSpill":false}"#));
}

#[test]
fn a_mistyped_hint_is_refused_by_name() {
    for (field, value) in [
        ("groupSpill", r#""false""#),
        ("targetGroupBytes", "1.5"),
        ("hashReducers", r#""8""#),
        ("hashReducers", "4294967304"),
        ("memoryBytes", "-1"),
        ("fingerprintRows", r#""all""#),
    ] {
        let error = hinted(&format!(r#"{{"{field}":{value}}}"#)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::BadInput, "{field}: {value}");
        assert!(error.as_str().contains(field), "{field}: {value}: {error}");
    }
    let unset = r#"{"groupSpill":null,"targetGroupBytes":null,"hashReducers":0}"#;
    assert_eq!(hinted(unset), hinted("{}"));
}

#[test]
fn a_native_host_sizes_its_reducers_tables_unless_the_job_fixes_their_target() {
    let tables = |body: &str| hinted(body).unwrap().tables;
    assert_eq!(tables(r#"{"sql":"SELECT 1"}"#), Tables::Planned);
    assert_eq!(tables(r#"{"host":"native"}"#), Tables::HostShare);
    let fixed = r#"{"host":"native","targetGroupBytes":2048}"#;
    assert_eq!(tables(fixed), Tables::Planned);
}

#[test]
fn a_native_host_reads_one_buffer_ahead() {
    let window = |body: &str| {
        let mut config = PhysicalPlannerConfig::default();
        hint(&mut config, body).unwrap();
        (config.fetch_depth, config.reads_ahead)
    };
    assert_eq!(window(r#"{"sql":"SELECT 1"}"#), (8, None));
    assert_eq!(
        window(r#"{"host":"native"}"#),
        (NATIVE_FETCH_DEPTH, Some(NATIVE_READS_AHEAD))
    );
}

#[test]
fn a_hosts_memory_sizes_the_plan_to_it() {
    let config = |body: &str| {
        let mut config = PhysicalPlannerConfig::for_coordinator(4);
        hint(&mut config, body).unwrap();
        config
    };
    let mut within = PhysicalPlannerConfig::for_coordinator(4);
    within.within(256 << 20);
    assert_eq!(config(r#"{"memoryBytes":268435456}"#), within);
    let unbounded = PhysicalPlannerConfig::for_coordinator(4);
    assert_eq!(config(r#"{"sql":"SELECT 1"}"#), unbounded);
    assert_eq!(config(r#"{"memoryBytes":0}"#), unbounded);
}

#[test]
fn a_job_says_how_few_rows_a_fingerprint_query_may_read() {
    use crate::plan::physical_plan::FINGERPRINT_ROWS;
    let fewest = |body: &str| {
        let mut config = PhysicalPlannerConfig::default();
        hint(&mut config, body).unwrap();
        config.fingerprint_rows
    };
    assert_eq!(fewest(r#"{"sql":"SELECT 1"}"#), FINGERPRINT_ROWS);
    assert_eq!(fewest(r#"{"fingerprintRows":0}"#), FINGERPRINT_ROWS);
    assert_eq!(fewest(r#"{"fingerprintRows":1}"#), 1);
}

/// SQL that does not parse is refused where it stops, whether the job is planned or its
/// answer typed.
#[cfg(feature = "native")]
#[test]
fn typing_an_answer_refuses_sql_that_does_not_parse_as_planning_does() {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT FROM t","output":{"format":"json"}}"#;
    let footer = Plan {
        rows: 0,
        leaves: Vec::new(),
        field_ids: Vec::new(),
        row_groups: Vec::new(),
        deleted: Vec::new(),
        chunks: Vec::new(),
        min_bytes: Vec::new(),
        max_bytes: Vec::new(),
    };
    let host = PlanRequest {
        max_nodes: 1,
        batch_rows: 1024,
        job: job_sources(body).unwrap().0,
        files: vec![TableFile::Parquet(Arc::new(footer))],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let typed = answer_types(&host, &[]).unwrap_err();
    assert_eq!(typed.class(), ErrorClass::Refused);
    assert!(typed.as_str().ends_with(" at 7"), "{typed}");
    assert_eq!(Some(typed), plan_rows(&host, &[]).err());
}

#[test]
fn a_json_root_caps_its_fetch() {
    let capped = |mut steps: Vec<CoordinatorStep>| {
        cap_steps(&mut steps, 11);
        steps
    };
    let limited = capped(vec![CoordinatorStep::Limit {
        skip: 3,
        fetch: Some(100),
    }]);
    assert_eq!(
        limited,
        vec![CoordinatorStep::Limit {
            skip: 3,
            fetch: Some(11)
        }]
    );
    let unlimited = capped(vec![CoordinatorStep::Project(vec![1, 0])]);
    assert_eq!(
        unlimited,
        vec![
            CoordinatorStep::Project(vec![1, 0]),
            CoordinatorStep::Limit {
                skip: 0,
                fetch: Some(11)
            }
        ]
    );
}
