use super::*;
use clap::Parser;

const PROFILE: VerifyProfile = VerifyProfile::GlobalRuntimeFilterOff;
const PROBE: &str = "runtime-filter/runtime_filter_profile_probe";
const PLAIN: &str = "runtime-filter/runtime_filter_inner_join_selective";

fn regexes() -> (Regex, Regex) {
    (
        Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap(),
        Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap(),
    )
}

fn script_conflicts(source: &str) -> Vec<String> {
    let (meta, marker) = regexes();
    let definition = crate::parser::extract_case_source_definition(source, &meta, &marker).unwrap();
    conflicts(PROFILE, &definition.steps)
}

/// Resolves members of the checked-in corpus the way an invocation does.
fn resolve(cases: &str) -> Result<Applicable> {
    let (meta, marker) = regexes();
    let root = crate::config::resolve_repo_root().unwrap();
    let suites = crate::config::build_suite_configs(&root).unwrap();
    let cli = Cli::parse_from([
        "novarocks-sql-test",
        "--suite",
        "runtime-filter,limit",
        "--only",
        cases,
    ]);
    let names = ["runtime-filter".to_owned(), "limit".to_owned()];
    let sources = crate::fixture_context::selected_sources(&cli, &root, &names, &suites).unwrap();
    let selected = crate::fixture_context::filter_selected_sources(
        &cli, &sources, &suites, None, &meta, &marker,
    )
    .unwrap();
    Applicable::resolve(PROFILE, &selected, &suites, &meta, &marker)
}

#[test]
fn a_script_that_controls_the_switch_is_not_comparable() {
    for (sql, reason) in [
        (
            "SET SESSION enable_dynamic_filtering = true;",
            "sets enable_dynamic_filtering itself",
        ),
        (
            "SELECT 1; SET SESSION ENABLE_DYNAMIC_FILTERING = false;",
            "sets enable_dynamic_filtering itself",
        ),
        (
            "RESET SESSION enable_dynamic_filtering;",
            "names enable_dynamic_filtering",
        ),
        (
            "WITH SESSION enable_dynamic_filtering = true SELECT * FROM ${case_db}.t;",
            "sets enable_dynamic_filtering itself",
        ),
        (
            "EXPLAIN WITH SESSION enable_dynamic_filtering = true SELECT 1;",
            "sets enable_dynamic_filtering itself",
        ),
        (
            "SET SESSION novarocks_disable_optimizer_rules = 'JoinReorder,RuntimeFilterPushDown';",
            "disables RuntimeFilterPushDown itself",
        ),
        (
            "EXECUTE IMMEDIATE 'SET SESSION enable_dynamic_filtering = true';",
            "names enable_dynamic_filtering",
        ),
        (
            "shell: trino --session enable_dynamic_filtering=true",
            "names enable_dynamic_filtering",
        ),
        (
            "-- @explain_contains=producer binding\nSELECT 1;",
            "asserts runtime filter text",
        ),
        (
            "-- @result_not_contains=RuntimeFilterApply:\nEXPLAIN ANALYZE SELECT 1;",
            "asserts runtime filter text",
        ),
        (
            "-- @expect_runtime_filter_available=available\nSELECT 1;",
            "asserts runtime filter facts",
        ),
    ] {
        let found = script_conflicts(sql);
        assert!(
            matches!(found.as_slice(), [only] if only.contains(reason)),
            "{sql}: {found:?}"
        );
    }
}

#[test]
fn unrelated_settings_and_text_stay_comparable() {
    for sql in [
        "SET SESSION join_distribution_type = 'BROADCAST';",
        "SET SESSION novarocks_global_runtime_filter_build_max_size = 1;",
        "SET SESSION novarocks_disable_optimizer_rules = 'JoinReorder';",
        "SELECT 'enable_dynamic_filtering' AS name;",
        "-- @explain_contains=HASH JOIN (BROADCAST\nSELECT 1;",
        "SELEC deliberate syntax error;",
    ] {
        assert_eq!(script_conflicts(sql), Vec::<String>::new(), "{sql}");
    }
}

#[test]
fn both_sides_receive_the_declared_members_and_the_rest_is_listed() {
    let applicable = resolve(
        "runtime_filter_profile_probe,runtime_filter_inner_join_selective,runtime_filter_inner_join_build_predicate,runtime_filter_inner_join",
    )
    .unwrap();
    assert_eq!(
        applicable.members,
        BTreeSet::from([
            PROBE.to_owned(),
            PLAIN.to_owned(),
            "runtime-filter/runtime_filter_inner_join_build_predicate".to_owned(),
        ])
    );
    assert_eq!(applicable.observations, BTreeSet::from([PROBE.to_owned()]));
    assert_eq!(
        applicable.excluded["runtime-filter/runtime_filter_inner_join"],
        ["suite.toml does not declare it for global-runtime-filter-off"]
    );
}

#[test]
fn a_comparison_without_its_observation_or_members_is_refused() {
    let error = resolve("runtime_filter_inner_join_selective").unwrap_err();
    assert!(
        error.to_string().contains(
            "needs its observation case runtime-filter/runtime_filter_profile_probe: it is not selected"
        ),
        "{error}"
    );
    let error = resolve("runtime_filter_inner_join").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no selected case can be compared")
            && error.to_string().contains("does not declare it"),
        "{error}"
    );
}

#[test]
fn only_the_variant_changes_the_setting_and_an_ordinary_run_has_no_side() {
    let cli = Cli::parse_from([
        "novarocks-sql-test",
        "--suite",
        "runtime-filter",
        "--only",
        "runtime_filter_profile_probe",
        "--verify-profile",
        "global-runtime-filter-off",
        "--write-actual-dir",
        "actual",
    ]);
    let members = BTreeSet::from([PROBE.to_owned()]);
    let read = "SHOW SESSION LIKE 'enable_dynamic_filtering'";
    for (side, name, session) in [
        (Side::Baseline(PROFILE), "baseline", vec![read]),
        (
            Side::Variant(PROFILE),
            "global-runtime-filter-off",
            vec!["SET SESSION enable_dynamic_filtering = false", read],
        ),
    ] {
        let run = side.invocation(&cli, &members, Some(Path::new("side.jsonl")));
        assert_eq!(run.target_session_sql, session);
        assert_eq!(run.member, [format!("sql-case:{PROBE}")]);
        assert_eq!((run.suite, run.only), (None, None));
        assert_eq!(run.results_file.as_deref(), Some("side.jsonl"));
        assert_eq!(run.write_actual_dir, Some(format!("actual/{name}")));
        // A side never starts another comparison.
        assert_eq!(run.verify_profile, None);
        assert_eq!(side.record()["side"], name);
    }
    let ordinary = Cli::parse_from(["novarocks-sql-test", "--suite", "runtime-filter"]);
    assert_eq!(
        (ordinary.verify_profile, ordinary.profile_side),
        (None, None)
    );
}

fn probe_case(result_steps: usize) -> SqlCase {
    let step = |query_number: usize, sql: &str| SqlStep {
        query_number,
        sql: sql.to_owned(),
        meta: QueryMeta::default(),
    };
    SqlCase {
        expected_variables: Default::default(),
        namespace_rewrites: Default::default(),
        auto_db: String::new(),
        source_file: PathBuf::new(),
        case_id: "probe".to_owned(),
        steps: [step(1, "SET SESSION join_distribution_type = 'BROADCAST'")]
            .into_iter()
            .chain((0..result_steps).map(|index| step(index + 2, "SELECT 1")))
            .collect(),
        case_dbs: Vec::new(),
        sequential: false,
    }
}

#[test]
fn only_a_profile_run_observes_the_single_query_of_the_declared_case() {
    let manifest = SuiteManifest::parse(
        "[profiles.global-runtime-filter-off]\ncases = ['other']\nobservation = 'probe'",
    )
    .unwrap();
    let observed = |side, mut case: SqlCase| {
        request_observation(side, &manifest, &mut case).map(|()| {
            case.steps
                .iter()
                .filter(|step| step.meta.query_lifecycle_structured_assertion.is_some())
                .map(|step| step.query_number)
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(observed(None, probe_case(1)).unwrap(), Vec::<usize>::new());
    for side in [Side::Baseline(PROFILE), Side::Variant(PROFILE)] {
        assert_eq!(observed(Some(side), probe_case(1)).unwrap(), [2]);
        let mut other = probe_case(1);
        other.case_id = "other".to_owned();
        assert_eq!(observed(Some(side), other).unwrap(), Vec::<usize>::new());
        // Two candidate queries leave the counted one ambiguous.
        assert!(observed(Some(side), probe_case(2)).is_err());
        assert!(observed(Some(side), probe_case(0)).is_err());
    }
}

fn case_record(member: &str, setting: Option<&str>, created: Option<Option<u64>>) -> Value {
    let (suite, case) = member.split_once('/').unwrap();
    let mut diagnostics = vec![json!({
        "kind": SETTING, "property": PROFILE.property(), "value": setting,
    })];
    diagnostics.push(json!({
        "kind": "sql_execution_outcome", "step": 10,
        "details": {"attempts": [{"statements": [{"query_id": "q_1"}, {"query_id": null}]}]},
    }));
    if let Some(created) = created {
        diagnostics.push(json!({
            "kind": CHANNELS, "step": 10, "execution_id": "e_1", "created": created,
        }));
    }
    json!({
        "kind": "case", "suite": suite, "case": case, "status": "pass",
        "diagnostics": diagnostics,
    })
}

/// A passing side as its results file describes it.
fn finished(side: Side) -> Finished {
    let (setting, created) = match side {
        Side::Baseline(_) => ("true", 1),
        Side::Variant(_) => ("false", 0),
    };
    let text = [
        json!({"kind": "run", "run_id": format!("run-{side}")}),
        case_record(PROBE, Some(setting), Some(Some(created))),
        case_record(PLAIN, Some(setting), None),
        json!({"kind": "end", "completed": true}),
    ]
    .iter()
    .map(|record| format!("{record}\n"))
    .collect::<String>();
    Finished {
        side,
        results: PathBuf::from(format!("{side}.jsonl")),
        exit: Exit::Code(0),
        material: Material::parse(&text).unwrap(),
    }
}

fn compared(change: impl FnOnce(&mut Finished, &mut Finished)) -> Comparison {
    let applicable = Applicable {
        members: BTreeSet::from([PROBE.to_owned(), PLAIN.to_owned()]),
        observations: BTreeSet::from([PROBE.to_owned()]),
        excluded: BTreeMap::new(),
    };
    let (mut baseline, mut variant) = (
        finished(Side::Baseline(PROFILE)),
        finished(Side::Variant(PROFILE)),
    );
    change(&mut baseline, &mut variant);
    compare_sides(&applicable, &baseline, &variant)
}

#[test]
fn passing_sides_are_paired_by_member_with_their_own_facts() {
    let comparison = compared(|_, _| {});
    assert_eq!(comparison.problems, Vec::<String>::new());
    let probe = comparison
        .members
        .iter()
        .find(|member| member["member"] == PROBE)
        .unwrap();
    assert_eq!(probe["baseline"]["setting"], "true");
    assert_eq!(probe["variant"]["setting"], "false");
    assert_eq!(
        probe["baseline"]["queries"],
        json!([{"step": 10, "query_id": "q_1"}])
    );
    assert_eq!(
        probe["baseline"]["channels"],
        json!({"step": 10, "query_id": "q_1", "execution_id": "e_1", "created": 1})
    );
    assert_eq!(probe["variant"]["channels"]["created"], 0);
    let plain = comparison
        .members
        .iter()
        .find(|member| member["member"] == PLAIN)
        .unwrap();
    assert!(plain["baseline"].get("channels").is_none());
}

#[test]
fn each_broken_side_fails_the_comparison_with_its_own_reason() {
    type Change = fn(&mut Finished, &mut Finished);
    let cases: [(Change, &str); 12] = [
        (
            |baseline, _| {
                let record = case_record(PROBE, Some("true"), Some(Some(0)));
                baseline.material.cases.insert(PROBE.into(), record);
            },
            "baseline created no channel in",
        ),
        (
            |_, variant| {
                let record = case_record(PROBE, Some("false"), Some(Some(2)));
                variant.material.cases.insert(PROBE.into(), record);
            },
            "global-runtime-filter-off still created 2 channels in",
        ),
        (
            |baseline, _| {
                let record = case_record(PROBE, Some("true"), None);
                baseline.material.cases.insert(PROBE.into(), record);
            },
            "baseline has no created channel count",
        ),
        (
            // An unavailable count is missing, not zero.
            |_, variant| {
                let record = case_record(PROBE, Some("false"), Some(None));
                variant.material.cases.insert(PROBE.into(), record);
            },
            "global-runtime-filter-off has no created channel count",
        ),
        (
            |_, variant| {
                variant.material.cases.remove(PLAIN);
            },
            "global-runtime-filter-off has no result for",
        ),
        (
            |baseline, _| {
                let extra = case_record("runtime-filter/extra", Some("true"), None);
                let member = "runtime-filter/extra".to_owned();
                baseline.material.cases.insert(member, extra);
            },
            "baseline also ran runtime-filter/extra",
        ),
        (
            |_, variant| {
                let record = case_record(PLAIN, Some("true"), None);
                variant.material.cases.insert(PLAIN.into(), record);
            },
            "with enable_dynamic_filtering = true",
        ),
        (
            |baseline, _| {
                let record = case_record(PLAIN, Some("false"), None);
                baseline.material.cases.insert(PLAIN.into(), record);
            },
            "with enable_dynamic_filtering = false",
        ),
        (
            |baseline, _| {
                let record = case_record(PLAIN, None, None);
                baseline.material.cases.insert(PLAIN.into(), record);
            },
            "baseline did not record enable_dynamic_filtering",
        ),
        (
            |_, variant| {
                variant.material.cases.get_mut(PLAIN).unwrap()["status"] = json!("fail");
            },
            "with status fail",
        ),
        (
            |baseline, _| baseline.exit = Exit::Code(1),
            "baseline exited with code 1",
        ),
        (
            |_, variant| variant.material.complete = false,
            "global-runtime-filter-off left an incomplete results file",
        ),
    ];
    for (change, reason) in cases {
        let problems = compared(change).problems;
        assert!(
            matches!(problems.as_slice(), [only] if only.contains(reason)),
            "{reason}: {problems:?}"
        );
    }
}

#[test]
fn a_side_that_never_ran_is_reported_once_and_cannot_pass() {
    let comparison = compared(|baseline, variant| {
        baseline.exit = Exit::Error("cluster did not start".into());
        *variant = Finished::not_started(
            variant.side,
            variant.results.clone(),
            "the baseline run did not finish",
        );
    });
    assert_eq!(
        comparison.problems,
        [
            "baseline failed: cluster did not start",
            "global-runtime-filter-off did not start: the baseline run did not finish",
            "global-runtime-filter-off has no created channel count for runtime-filter/runtime_filter_profile_probe",
        ]
    );
    assert!(
        comparison
            .members
            .iter()
            .all(|member| member["variant"].is_null())
    );
}

#[test]
fn only_the_created_count_of_an_available_rollup_is_recorded() {
    use novarocks_cluster_harness::{
        RuntimeFilterChannelTotals, RuntimeFilterConsumerTotals, RuntimeFilterProducerStreamTotals,
        RuntimeFilterTerminalRollupUnavailable, RuntimeFilterTerminalTotals,
        RuntimeFilterTerminalTotalsUnavailable, RuntimeFilterTransportRouteTotals,
    };
    let totals = RuntimeFilterTerminalTotals {
        channels: RuntimeFilterChannelTotals {
            count: 3,
            published_count: 2,
            completed_count: 1,
            unavailable_count: 0,
            cancelled_count: 0,
        },
        producer_streams: RuntimeFilterProducerStreamTotals {
            count: 0,
            accepted_count: 0,
            duplicate_count: 0,
            stale_count: 0,
            conflict_count: 0,
            resource_limit_count: 0,
        },
        transport_routes: RuntimeFilterTransportRouteTotals {
            count: 0,
            sent_count: 0,
            sent_bytes: 0,
            retried_count: 0,
            retried_bytes: 0,
            acked_count: 0,
            acked_bytes: 0,
            fail_open_count: 0,
            fail_open_bytes: 0,
        },
        consumers: RuntimeFilterConsumerTotals {
            count: 0,
            row_evaluations: 0,
            input_rows: 0,
            output_rows: 0,
        },
    };
    let available = |totals| RuntimeFilterTerminalRollup::Available {
        participants: Vec::new(),
        totals,
    };
    let step = probe_case(1).steps.pop().unwrap();
    for (runtime_filter, created) in [
        (
            available(RuntimeFilterTerminalTotalsTelemetry::Available(totals)),
            json!(3),
        ),
        (
            available(RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable,
            )),
            Value::Null,
        ),
        (
            RuntimeFilterTerminalRollup::Unavailable {
                reason: RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            },
            Value::Null,
        ),
    ] {
        let mut evidence = CaseEvidence::default();
        let snapshot = QueryLifecycleStructuredSnapshot {
            execution_id: Some("e_1".to_owned()),
            process_namespace: 1,
            local_sequence: 1,
            attempt_id: 1,
            failure_fact: None,
            failure_detail: None,
            failure_site: None,
            worker_node_executions_converged: true,
            runtime_filter,
        };
        record_channels(&step, &snapshot, &mut evidence);
        assert_eq!(evidence.diagnostics[0]["created"], created);
        assert_eq!(evidence.diagnostics[0]["execution_id"], "e_1");
    }
}
