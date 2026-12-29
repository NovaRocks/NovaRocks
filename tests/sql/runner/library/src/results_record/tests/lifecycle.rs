// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Verify per-suite evidence through settlement, conversion and CLI entry.
use super::super::*;
use crate::types::*;
use crate::{CaseStatus, PreparedSuite, SuiteRunContext};
use std::sync::atomic::AtomicBool;
struct NoServer;
impl crate::cluster::TestClusterOwner for NoServer {
    fn target_host(&self) -> Option<&str> {
        None
    }
    fn target_port(&self) -> Option<u16> {
        None
    }
}
fn prepared(root: &Path) -> (PreparedSuite, Arc<ResultsWriter>) {
    let sql_dir = root.join("sql");
    let result_dir = root.join("result");
    fs::create_dir(&sql_dir).unwrap();
    fs::create_dir(&result_dir).unwrap();
    fs::write(sql_dir.join("one.sql"), "select 1;").unwrap();
    fs::write(
        result_dir.join("one.result"),
        "-- query 1\n-- types\tbigint\nid\n1\n",
    )
    .unwrap();
    let writer = ResultsWriter::create(root, root.join("results.jsonl").to_str()).unwrap();
    let config = SuiteConfig {
        name: "unit".into(),
        sql_dir: sql_dir.clone(),
        result_dir: Some(result_dir.clone()),
        sql_glob: "*.sql".into(),
        default_catalog: "default_catalog".into(),
        auto_case_db: false,
        verify_default: true,
        init_sql: None,
        cleanup_sql: None,
        manifest: Default::default(),
    };
    let fact = suite_inputs(&config).unwrap();
    let recorder = Arc::new(SuiteRecorder::new(
        Arc::clone(&writer),
        config,
        fact,
        BTreeSet::from([Engine::NovaRocks]),
    ));
    let conn = ConnectionConfig {
        time_zone: "Asia/Shanghai".into(),

        host: "localhost".into(),
        port: "1".into(),
        user: "root".into(),

        catalog: None,
        db: None,
    };
    let artifacts = Arc::new(crate::failure_artifacts::FailureArtifactRecorder::new(
        crate::failure_artifacts::FailureArtifactContext {
            root: root.join("failures"),
            lane: "correctness".into(),
            suites: vec!["unit".into()],
        },
    ));
    let ctx = SuiteRunContext {
        mysql: None,
        engine: crate::execution_plan::Engine::NovaRocks,
        ad_hoc: false,
        case_input: None,
        reference: Default::default(),
        run_id: crate::fixture_context::TEST_RUN_ID.into(),
        ready_schema: None,
        shell_environment: Default::default(),
        fixture_writers_settled: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        namespace_catalogs: crate::namespace_guard::CatalogFacts::default(),
        fixture_manifest: crate::suite_manifest::SuiteManifest::default(),
        suite_name: "unit".into(),
        controls: None,
        mode: crate::Mode::Verify,
        convert_legacy: false,
        legacy_variant_offset_seconds: None,
        target_conn_base: conn.clone(),
        target_admin_conn: conn.clone(),
        result_dir: Some(result_dir),
        actual_artifact_dir: None,
        verify_enabled: true,
        query_timeout: 1,
        auto_case_db: false,
        order_sensitive_default: false,
        float_epsilon: None,
        preview_lines: 0,
        verified_step_output: None,
        update_expected: false,
        session_defaults: crate::suite_manifest::SuiteSessionDefaults::default(),
        target_session_sql: vec![],
        rewrite_explain_contains_as_not_contains: vec![],
        fail_fast: false,
        cluster_owner: Arc::new(Mutex::new(Box::new(NoServer))),
        failure_artifacts: artifacts,
        publication_catalog_control: None,
        fixture_storage: crate::config::FixtureStorageKind::Minio,
        private_mv_rest: None,
        publication_service_control: None,
        results: Some(recorder),
    };
    let case = SqlCase {
        expected_variables: Default::default(),
        namespace_rewrites: Default::default(),
        auto_db: String::new(),
        source_file: sql_dir.join("one.sql"),
        case_id: "one".into(),
        steps: vec![SqlStep {
            query_number: 1,
            sql: "select 1".into(),
            meta: Default::default(),
        }],
        case_dbs: vec![],
        sequential: false,
    };
    (
        PreparedSuite {
            ctx,
            case_defaults: Default::default(),
            case_references: Default::default(),
            cases: vec![case],
            load_failures: vec![],
            init_hook: None,
            cleanup_hook: None,
            plans: Default::default(),
            reference: None,
        },
        writer,
    )
}
#[test]
fn normal_and_failed_suite_settlements_retain_the_bound_reference() {
    for failed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut ps, _) = prepared(dir.path());
        let reference = json!({"trino_image":{"alias":"reference","image_id":"sha256:original","version":"declared-version"}});
        Arc::get_mut(ps.ctx.results.as_mut().unwrap())
            .unwrap()
            .start["reference"] = reference.clone();
        let outcome = crate::SuiteOutcome {
            suite_name: "unit".into(),
            total: 0,
            outcomes: vec![],
            cleanup_errors: if failed {
                vec!["original cleanup failure".into()]
            } else {
                vec![]
            },
            wall_time: Default::default(),
            work_deadline_before_start: false,
        };
        ps.ctx
            .results
            .as_ref()
            .unwrap()
            .finish(&ps, &outcome, false, &[]);
        let record = &rows(dir.path())[0];
        assert_eq!(record["kind"], "suite");
        assert_eq!(record["reference"], reference);
        assert_eq!(
            record["cleanup"]["status"],
            if failed { "failed" } else { "ok" }
        );
    }
}

#[test]
fn case_diagnostics_are_retained_outside_correctness_oracles() {
    let dir = tempfile::tempdir().unwrap();
    let (prepared, _) = prepared(dir.path());
    let case = &prepared.cases[0];
    let mut evidence = CaseEvidence::default();
    evidence.record(&case.steps[0], "result_set", true, json!({}));
    evidence.diagnostics.push(json!({
        "step":1,
        "kind":"publication_kill_query_diagnostic",
        "retained":true,
        "details":{"original_query_ok":false,"authorized_as_complete_R_old_input":false}
    }));
    prepared.ctx.results.as_ref().unwrap().case(
        case,
        &crate::CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Pass,
            elapsed: Default::default(),
            log: String::new(),
        },
        &evidence,
        None,
    );
    let record = &rows(dir.path())[0];
    assert_eq!(record["status"], "pass");
    assert_eq!(record["failure"], Value::Null);
    assert_eq!(record["diagnostics"], json!(evidence.diagnostics));
    assert_eq!(record["oracle"]["executed"], json!(evidence.executed));
    assert_eq!(record["oracle"]["executed"].as_array().unwrap().len(), 1);
    assert_eq!(record["oracle"]["executed"][0]["kind"], "result_set");
}

#[test]
fn declared_session_defaults_are_explicit_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let (prepared, _) = prepared(dir.path());
    let mut suite = prepared.ctx.results.as_ref().unwrap().config.clone();
    let absent = suite_inputs(&suite).unwrap();
    assert!(absent["cases"][0].get("session").is_none());
    suite.manifest.conditions.session = Some(crate::suite_manifest::SuiteSessionDefaults {
        pipeline_dop: Some(5),
    });
    let five = suite_inputs(&suite).unwrap();
    assert_eq!(five["cases"][0]["session"]["pipeline_dop"], 5);
    assert_ne!(absent["inputs_sha256"], five["inputs_sha256"]);
    suite.manifest.conditions.session = Some(crate::suite_manifest::SuiteSessionDefaults {
        pipeline_dop: Some(6),
    });
    let six = suite_inputs(&suite).unwrap();
    assert_ne!(five["inputs_sha256"], six["inputs_sha256"]);
    assert_eq!(five["manifest_sha256"], six["manifest_sha256"]);
}

#[test]
fn declarations_keep_static_suite_facts_and_own_missing_logical_paths() {
    let dir = tempfile::tempdir().unwrap();
    let corpus = dir.path().join("tests/sql/correctness");
    for (name, metadata) in [
        ("regular", ""),
        (
            "heavy",
            "[conditions]\nexplicit_only = true\nprepared_dataset = { dataset = 'ssb', scale = '1' }\nheavy = { reason = 'dataset', detail = 'Prepared input' }\nenv_inputs = []\n",
        ),
        ("paused", "disabled_reason = 'Temporarily paused'\n"),
    ] {
        let path = corpus.join(name);
        fs::create_dir_all(path.join("sql")).unwrap();
        fs::write(path.join("sql/one.sql"), "SELECT 1;").unwrap();
        fs::write(
            path.join("suite.toml"),
            format!("{metadata}[functional]\nprimary = 'limit'\n"),
        )
        .unwrap();
    }
    let suites = crate::config::build_suite_configs(dir.path()).unwrap();
    let members = crate::suite_manifest::functional_members(&suites).unwrap();
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let declared = declarations(
        dir.path(),
        &suites,
        &members,
        None,
        None,
        None,
        &meta,
        &marker,
    )
    .unwrap();
    assert!(declared.get("selection").is_none());
    assert_eq!(declared["suites"].as_array().unwrap().len(), suites.len());
    for entry in declared["suites"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let manifest = &suites[name].manifest;
        assert_eq!(
            entry["explicit_only"],
            json!(manifest.case_is_explicit("one"))
        );
        assert_eq!(entry["heavy"], json!(manifest.conditions.heavy));
        assert_eq!(
            entry["prepared_dataset"],
            json!(manifest.conditions.prepared_dataset)
        );
        assert_eq!(entry["disabled_reason"], json!(manifest.disabled_reason));
        assert_eq!(
            entry.get("env_inputs"),
            manifest
                .conditions
                .env_inputs
                .as_ref()
                .map(|_| &entry["env_inputs"])
        );
        if name == "heavy" {
            assert_eq!(entry["env_inputs"], json!([]));
        }
        assert!(entry.get("inputs_sha256").is_none());
        let case = &entry["cases"][0];
        assert_eq!(case["features"], json!({"primary":"limit","secondary":[]}));
        assert_eq!(case["id"], format!("sql-case:{name}/one"));
        assert_eq!(
            case["explicit_only"],
            json!(manifest.case_is_explicit("one"))
        );
        assert_eq!(case["disabled_reason"], json!(manifest.disabled_reason));
        if name == "heavy" {
            assert_eq!(case["conditions"]["env_inputs"], json!([]));
            assert_eq!(
                case["conditions"]["sources"]["env_inputs"][0]["key"],
                "conditions.env_inputs"
            );
        }
        let prefix = format!("tests/sql/correctness/{name}");
        assert_eq!(
            case["owned_inputs"],
            json!([
                {"path": format!("{prefix}/sql/one.sql"), "kind": "member"},
                {"path": format!("{prefix}/result/one.result"), "kind": "member"},
                {"path": format!("{prefix}/suite.toml"), "kind": "container"},
                {"path": format!("{prefix}/init.sql"), "kind": "container"},
                {"path": format!("{prefix}/cleanup.sql"), "kind": "container"},
            ])
        );
    }
    fs::write(corpus.join("regular/sql/two.sql"), "SELECT 2;").unwrap();
    fs::remove_file(corpus.join("regular/suite.toml")).unwrap();
    let mut suites = crate::config::build_suite_configs(dir.path()).unwrap();
    suites
        .get_mut("regular")
        .unwrap()
        .manifest
        .functional
        .primary = Some("limit".into());
    let members = crate::suite_manifest::functional_members(&suites).unwrap();
    let after = declarations(
        dir.path(),
        &suites,
        &members,
        None,
        None,
        None,
        &meta,
        &marker,
    )
    .unwrap();
    let regular = &after["suites"][2];
    assert_eq!(regular["name"], "regular");
    for case in regular["cases"].as_array().unwrap() {
        assert_eq!(
            case["owned_inputs"][2],
            json!({"path":"tests/sql/correctness/regular/suite.toml","kind":"container"})
        );
    }
}

#[test]
fn selected_inputs_hash_only_the_native_union_members() {
    let dir = tempfile::tempdir().unwrap();
    let (prepared, _) = prepared(dir.path());
    let mut config = prepared.ctx.results.as_ref().unwrap().config.clone();
    config.manifest.conditions.env_inputs = Some(Vec::new());
    let selected = BTreeSet::from(["one".into()]);
    let original = suite_inputs_for_cases(&config, Some(&selected)).unwrap();
    assert_eq!(original["input_cases"], json!(["one"]));
    assert_eq!(original["env_inputs"], json!([]));
    assert_eq!(original["env_inputs_by_member"], json!({"one": []}));
    fs::write(config.sql_dir.join("unselected.sql"), "SELECT 2;").unwrap();
    let unselected_input = format!("NOVAROCKS_UNSELECTED_{}", now());
    config.manifest.case_conditions.insert(
        "unselected".into(),
        crate::case_conditions::CaseConditions {
            env_inputs: Some(vec![EnvInput {
                name: unselected_input.clone(),
                kind: EnvInputKind::FileContent,
            }]),
            ..Default::default()
        },
    );
    assert_eq!(
        suite_inputs_for_cases(&config, Some(&selected)).unwrap(),
        original
    );
    fs::remove_file(config.result_dir.as_ref().unwrap().join("one.result")).unwrap();
    let changed = suite_inputs_for_cases(&config, Some(&selected)).unwrap();
    assert!(changed["cases"][0]["expected_sha256"].is_null());
    assert_ne!(changed["inputs_sha256"], original["inputs_sha256"]);
    assert_eq!(
        suite_inputs(&config).unwrap()["cases"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        suite_inputs(&config).unwrap()["env"][&unselected_input],
        "unset"
    );
}

fn rows(root: &Path) -> Vec<Value> {
    fs::read_to_string(root.join("results.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}
#[test]
fn cleanup_statement_failure_preserves_primary_without_a_known_failure_feature() {
    let dir = tempfile::tempdir().unwrap();
    let (ps, _) = prepared(dir.path());
    let mut case = ps.cases[0].clone();
    case.steps.push(SqlStep {
        query_number: 2,
        sql: "drop table t".into(),
        meta: QueryMeta {
            cleanup: true,
            ..Default::default()
        },
    });
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence.begin_attempt();
    evidence.record_failure(json!({"class":"mismatch","error_code":null,"statement_index":1,"actual_digest":"original-result"}));
    evidence.begin_step(2, true);
    evidence.mark_cleanup_step();
    evidence.begin_attempt();
    evidence.observe_origin(Some(crate::ExecutionFailureOrigin::Transport));
    evidence.record_failure(
        json!({"class":"error_code","error_code":"NR-CLEANUP","statement_index":2}),
    );
    evidence.finish_execution(true);
    evidence.finish_case(true);
    ps.ctx.results.as_ref().unwrap().case(
        &case,
        &crate::CaseOutcome {
            case_id: case.case_id.clone(),
            status: CaseStatus::Fail,
            elapsed: std::time::Duration::ZERO,
            log: String::new(),
        },
        &evidence,
        None,
    );
    let record = &rows(dir.path())[0];
    assert_eq!(record["failure"]["class"], "error");
    let primary = &record["failure"]["primary_failure"];
    assert_eq!(primary["class"], "mismatch");
    assert_eq!(primary["statement_index"], 1);
    assert_eq!(primary["actual_digest"], "original-result");
    let cleanup = &record["failure"]["additional_failures"][0];
    assert_eq!(cleanup["class"], "error");
    assert_eq!(cleanup["error_code"], "NR-CLEANUP");
    assert_eq!(primary["source"], "assertion");
    assert_eq!(cleanup["source"], "service");
    assert_eq!(cleanup["cleanup"], true);
}
#[test]
fn recovered_retry_cannot_label_a_later_generic_oracle_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (ps, _) = prepared(dir.path());
    let mut evidence = CaseEvidence::default();
    evidence.begin_step(1, false);
    evidence.begin_attempt();
    evidence.record_failure(
        json!({"class":"error_code","error_code":"NR-RECOVERED","statement_index":1}),
    );
    evidence.begin_attempt();
    evidence.begin_step(2, false);
    evidence.begin_attempt();
    evidence.finish_execution(true);
    evidence.finish_case(true);
    ps.ctx.results.as_ref().unwrap().case(
        &ps.cases[0],
        &crate::CaseOutcome {
            case_id: "one".into(),
            status: CaseStatus::Fail,
            elapsed: std::time::Duration::ZERO,
            log: String::new(),
        },
        &evidence,
        None,
    );
    let record = &rows(dir.path())[0];
    assert_eq!(record["failure"]["class"], "error");
    assert_eq!(record["failure"]["error_code"], Value::Null);
    assert_eq!(record["failure"]["statement_index"], 2);
}
#[test]
fn aborted_case_has_no_executed_oracle_and_is_not_run() {
    let dir = tempfile::tempdir().unwrap();
    let (ps, _) = prepared(dir.path());
    let out = crate::run_suite_with_hooks(
        &ps,
        &AtomicBool::new(true),
        &Mutex::new(()),
        |_, _, _, _| Ok(()),
    );
    assert_eq!(out.outcomes[0].status, CaseStatus::Skipped);
    let records = rows(dir.path());
    assert_eq!(records[0]["status"], "not_run");
    assert_eq!(records[0]["reason"], "aborted");
    assert_eq!(records[0]["oracle"]["executed"], json!([]));
    assert_eq!(records[1]["executed_cases"], json!([]));
}
#[test]
fn init_and_cleanup_failures_are_distinct_and_cases_are_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ps, _) = prepared(dir.path());
    let hook = |name: &str| SuiteHook {
        path: dir.path().join(name),
        sql: name.into(),
        catalog: None,
        db: None,
    };
    ps.init_hook = Some(hook("init"));
    ps.cleanup_hook = Some(hook("cleanup"));
    let out = crate::run_suite_with_hooks(
        &ps,
        &AtomicBool::new(false),
        &Mutex::new(()),
        |_, _, hook, _| anyhow::bail!("{} failed", hook.sql),
    );
    assert_eq!(out.outcomes[0].status, CaseStatus::Fail);
    let records = rows(dir.path());
    assert_eq!(records[0]["reason"], "suite_init_failed");
    assert_eq!(records[1]["init"]["status"], "failed");
    assert_eq!(records[1]["cleanup"]["status"], "failed");
}
#[test]
fn changed_suite_input_invalidates_confirmation_and_load_failures_are_observed() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ps, _) = prepared(dir.path());
    ps.cases.clear();
    ps.load_failures.push(crate::CaseLoadFailure {
        case_id: "one".into(),
        source_file: dir.path().join("sql/one.sql"),
        error: "unreadable SQL".into(),
    });
    fs::write(dir.path().join("sql/one.sql"), "select 2;").unwrap();
    crate::run_suite_with_hooks(
        &ps,
        &AtomicBool::new(false),
        &Mutex::new(()),
        |_, _, _, _| Ok(()),
    );
    let records = rows(dir.path());
    assert_eq!(records[0]["failure"]["class"], "load");
    assert_eq!(records[1]["inputs_stable"], false);
}
fn test_path(name: &str) -> String {
    let (_, module) = module_path!().split_once("::").unwrap();
    format!("{module}::{name}")
}

fn in_cli_test_process(name: &str, test: impl FnOnce(&Path)) {
    const CHILD: &str = "NOVAROCKS_RESULTS_RECORD_TEST_CHILD";
    const ROOT: &str = "NOVAROCKS_RESULTS_RECORD_TEST_ROOT";
    if std::env::var(CHILD).as_deref() == Ok(name) {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        test(&root);
        fs::write(root.join("child-completed"), name).unwrap();
        return;
    }
    // run_cli projects fixture variables before any workers exist. Keep
    // that existing mutation inside this test's own process.
    let root = tempfile::tempdir().unwrap();
    let executable = std::env::current_exe().unwrap();
    let output = std::process::Command::new(&executable)
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, name)
        .env(ROOT, root.path())
        // The test reaches path recording before rejecting the launch policy.
        .env("NOVAROCKS_BIN", &executable)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        fs::read_to_string(root.path().join("child-completed")).unwrap(),
        name
    );
}

fn local_cli_inputs(root: &Path, sql: &str) -> (PathBuf, PathBuf, PathBuf) {
    let sql_dir = root.join("sql");
    let result_dir = root.join("result");
    fs::create_dir(&sql_dir).unwrap();
    fs::create_dir(&result_dir).unwrap();
    fs::write(sql_dir.join("one.sql"), sql).unwrap();
    fs::write(
        result_dir.join("one.result"),
        "-- query 1\n-- types\tbigint\nid\n1\n",
    )
    .unwrap();
    let env_file = root.join("fixture-env.sh");
    fs::write(&env_file, "# Test-owned input; no external services.\n").unwrap();
    fs::write(
        root.join("manifest.json"),
        serde_json::to_vec(&json!({
            "ready": true,
            "runtime": {"catalog": {"phase": "ready"}},
            "storage_domains": {"independent": {"worktree": "s3://novarocks/sql-cli-test"}}
        }))
        .unwrap(),
    )
    .unwrap();
    let values = [
        ("iceberg_rest_uri", "http://127.0.0.1:1"),
        ("iceberg_rest_warehouse", "unit"),
        ("iceberg_rest_mv_uri", "http://127.0.0.1:1"),
        ("iceberg_rest_mv_warehouse", "unit-mv"),
        ("oss_endpoint", "http://127.0.0.1:1"),
        ("oss_ak", "unit-key"),
        ("oss_sk", "unit-secret"),
        ("fixture_env_file", env_file.to_str().unwrap()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), toml::Value::String(value.to_owned())))
    .collect();
    let config = root.join("runner.toml");
    fs::write(
        &config,
        toml::to_string(&toml::Table::from_iter([(
            "env".into(),
            toml::Value::Table(values),
        )]))
        .unwrap(),
    )
    .unwrap();
    (config, sql_dir, result_dir)
}

#[test]
fn incompatible_profile_is_reported_before_any_run_output() {
    in_cli_test_process(
        &test_path("incompatible_profile_is_reported_before_any_run_output"),
        |root| {
            use clap::Parser;
            let (config, sql_dir, result_dir) = local_cli_inputs(
                root,
                "-- query 1\n-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,0\nSELECT 1;\n",
            );
            let path = root.join("results.jsonl");
            let args = [
                "sql-test",
                "--suite",
                "session",
                "--config",
                config.to_str().unwrap(),
                "--sql-dir",
                sql_dir.to_str().unwrap(),
                "--result-dir",
                result_dir.to_str().unwrap(),
                "--results-file",
                path.to_str().unwrap(),
                "--cluster-mode",
                "cross-process",
                "--cluster-size",
                "3",
                "--cluster-launch-profile",
                "performance",
            ];
            let run = crate::run_cli(crate::Cli::try_parse_from(args).unwrap()).unwrap_err();
            let check = crate::run_cli(
                crate::Cli::try_parse_from(args.into_iter().chain(["--check-run-inputs"])).unwrap(),
            )
            .unwrap_err();
            let diagnostic = format!("{run:#}");
            assert_eq!(diagnostic, format!("{check:#}"));
            assert!(diagnostic.contains("sql-case:session/one"), "{diagnostic}");
            assert!(
                diagnostic
                    .contains("development controls require the fault-scenario launch profile"),
                "{diagnostic}"
            );
            assert!(!path.exists());
        },
    );
}

#[test]
fn statement_detail_backend_bound_is_rejected_by_native_input_preflight() {
    in_cli_test_process(
        &test_path("statement_detail_backend_bound_is_rejected_by_native_input_preflight"),
        |root| {
            use clap::Parser;
            let (config, sql_dir, result_dir) = local_cli_inputs(
                root,
                "-- query 1\n-- @statement_detail=scope=output,node=scan,metric=outputPositions,distinctBe>=2\nSELECT 1 AS id;\n",
            );
            let path = root.join("results.jsonl");
            let args = [
                "sql-test",
                "--suite",
                "session",
                "--config",
                config.to_str().unwrap(),
                "--sql-dir",
                sql_dir.to_str().unwrap(),
                "--result-dir",
                result_dir.to_str().unwrap(),
                "--results-file",
                path.to_str().unwrap(),
                "--cluster-mode",
                "cross-process",
                "--cluster-size",
                "1",
                "--check-run-inputs",
            ];
            let error = crate::run_cli(crate::Cli::try_parse_from(args).unwrap()).unwrap_err();
            let diagnostic = format!("{error:#}");
            assert!(diagnostic.contains("sql-case:session/one"), "{diagnostic}");
            assert!(
                diagnostic.contains("requires at least 2 BE processes"),
                "{diagnostic}"
            );
            assert!(
                diagnostic.contains("effective invocation has 1 BE"),
                "{diagnostic}"
            );
            assert!(diagnostic.contains("statement_detail"), "{diagnostic}");
            assert!(!path.exists());
        },
    );
}

#[cfg(unix)]
const SETUP_PROCESS_ID: &str = "01900000-0000-7000-8000-000000000001";
#[cfg(unix)]
const SETUP_INSTALLATION_ID: &str = "the-same-installed-role";

#[cfg(unix)]
struct TrinoSetupPeer {
    port: u16,
    stop: Arc<AtomicBool>,
    worker: Option<std::thread::JoinHandle<Vec<String>>>,
}
#[cfg(unix)]
impl TrinoSetupPeer {
    fn start() -> Self {
        Self::start_with_management("200 OK", 8, Some(SETUP_PROCESS_ID))
    }

    fn start_with_management(
        status: &'static str,
        version: u8,
        process_id: Option<&'static str>,
    ) -> Self {
        use std::net::{TcpListener, TcpStream};
        use std::time::Duration;
        fn read_request(peer: &mut TcpStream) -> Option<(String, String, String)> {
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") {
                peer.read_exact(&mut byte).ok()?;
                head.push(byte[0]);
            }
            let head = String::from_utf8(head).unwrap();
            let mut request = head.split_whitespace();
            let method = request.next()?.to_owned();
            let path = request.next()?.to_owned();
            let length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            let mut body = vec![0; length];
            peer.read_exact(&mut body).unwrap();
            Some((method, path, String::from_utf8(body).unwrap()))
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let worker = std::thread::spawn(move || {
            let mut queries = Vec::new();
            loop {
                if stopping.load(Ordering::Relaxed) {
                    return queries;
                }
                let mut peer = match listener.accept() {
                    Ok((peer, _)) => peer,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(error) => panic!("accept test Trino setup: {error}"),
                };
                peer.set_nonblocking(false).unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                peer.set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                // Reachability may connect without issuing HTTP.
                let Some((method, path, sql)) = read_request(&mut peer) else {
                    continue;
                };
                let (status, body) = match (method.as_str(), path.as_str()) {
                    ("GET", "/novarocks/v1/cluster") => {
                        let coordinator = if let Some(value) = process_id {
                            json!({"node_id": SETUP_INSTALLATION_ID, "process_id": value})
                        } else {
                            json!({"node_id": SETUP_INSTALLATION_ID})
                        };
                        (
                            status,
                            json!({"schema_version":version, "coordinator":coordinator})
                                .to_string(),
                        )
                    }
                    ("GET", "/v1/info") => (
                        "200 OK",
                        json!({"nodeVersion":{"version":"unit-version"}}).to_string(),
                    ),
                    ("POST", "/v1/statement") => {
                        queries.push(sql);
                        (
                            "200 OK",
                            format!(r#"{{"id":"setup","nextUri":"http://127.0.0.1:{port}/next"}}"#),
                        )
                    }
                    ("GET", "/next") => {
                        let query = queries.last().expect("GET follows a submitted statement");
                        if query.contains("trc2_http_failure") {
                            ("503 Service Unavailable", "TrinoError { name=NOT_SUPPORTED type=USER_ERROR code=13 }: body text cannot establish a query failure".into())
                        } else if query.contains("trc2_query_failure") {
                            ("200 OK", r#"{"id":"setup","error":{"message":"[sql.analyze.no_table] forced ordinary query failure","errorName":"TABLE_NOT_FOUND","errorType":"USER_ERROR","errorCode":46}}"#.into())
                        } else if query
                            == "SELECT node_id FROM system.runtime.nodes WHERE coordinator"
                        {
                            ("200 OK", json!({
                                    "id": "setup",
                                    "columns": [{"name":"node_id","type":"varchar","typeSignature":{
                                        "rawType":"varchar", "arguments":[{"kind":"LONG","value":2147483647}]
                                    }}],
                                    "data":[[SETUP_INSTALLATION_ID]]
                                }).to_string())
                        } else if query.to_ascii_uppercase().starts_with("SELECT") {
                            let (ty, value) = if query.contains("1.05") {
                                ("double", "1.05")
                            } else {
                                ("bigint", "1")
                            };
                            (
                                "200 OK",
                                format!(
                                    r#"{{"id":"setup","columns":[{{"name":"id","type":"{ty}","typeSignature":{{"rawType":"{ty}","arguments":[]}}}}],"data":[[{value}]]}}"#
                                ),
                            )
                        } else {
                            (
                                "200 OK",
                                r#"{"id":"setup","updateType":"SET SESSION"}"#.into(),
                            )
                        }
                    }
                    other => panic!("unexpected Trino setup request {other:?}"),
                };
                write!(peer,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
                peer.flush().unwrap();
            }
        });
        Self {
            port,
            stop,
            worker: Some(worker),
        }
    }
    fn finish(mut self) -> Vec<String> {
        self.stop.store(true, Ordering::Relaxed);
        self.worker.take().unwrap().join().unwrap()
    }
}
#[cfg(unix)]
impl Drop for TrinoSetupPeer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(unix)]
fn prepared_conversion(root: &Path, peer: &TrinoSetupPeer, steps: &[&str]) -> PreparedSuite {
    let (mut ps, _) = prepared(root);
    ps.ctx.mode = crate::Mode::Record;
    ps.ctx.convert_legacy = true;
    ps.ctx.legacy_variant_offset_seconds = Some(0);
    ps.ctx.target_conn_base.host = "127.0.0.1".into();
    ps.ctx.target_conn_base.port = peer.port.to_string();
    ps.ctx.target_admin_conn = ps.ctx.target_conn_base.clone();
    ps.cases[0].steps = steps
        .iter()
        .enumerate()
        .map(|(index, sql)| SqlStep {
            query_number: index + 1,
            sql: (*sql).into(),
            // Only NovaRocks runs here, so it must own the rows it records.
            meta: crate::types::QueryMeta {
                non_trino: Some("only NovaRocks runs in this test".into()),
                ..Default::default()
            },
        })
        .collect();
    ps
}

#[cfg(unix)]
#[test]
fn conversion_missing_source_fails_before_execution_without_creating_a_file() {
    let root = tempfile::tempdir().unwrap();
    let peer = TrinoSetupPeer::start();
    let ps = prepared_conversion(root.path(), &peer, &["SELECT 1 AS id"]);
    let path = root.path().join("result/one.result");
    fs::remove_file(&path).unwrap();
    let outcome = crate::run_case(
        &ps.ctx,
        &ps.cases[0],
        None,
        &AtomicBool::new(false),
        crate::case_schedule::Dispatch::started(
            std::time::Instant::now(),
            crate::case_schedule::ScheduleSegment::Ordinary,
        ),
    );
    assert_eq!(outcome.status, CaseStatus::Fail);
    assert!(
        outcome
            .log
            .contains("conversion requires an existing golden file"),
        "{}",
        outcome.log
    );
    assert!(
        !path.exists(),
        "missing original oracle must not produce an empty replacement"
    );
    assert!(
        peer.finish().is_empty(),
        "a missing conversion source must fail before submitting SQL"
    );
}

#[cfg(unix)]
#[test]
fn conversion_query_failure_runs_later_reads_and_keeps_the_whole_file() {
    let root = tempfile::tempdir().unwrap();
    let peer = TrinoSetupPeer::start();
    let ps = prepared_conversion(
        root.path(),
        &peer,
        &["SELECT trc2_query_failure AS id", "SELECT 1 AS id"],
    );
    let path = root.path().join("result/one.result");
    let original = "-- query 1\n-- legacy\nid\n9\n\n-- query 2\n-- legacy\nid\n1\n";
    fs::write(&path, original).unwrap();
    let outcome = crate::run_case(
        &ps.ctx,
        &ps.cases[0],
        None,
        &AtomicBool::new(false),
        crate::case_schedule::Dispatch::started(
            std::time::Instant::now(),
            crate::case_schedule::ScheduleSegment::Ordinary,
        ),
    );
    assert_eq!(
        outcome.status,
        CaseStatus::Fail,
        "conversion retains the ordinary failure verdict"
    );
    let submitted = peer.finish();
    assert_eq!(submitted.len(), 2, "{submitted:?}\n{}", outcome.log);
    assert!(submitted[0].contains("trc2_query_failure"));
    assert_eq!(submitted[1], "SELECT 1 AS id");
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
    let record = &rows(root.path())[0];
    assert_eq!(record["status"], "fail");
    assert_eq!(record["failure"]["statement_index"], 1);
    let recording = record["diagnostics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["kind"] == "recording")
        .unwrap();
    assert_eq!(recording["details"]["status"], "kept");
}

#[cfg(unix)]
#[test]
fn conversion_http_failure_stops_later_steps_even_when_its_body_mentions_trino_error() {
    let root = tempfile::tempdir().unwrap();
    let peer = TrinoSetupPeer::start();
    let ps = prepared_conversion(
        root.path(),
        &peer,
        &["SELECT trc2_http_failure AS id", "SELECT 1 AS id"],
    );
    let path = root.path().join("result/one.result");
    let original = "-- query 1\n-- legacy\nid\n9\n\n-- query 2\n-- legacy\nid\n1\n";
    fs::write(&path, original).unwrap();
    let outcome = crate::run_case(
        &ps.ctx,
        &ps.cases[0],
        None,
        &AtomicBool::new(false),
        crate::case_schedule::Dispatch::started(
            std::time::Instant::now(),
            crate::case_schedule::ScheduleSegment::Ordinary,
        ),
    );
    assert_eq!(outcome.status, CaseStatus::Fail);
    let submitted = peer.finish();
    assert_eq!(
        submitted.len(),
        1,
        "HTTP failure must stop the case: {submitted:?}\n{}",
        outcome.log
    );
    assert!(submitted[0].contains("trc2_http_failure"));
    assert!(
        outcome.log.contains("TrinoHttp { status=503 }"),
        "{}",
        outcome.log
    );
    assert_eq!(fs::read_to_string(path).unwrap(), original);
    assert!(
        !rows(root.path())[0]["oracle"]["executed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|oracle| oracle["step"] == 2)
    );
}

#[cfg(unix)]
#[test]
fn conversion_step_epsilon_overrides_the_suite_policy_in_both_directions() {
    for (suite_epsilon, step_epsilon, passes) in [(0.1, 0.001, false), (0.001, 0.1, true)] {
        let root = tempfile::tempdir().unwrap();
        let peer = TrinoSetupPeer::start();
        let mut ps =
            prepared_conversion(root.path(), &peer, &["SELECT CAST(1.05 AS DOUBLE) AS id"]);
        ps.ctx.float_epsilon = Some(suite_epsilon);
        ps.cases[0].steps[0].meta.float_epsilon = Some(step_epsilon);
        let path = root.path().join("result/one.result");
        let original = "-- query 1\n-- legacy\nid\n1.0\n";
        fs::write(&path, original).unwrap();
        let outcome = crate::run_case(
            &ps.ctx,
            &ps.cases[0],
            None,
            &AtomicBool::new(false),
            crate::case_schedule::Dispatch::started(
                std::time::Instant::now(),
                crate::case_schedule::ScheduleSegment::Ordinary,
            ),
        );
        assert_eq!(
            outcome.status,
            if passes {
                CaseStatus::Pass
            } else {
                CaseStatus::Fail
            },
            "suite={suite_epsilon}, step={step_epsilon}: {}",
            outcome.log
        );
        assert_eq!(peer.finish().len(), 1);
        let after = crate::golden::GoldenFile::read(&path).unwrap();
        if passes {
            assert!(
                matches!(&after.sections[0].blocks[0], crate::golden::Block::Typed { types, rows, .. } if types == &["double"] && rows == &[vec!["1.05".to_string()]])
            );
        } else {
            assert_eq!(fs::read_to_string(path).unwrap(), original);
        }
    }
}

#[cfg(unix)]
#[test]
fn successful_legacy_verify_records_pending_conversion_separately_from_mismatch() {
    let root = tempfile::tempdir().unwrap();
    let peer = TrinoSetupPeer::start();
    let mut ps = prepared_conversion(root.path(), &peer, &["SELECT 1 AS id"]);
    ps.ctx.mode = crate::Mode::Verify;
    ps.ctx.convert_legacy = false;
    ps.ctx.legacy_variant_offset_seconds = None;
    let path = root.path().join("result/one.result");
    let original = "-- query 1\n-- legacy\nid\n1\n";
    fs::write(&path, original).unwrap();
    let outcome = crate::run_case(
        &ps.ctx,
        &ps.cases[0],
        None,
        &AtomicBool::new(false),
        crate::case_schedule::Dispatch::started(
            std::time::Instant::now(),
            crate::case_schedule::ScheduleSegment::Ordinary,
        ),
    );
    assert_eq!(outcome.status, CaseStatus::Fail);
    assert_eq!(peer.finish().len(), 1);
    let record = &rows(root.path())[0];
    assert_eq!(record["failure"]["class"], "error");
    assert_eq!(record["failure"]["reason"], "legacy_pending_conversion");
    assert_eq!(record["failure"]["statement_index"], 1);
    assert_eq!(fs::read_to_string(path).unwrap(), original);
}

#[cfg(unix)]
#[test]
fn external_coordinator_proof_rechecks_the_process_on_the_same_endpoint() {
    let root = tempfile::tempdir().unwrap();
    let peer = TrinoSetupPeer::start();
    let proof_path = root.path().join("proof.json");
    let load = |port, process_id| {
        fs::write(
            &proof_path,
            json!({
                "version":1, "scheme":"http",
                "prepared":root.path().join("prepared.json"), "host":"127.0.0.1",
                "port":port, "pid":std::process::id(), "node_id":SETUP_INSTALLATION_ID,
                "main_http_port":port, "process_id":process_id,
            })
            .to_string(),
        )
        .unwrap();
        crate::preconfigured_catalogs::ExternalFixtureProof::load(&proof_path).unwrap()
    };
    let conn = crate::types::ConnectionConfig {
        time_zone: "UTC".to_owned(),
        host: "127.0.0.1".to_owned(),
        port: peer.port.to_string(),
        user: "root".to_owned(),
        catalog: None,
        db: None,
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let stale = load(peer.port, "01900000-0000-7000-8000-000000000002");
    let replacement = load(peer.port, SETUP_PROCESS_ID);
    assert!(
        stale
            .require_serving(&conn, deadline)
            .unwrap_err()
            .to_string()
            .contains("differs")
    );
    replacement.require_serving(&conn, deadline).unwrap();
    assert_eq!(
        peer.finish(),
        ["SELECT node_id FROM system.runtime.nodes WHERE coordinator"; 2]
    );
    for (status, version, process_id, diagnostic) in [
        (
            "403 Forbidden",
            8,
            Some(SETUP_PROCESS_ID),
            "returned HTTP 403",
        ),
        ("200 OK", 5, Some(SETUP_PROCESS_ID), "schema"),
        ("200 OK", 6, Some(SETUP_PROCESS_ID), "schema"),
        ("200 OK", 8, None, "omitted coordinator process_id"),
    ] {
        let peer = TrinoSetupPeer::start_with_management(status, version, process_id);
        let proof = load(peer.port, SETUP_PROCESS_ID);
        let mut conn = conn.clone();
        conn.port = peer.port.to_string();
        let error = proof.require_serving(&conn, deadline).unwrap_err();
        assert!(error.to_string().contains(diagnostic), "{error:#}");
        assert_eq!(
            peer.finish(),
            ["SELECT node_id FROM system.runtime.nodes WHERE coordinator"]
        );
    }
}

#[cfg(unix)]
#[test]
fn cli_float_epsilon_records_effective_policy_and_still_compares() {
    in_cli_test_process(
        &test_path("cli_float_epsilon_records_effective_policy_and_still_compares"),
        |root| {
            use clap::Parser;
            let (config, sql_dir, result_dir) =
                local_cli_inputs(root, "-- query 1\nSELECT CAST(1.05 AS DOUBLE) AS id;\n");
            fs::write(root.join("suite.toml"), "").unwrap();
            let original_expected = "-- query 1\n-- types\tdouble\nid\n1.0\n";
            fs::write(result_dir.join("one.result"), original_expected).unwrap();
            for (name, epsilon, expected_code, status) in [
                ("within", "0.1", 0, "pass"),
                ("outside", "0.001", 1, "fail"),
                ("transport", "0.001", 1, "fail"),
            ] {
                if name == "transport" {
                    fs::write(sql_dir.join("one.sql"),
                        "-- query 1\n-- @expect_trino_error=NOT_SUPPORTED,USER_ERROR\nSELECT trc2_http_failure AS id;\n").unwrap();
                }
                let base_fe = root.join(format!("{name}-base-fe"));
                let base_be = root.join(format!("{name}-base-be"));
                fs::create_dir(&base_fe).unwrap();
                fs::create_dir(&base_be).unwrap();
                fs::write(base_fe.join("config.properties"), "coordinator=true\n").unwrap();
                fs::write(base_be.join("config.properties"), "coordinator=false\n").unwrap();
                let launch_dir = root.join(format!("{name}-launch"));
                fs::create_dir(&launch_dir).unwrap();
                let failure_dir = root.join("failures");
                let common = [
                    "sql-test",
                    "--suite",
                    "session",
                    "--config",
                    config.to_str().unwrap(),
                    "--sql-dir",
                    sql_dir.to_str().unwrap(),
                    "--result-dir",
                    result_dir.to_str().unwrap(),
                    "--cluster-mode",
                    "all-in-one",
                    "--target-session-sql",
                    "SET SESSION novarocks_pipeline_dop = 2",
                    "--float-epsilon",
                    epsilon,
                    "--failure-artifact-dir",
                    failure_dir.to_str().unwrap(),
                    "-j",
                    "1",
                ];
                let prepare_output = root.join(format!("{name}-prepare.jsonl"));
                let cli = crate::Cli::try_parse_from(common.into_iter().chain([
                    "--prepare-fixture-catalogs",
                    launch_dir.to_str().unwrap(),
                    "--external-coordinator-etc-dir",
                    base_fe.to_str().unwrap(),
                    "--external-worker-etc-dir",
                    base_be.to_str().unwrap(),
                    "--results-file",
                    prepare_output.to_str().unwrap(),
                ]))
                .unwrap();
                assert_eq!(crate::run_cli(cli).unwrap(), 0);
                let prepared = launch_dir.join("prepared.json");
                let peer = TrinoSetupPeer::start();
                let port = peer.port.to_string();
                let proof = launch_dir.join("proof.json");
                fs::write(
                    &proof,
                    json!({
                        "version":1, "scheme":"http",
                        "prepared":prepared, "host":"127.0.0.1", "port":peer.port,
                        "pid":std::process::id(), "node_id":SETUP_INSTALLATION_ID,
                        "main_http_port":peer.port, "process_id":SETUP_PROCESS_ID
                    })
                    .to_string(),
                )
                .unwrap();
                let path = root.join(format!("{name}.jsonl"));
                let cli = crate::Cli::try_parse_from(common.into_iter().chain([
                    "--results-file",
                    path.to_str().unwrap(),
                    "--host",
                    "127.0.0.1",
                    "--trino-port",
                    &port,
                    "--external-fixture-proof",
                    proof.to_str().unwrap(),
                ]))
                .unwrap();
                assert_eq!(crate::run_cli(cli).unwrap(), expected_code);
                let queries = peer.finish();
                assert_eq!(
                    queries.first().map(String::as_str),
                    Some("SELECT node_id FROM system.runtime.nodes WHERE coordinator")
                );
                assert!(
                    queries
                        .iter()
                        .any(|query| query == "SET SESSION novarocks_pipeline_dop = 2")
                );
                let records = fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>();
                let policy = epsilon.parse::<f64>().unwrap();
                assert_eq!(records[0]["verification"]["float_epsilon"], policy);
                let case = records
                    .iter()
                    .find(|record| record["kind"] == "case")
                    .unwrap();
                assert_eq!(case["status"], status);
                assert_eq!(records.last().unwrap()["exit_code"], expected_code);
                if name == "transport" {
                    assert_eq!(case["failure"]["source"], "service", "{case}");
                    assert_eq!(case["failure"]["statement_index"], 1);
                    continue;
                }
                assert_eq!(
                    case["oracle"]["required"],
                    json!([{"step":1,"kind":"result_set"}])
                );
                assert_eq!(
                    case["oracle"]["executed"],
                    json!([{"step":1,"kind":"result_set","outcome":status,"policy":{"float_epsilon":policy,"order_sensitive":false,"rules":[{"ordered":false,"order_basis":"none","epsilon":policy}],"explain_rewritten":false}}])
                );
                if expected_code != 0 {
                    assert_eq!(case["failure"]["source"], "assertion");
                    assert_eq!(case["failure"]["class"], "mismatch");
                    assert_eq!(case["failure"]["statement_index"], 1);
                    assert_eq!(case["artifacts"], case["oracle"]["artifacts"]);
                    let differences = case["artifacts"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|path| Path::new(path.as_str().unwrap()))
                        .filter(|path| path.join("diff.txt").is_file())
                        .collect::<Vec<_>>();
                    assert_eq!(differences.len(), 1);
                    let difference = differences[0];
                    assert!(difference.starts_with(&failure_dir));
                    let expected = fs::read_to_string(difference.join("expected.result")).unwrap();
                    let actual = fs::read_to_string(difference.join("actual.result")).unwrap();
                    assert!(expected.lines().any(|line| line == "1.0"));
                    assert!(actual.lines().any(|line| line == "1.05"));
                    assert!(
                        !fs::read_to_string(difference.join("diff.txt"))
                            .unwrap()
                            .is_empty()
                    );
                }
            }
            assert_eq!(
                fs::read_to_string(result_dir.join("one.result")).unwrap(),
                original_expected
            );
        },
    );
}

#[cfg(unix)]
#[test]
fn a_trino_only_run_records_the_reference_and_no_target() {
    in_cli_test_process(
        &test_path("a_trino_only_run_records_the_reference_and_no_target"),
        |root| {
            use clap::Parser;
            let (config, sql_dir, result_dir) = local_cli_inputs(
                root,
                "-- query 1\nSELECT 1 AS id;\n-- query 2\n-- @skip_trino=calls a local function\nSELECT 2 AS id;\n",
            );
            let peer = TrinoSetupPeer::start();
            let url = format!("http://127.0.0.1:{}", peer.port);
            let path = root.join("trino.jsonl");
            let cli = crate::Cli::try_parse_from([
                "sql-test",
                "--suite",
                "session",
                "--config",
                config.to_str().unwrap(),
                "--sql-dir",
                sql_dir.to_str().unwrap(),
                "--result-dir",
                result_dir.to_str().unwrap(),
                "--engine",
                "trino",
                "--reference-url",
                &url,
                "--cluster-mode",
                "cross-process",
                "--cluster-size",
                "3",
                "--results-file",
                path.to_str().unwrap(),
                "--failure-artifact-dir",
                root.join("failures").to_str().unwrap(),
                "-j",
                "1",
            ])
            .unwrap();
            let code = crate::run_cli(cli).unwrap();
            let queries = peer.finish();
            assert!(!queries.iter().any(|query| query.contains("SELECT 2")));
            let records = fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>();
            let of_kind = |kind: &str| records.iter().find(|row| row["kind"] == kind).unwrap();
            assert_eq!(code, 0, "{}", of_kind("case"));

            let run = &records[0];
            assert_eq!(run["mode"], "verify");
            assert_eq!(run["engines"], json!(["trino"]));
            assert_eq!(
                run["reference"],
                json!({"image_id":null,"address":url,"version":"unit-version"})
            );
            assert_eq!(run["server"], Value::Null);
            assert_eq!(run["topology"], Value::Null);
            assert_eq!(run["selection"]["batches"][0]["profile"], Value::Null);
            assert_eq!(
                of_kind("server")["cleanup"]["status"],
                "not_launched",
                "no NovaRocks belongs to this run"
            );
            let oracle = &of_kind("case")["oracle"];
            assert_eq!(oracle["required"], json!([{"step":1,"kind":"result_set"}]));
            assert_eq!(oracle["executed"].as_array().unwrap().len(), 1);
            assert_eq!(oracle["executed"][0]["outcome"], "pass");
        },
    );
}

#[test]
fn selected_program_paths_and_verification_owner_are_recorded() {
    use clap::Parser;
    const CHILD: &str = "NOVAROCKS_RESULTS_RECORD_PROGRAM_CHILD";
    const ENTERED: &str = "results-record-program";
    const INVOCATION: &str = "NOVA_VERIFY_INVOCATION_ID";
    if std::env::var_os(CHILD).is_none() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("novarocks");
        fs::write(&binary, b"program contents").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&binary, fs::Permissions::from_mode(0o111)).unwrap();
        }
        // Isolate environment observation from every parallel in-process test.
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                &test_path("selected_program_paths_and_verification_owner_are_recorded"),
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("NOVAROCKS_BIN", &binary)
            .env("NOVA_VERIFY_RUN_ID", "run-a")
            .env("NOVA_VERIFY_ATTEMPT_ID", "attempt-b");
        for invocation in [None, Some("0001-optimizer")] {
            command.env_remove(INVOCATION);
            if let Some(id) = invocation {
                command.env(INVOCATION, id);
            }
            let output = command.output().unwrap();
            let marker = format!("{ENTERED} {invocation:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.lines().any(|line| line == marker),
                "{marker} missing: {stderr}"
            );
            assert!(output.status.success(), "{stderr}");
        }
        return;
    }
    let invocation = std::env::var(INVOCATION).ok();
    eprintln!("{ENTERED} {invocation:?}");
    let cli = crate::Cli::try_parse_from([
        "sql-test",
        "--suite",
        "optimizer",
        "--cluster-mode",
        "cross-process",
    ])
    .unwrap();
    let root = crate::resolve_repo_root().unwrap();
    let scope = RunScope {
        engines: BTreeSet::from([Engine::NovaRocks]),
        ..Default::default()
    };
    let record = run_record(&cli, &root, None, &["optimizer".into()], &scope).unwrap();
    let platform = &record["platform"];
    for key in ["system", "machine", "release"] {
        assert!(!platform[key].as_str().unwrap().is_empty());
    }
    if cfg!(target_os = "macos") {
        assert_eq!(platform["system"], "Darwin");
    } else if cfg!(target_os = "linux") {
        assert_eq!(platform["system"], "Linux");
    }
    assert_eq!(record["schema"], 3);
    assert_eq!(
        record["server"],
        json!({"path":std::env::var("NOVAROCKS_BIN").unwrap(), "launched":"novarocks-bin"})
    );
    assert_eq!(
        record["runner"],
        json!({"path":std::env::current_exe().unwrap()})
    );
    if invocation.is_some() {
        assert_eq!(
            record["verification_run"],
            json!({"run_id":"run-a", "attempt_id":"attempt-b", "invocation_id":"0001-optimizer"})
        );
    } else {
        assert_eq!(record["verification_run"], Value::Null);
    }
    assert!(record["attempt_id"].as_str().unwrap().starts_with("sql-"));
    assert_eq!(record["convert_legacy"], false);
    assert!(record["legacy_variant_offset_seconds"].is_null());
    let cli = crate::Cli::try_parse_from([
        "sql-test",
        "--suite",
        "optimizer",
        "--cluster-mode",
        "cross-process",
        "--dry-run",
        "--mode",
        "record",
        "--convert-legacy",
        "--legacy-variant-offset-seconds",
        "-28800",
    ])
    .unwrap();
    let record = run_record(&cli, &root, None, &["optimizer".into()], &scope).unwrap();
    assert_eq!(record["server"]["path"], Value::Null);
    assert_eq!(record["server"]["launched"], "external");
    assert_eq!(record["mode"], "record");
    assert_eq!(record["convert_legacy"], true);
    assert_eq!(record["legacy_variant_offset_seconds"], -28800);
}
#[test]
fn tracked_input_cannot_be_rebound_after_a_concurrent_change() {
    let dir = tempfile::tempdir().unwrap();
    let writer =
        ResultsWriter::create(dir.path(), dir.path().join("results.jsonl").to_str()).unwrap();
    let file = dir.path().join("configuration");
    fs::write(&file, b"old").unwrap();
    let recorded = writer.track_file(&file).unwrap();
    assert_eq!(recorded, digest(b"old"));
    fs::write(&file, b"new").unwrap();
    assert!(writer.track_file(&file).is_err());
    assert!(!writer.inputs_stable());
}
#[test]
fn effective_configuration_snapshot_hashes_sources_and_keeps_secrets_private() {
    use clap::Parser;
    let dir = tempfile::tempdir().unwrap();
    let writer =
        ResultsWriter::create(dir.path(), dir.path().join("results.jsonl").to_str()).unwrap();
    let corpus = dir.path().join("tests/sql/correctness");
    fs::create_dir_all(&corpus).unwrap();
    fs::write(
        corpus.join("corpus.toml"),
        "[session]\ntime_zone = \"Asia/Shanghai\"\n",
    )
    .unwrap();
    let source = dir.path().join("runner.conf");
    fs::write(&source, "password=secret").unwrap();
    let mut config = crate::types::RunnerConfig {
        path: Some(source.clone()),
        ..crate::types::RunnerConfig::default()
    };
    config.values.insert("password".into(), "secret".into());
    let cli = crate::Cli::try_parse_from([
        "sql-test",
        "--suite",
        "optimizer",
        "--mode",
        "record",
        "--convert-legacy",
        "--legacy-variant-offset-seconds",
        "-28800",
        "--trino-port",
        "8088",
    ])
    .unwrap();
    let path = writer
        .capture_configuration(
            &cli,
            dir.path(),
            &config,
            &BTreeSet::from([Engine::NovaRocks]),
        )
        .unwrap();
    let text = fs::read_to_string(&path).unwrap();
    assert!(!text.contains("secret"));
    let value: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["source_hashes"]["runner"], digest(b"password=secret"));
    assert_eq!(
        value["client_capabilities"],
        novarocks_test_trino_client::CLIENT_CAPABILITIES
    );
    assert_eq!(value["corpus_session"]["time_zone"], "Asia/Shanghai");
    assert_eq!(value["cli"]["convert_legacy"], true);
    assert_eq!(value["cli"]["legacy_variant_offset_seconds"], -28800);
    assert_eq!(value["cli"]["trino_port"], "8088");
    assert_eq!(
        value["source_hashes"]["corpus_session"],
        hash_file(&corpus.join("corpus.toml")).unwrap()
    );
    assert!(value["cli"].get("mysql").is_none());
    assert!(value["cli"].get("password").is_none());
    assert!(value["cli"].get("ref_host").is_none());
    assert!(writer.inputs_stable());
    fs::write(source, "password=changed").unwrap();
    assert!(!writer.inputs_stable());
}
#[test]
fn effective_configuration_binds_the_role_template_tree_and_its_references() {
    use clap::Parser;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let writer = ResultsWriter::create(root, root.join("results.jsonl").to_str()).unwrap();
    let corpus = root.join("tests/sql/correctness");
    fs::create_dir_all(&corpus).unwrap();
    fs::write(
        corpus.join("corpus.toml"),
        "[session]\ntime_zone = \"UTC\"\n",
    )
    .unwrap();
    let template = root.join("tools/ci/fixtures/system-scenarios-base");
    fs::create_dir_all(template.join("fe")).unwrap();
    fs::create_dir_all(template.join("be/catalog")).unwrap();
    fs::write(template.join("fe/config.properties"), "coordinator=true").unwrap();
    fs::write(template.join("be/config.properties"), "coordinator=false").unwrap();
    let environment_name = format!("NOVAROCKS_ABSENT_{}", now());
    let catalog_path = template.join("be/catalog/lake.properties");
    let catalog_text = format!("s3.aws-secret-key=${{ENV:{environment_name}}}");
    fs::write(&catalog_path, &catalog_text).unwrap();
    let cli = crate::Cli::try_parse_from([
        "sql-test",
        "--suite",
        "optimizer",
        "--cluster-mode",
        "cross-process",
    ])
    .unwrap();
    let config = crate::types::RunnerConfig::default();
    let snapshot = writer
        .capture_configuration(&cli, root, &config, &BTreeSet::from([Engine::NovaRocks]))
        .unwrap();
    let facts: Value = serde_json::from_str(&fs::read_to_string(snapshot).unwrap()).unwrap();

    assert_eq!(
        facts["source_hashes"]["harness"],
        role_template_digest(&template).unwrap()
    );
    assert_eq!(facts["environment"][environment_name], "unset");
    assert!(writer.inputs_stable());

    fs::write(&catalog_path, "changed").unwrap();
    assert!(!writer.inputs_stable());
    fs::write(&catalog_path, catalog_text).unwrap();
    assert!(writer.inputs_stable());

    fs::create_dir(template.join("fe/catalog")).unwrap();
    assert!(!writer.inputs_stable());
}

#[test]
fn declared_environment_distinguishes_unset_and_empty_without_mutating_process_env() {
    let inputs = [EnvInput {
        name: format!("NOVAROCKS_UNSET_{}", now()),
        kind: EnvInputKind::Value,
    }];
    assert_eq!(
        environment_for_inputs(&inputs)
            .unwrap()
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap(),
        "unset"
    );
    assert_ne!(digest(b""), "unset");
}

#[test]
fn comparison_uses_declared_update_counts_not_query_observations() {
    use clap::Parser;
    let dir = tempfile::tempdir().unwrap();
    let (ps, _) = prepared(dir.path());
    let mut case = ps.cases[0].clone();
    let cli = crate::Cli::parse_from(["novarocks-sql-test", "--suite", "unit"]);
    let engines = BTreeSet::from([Engine::NovaRocks]);
    let mut member = json!({"conditions":{"heavy":{"reason":"matrix"},"spark":true},"bindings":{"spark":"identity"}});
    case.steps[0].meta.expect_update_count = Some(crate::types::UpdateCountExpectation::Counted(1));
    let original = comparison(&member, &case, &cli, &engines, "batch").unwrap();
    member["conditions"]["heavy"] = json!(null);
    assert_eq!(
        original,
        comparison(&member, &case, &cli, &engines, "batch").unwrap()
    );
    let mut evidence = CaseEvidence::default();
    for actual in [1, 2] {
        evidence.record(
            &case.steps[0],
            "update_count",
            actual == 1,
            json!({"actual_update_count":actual,"query_id":actual}),
        );
        let oracle = evidence.oracle(&case, &engines, None);
        assert_eq!(oracle["required"][0]["expected_update_count"], 1);
        assert_eq!(
            oracle["executed"][0]["policy"]["actual_update_count"],
            actual
        );
    }
    case.steps[0].meta.expect_update_count = Some(crate::types::UpdateCountExpectation::Counted(2));
    assert_ne!(
        original["criteria_sha256"],
        comparison(&member, &case, &cli, &engines, "batch").unwrap()["criteria_sha256"]
    );
}
