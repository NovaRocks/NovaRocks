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

use super::fixture_batches_for_tests;
use crate::Cli;
use clap::Parser;

#[test]
fn listing_returns_before_invalid_runtime_configuration() {
    for args in [
        vec![
            "novarocks-sql-test",
            "--list-suites",
            "--config",
            "/no/runtime/config",
        ],
        vec![
            "novarocks-sql-test",
            "--list-suites",
            "--suite",
            "all",
            "--config",
            "/no/runtime/config",
        ],
        vec![
            "novarocks-sql-test",
            "--list-declarations",
            "--feature",
            "limit",
            "--config",
            "/no/runtime/config",
        ],
    ] {
        assert_eq!(crate::run_cli(Cli::parse_from(args)).unwrap(), 0);
    }
}

#[test]
fn read_only_preflight_reports_bad_config_and_leaves_requested_output_absent() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("sql-config.toml");
    let results = temp.path().join("results.jsonl");
    std::fs::write(&config, "[broken").unwrap();
    let error = crate::run_cli(Cli::parse_from([
        "novarocks-sql-test",
        "--feature",
        "limit",
        "--check-run-inputs",
        "--config",
        config.to_str().unwrap(),
        "--results-file",
        results.to_str().unwrap(),
    ]))
    .unwrap_err();
    assert!(format!("{error:#}").contains("invalid TOML configuration"));
    assert!(!results.exists());
}

#[test]
fn incompatible_member_topology_is_rejected_before_any_output_or_external_role_write() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("sql-config.toml");
    let results = temp.path().join("results.jsonl");
    let verified = temp.path().join("verified.jsonl");
    let proof = temp.path().join("external");
    let roles = temp.path().join("roles");
    std::fs::write(&config, "").unwrap();
    let selected = "sql-case:optimizer/broadcast_risk_small_build_kept_dist";
    let base = [
        "novarocks-sql-test",
        "--member",
        selected,
        "--config",
        config.to_str().unwrap(),
        "--cluster-mode",
        "all-in-one",
        "--cluster-size",
        "1",
        "--results-file",
        results.to_str().unwrap(),
    ];
    let mut diagnostics = Vec::new();
    for options in [
        &["--check-run-inputs"][..],
        &[
            "--notify-verified-step",
            "optimizer/broadcast_risk_small_build_kept_dist/1",
            "--verified-step-output",
            verified.to_str().unwrap(),
        ][..],
        &[
            "--prepare-fixture-catalogs",
            proof.to_str().unwrap(),
            "--external-coordinator-etc-dir",
            roles.to_str().unwrap(),
            "--external-worker-etc-dir",
            roles.to_str().unwrap(),
        ][..],
    ] {
        let error = crate::run_cli(Cli::parse_from(
            base.iter().copied().chain(options.iter().copied()),
        ))
        .unwrap_err();
        let diagnostic = format!("{error:#}");
        let topology_line = diagnostic
            .lines()
            .find(|line| line.contains("--cluster-size 3"))
            .expect("per-member exact topology diagnostic");
        assert!(topology_line.contains(selected));
        assert!(
            topology_line
                .contains("case_conditions.broadcast_risk_small_build_kept_dist.real_backends")
        );
        diagnostics.push(
            topology_line
                .split("; effective invocation")
                .next()
                .unwrap()
                .to_owned(),
        );
    }
    assert!(diagnostics.windows(2).all(|pair| pair[0] == pair[1]));
    for output in [results, verified, proof, roles] {
        assert!(!output.exists(), "{}", output.display());
    }
}

#[test]
fn incompatible_storage_reports_each_selected_requirement_before_shared_inputs() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("sql-config.toml");
    let results = temp.path().join("results.jsonl");
    std::fs::write(&config, "[env]\nfixture_object_store_kind = 'aliyun-oss'\n").unwrap();
    let args = [
        "novarocks-sql-test",
        "--config",
        config.to_str().unwrap(),
        "--cluster-mode",
        "cross-process",
        "--cluster-size",
        "3",
        "--results-file",
        results.to_str().unwrap(),
        "--member",
        "sql-case:mv-storage/mv_lake_wipe_rebuild",
        "--member",
        "sql-case:tpc-h/q2",
        "--member",
        "sql-case:filter/filter_basic_comparison",
    ];
    let formal = crate::run_cli(Cli::parse_from(args)).unwrap_err();
    let check = crate::run_cli(Cli::parse_from(
        args.into_iter().chain(["--check-run-inputs"]),
    ))
    .unwrap_err();
    let diagnostic = format!("{formal:#}");
    assert_eq!(diagnostic, format!("{check:#}"));
    assert!(diagnostic.lines().any(|line| {
        line.contains("sql-case:mv-storage/mv_lake_wipe_rebuild")
            && line.contains("exclusive_fixture.iceberg_rest_uri")
    }));
    assert!(diagnostic.lines().any(|line| {
        line.contains("sql-case:tpc-h/q2")
            && line.contains("prepared_dataset requires the shared MinIO fixture")
    }));
    assert!(!diagnostic.contains("sql-case:filter/filter_basic_comparison"));
    assert!(!results.exists());
}

#[test]
fn lifecycle_audits_get_fresh_roles_alongside_writes_and_clean_datasets() {
    use novarocks_cluster_harness::LaunchProfile::{FaultScenario, Performance};
    let cli = Cli::try_parse_from([
        "runner",
        "--feature",
        "query.recovery",
        "--member",
        "sql-case:iceberg-dml/writer_open_partition_limit",
        "--member",
        "sql-case:tpc-h/q2",
    ])
    .unwrap();
    let root = crate::resolve_repo_root().unwrap();
    let configs = crate::build_suite_configs(&root).unwrap();
    let members = crate::functional_members(&configs).unwrap();
    let selection = crate::select_features(&cli, &members, &configs).unwrap();
    let suites = selection.cases.keys().cloned().collect::<Vec<_>>();
    let sources = crate::fixture_context::selected_sources(&cli, &root, &suites, &configs).unwrap();
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let selected = crate::fixture_context::filter_selected_sources(
        &cli,
        &sources,
        &configs,
        Some(&selection.cases),
        &meta,
        &marker,
    )
    .unwrap();
    assert_eq!(selected.files["query-lifecycle"].len(), 2);
    assert_eq!(
        selected.files["tpc-h"],
        [configs["tpc-h"].sql_dir.join("q2.sql")]
    );
    assert!(
        selected.requirements["query-lifecycle"]
            .values()
            .any(|requirements| requirements.fault_profile)
    );
    let batches = fixture_batches_for_tests(&selected.requirements);
    assert_eq!(batches.len(), 3);
    assert_eq!(batches[0].variant.profile, FaultScenario);
    assert_eq!(batches[0].variant, batches[1].variant);
    assert_eq!(batches[0].cases["iceberg-dml"].len(), 1);
    assert_eq!(batches[1].cases.len(), 1);
    assert_eq!(batches[1].cases["query-lifecycle"].len(), 2);
    assert!(batches[2].cases.contains_key("tpc-h"));
    assert_eq!(batches[2].variant.profile, Performance);
    let plan = batches[2].record(2);
    assert_eq!(plan["members"], serde_json::json!(["sql-case:tpc-h/q2"]));
    assert_eq!(plan["fixture"], "dataset/tpc-h/1");
    assert_eq!(plan["storage"], "minio");
    assert_eq!(plan["profile"], "performance");
}

#[test]
fn exclusive_fixture_keys_are_reported_per_member_before_any_output() {
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join("fixture.toml");
    let results = directory.path().join("results.jsonl");
    let failures = directory.path().join("failures");
    std::fs::write(
        &config,
        r#"
[env]
iceberg_rest_uri = "http://127.0.0.1:1"
iceberg_rest_warehouse = "s3://warehouse/shared/stock"
iceberg_rest_mv_uri = "http://127.0.0.1:2"
iceberg_rest_mv_warehouse = "s3://warehouse/shared/mv"
oss_endpoint = "http://127.0.0.1:3"
oss_ak = "fixture-test-key"
oss_sk = "fixture-test-secret"
"#,
    )
    .unwrap();
    let args = [
        "novarocks-sql-test",
        "--config",
        config.to_str().unwrap(),
        "--results-file",
        results.to_str().unwrap(),
        "--failure-artifact-dir",
        failures.to_str().unwrap(),
        "--cluster-mode",
        "cross-process",
        "--cluster-size",
        "3",
        "--member",
        "sql-case:filter/filter_basic_comparison",
        "--member",
        "sql-case:mv-storage/mv_actual_storage_mapping",
        "--member",
        "sql-case:mv-storage/mv_publication_external_held",
    ];
    let execute = crate::run_cli(Cli::parse_from(args)).unwrap_err();
    let preflight = crate::run_cli(Cli::parse_from(
        args.into_iter().chain(["--check-run-inputs"]),
    ))
    .unwrap_err();
    let diagnostic = format!("{execute:#}");
    assert_eq!(diagnostic, format!("{preflight:#}"));
    let storage = diagnostic
        .lines()
        .find(|line| line.contains("sql-case:mv-storage/mv_actual_storage_mapping"))
        .unwrap();
    assert!(
        storage.contains("exclusive_fixture.iceberg_rest_mv_uri"),
        "{storage}"
    );
    assert!(
        !storage.contains("publication_hook_control_uri"),
        "{storage}"
    );
    let held = diagnostic
        .lines()
        .find(|line| line.contains("sql-case:mv-storage/mv_publication_external_held"))
        .unwrap();
    assert!(
        held.contains("exclusive_fixture.publication_hook_control_uri"),
        "{held}"
    );
    assert!(
        held.contains("exclusive_fixture.iceberg_rest_mv_uri"),
        "{held}"
    );
    assert!(
        !diagnostic.contains("sql-case:filter/filter_basic_comparison"),
        "{diagnostic}"
    );
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn listing_reports_the_engine_plan_that_execution_reads() {
    let directory = tempfile::tempdir().unwrap();
    let sql = directory.path().join("sql");
    std::fs::create_dir(&sql).unwrap();
    std::fs::write(
        sql.join("mixed.sql"),
        "-- query 1\nSELECT 1;\n-- query 2\n-- @non_trino=accepted difference\nSELECT 2;\n",
    )
    .unwrap();
    let root = crate::resolve_repo_root().unwrap();
    let configs = crate::build_suite_configs(&root).unwrap();
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let select = |mode: &[&str]| {
        let cli = Cli::try_parse_from(
            [
                "runner",
                "--suite",
                "project",
                "--sql-dir",
                sql.to_str().unwrap(),
            ]
            .iter()
            .chain(mode),
        )
        .unwrap();
        let suites = ["project".to_owned()];
        let sources =
            crate::fixture_context::selected_sources(&cli, &root, &suites, &configs).unwrap();
        crate::fixture_context::filter_selected_sources(
            &cli, &sources, &configs, None, &meta, &marker,
        )
        .unwrap()
    };
    let selected = select(&["--mode", "record"]);
    let plan = &selected.plans["project"]["mixed"];
    assert_eq!(plan.writable, [1, 2]);
    let declared = plan.declaration();
    assert_eq!(
        declared["engines"],
        serde_json::json!(["novarocks", "trino"])
    );
    assert_eq!(declared["writable_steps"], serde_json::json!([1, 2]));
    assert_eq!(declared["exceptions"][0]["step"], 2);
    assert_eq!(
        declared["exceptions"][0]["policy"]["reason"],
        "accepted difference"
    );
    let verified = select(&[]).plans["project"]["mixed"].declaration();
    assert_eq!(verified["engines"], serde_json::json!(["novarocks"]));
    assert_eq!(verified["writable_steps"], serde_json::json!([]));
    // Reading the selection leaves the case directory as the author wrote it.
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
}

fn mysql_suite_with_product_reads() -> tempfile::TempDir {
    use std::fs;
    let root = tempfile::tempdir().unwrap();
    let suite = root.path().join("tests/sql/correctness/mysql");
    fs::create_dir_all(suite.join("sql")).unwrap();
    let path = suite.join("suite.toml");
    fs::write(
        &path,
        r#"
[functional]
primary = "mysql"
[conditions]
catalogs = ["mysql"]
explicit_only = true
heavy = { reason = "fixture", detail = "Isolated MySQL instance" }
engine_scope = { engines = ["trino"], reason = "Connector pending" }
[case_conditions.orders]
engine_scope = { engines = ["novarocks", "trino"] }
[case_conditions.receipt]
catalogs = ["mysql", "mysql_ro"]
"#,
    )
    .unwrap();
    for name in ["orders", "receipt"] {
        fs::write(suite.join(format!("sql/{name}.sql")), "SELECT 1;").unwrap();
    }
    root
}

#[test]
fn mysql_eligibility_is_per_case_and_does_not_change_ownership() {
    let root = mysql_suite_with_product_reads();
    let path = root.path().join("tests/sql/correctness/mysql/suite.toml");
    let suites = crate::build_suite_configs(root.path()).unwrap();
    let members = crate::functional_members(&suites).unwrap();
    let manifest = &suites["mysql"].manifest;
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let select = |cli: &Cli, cases: Option<&crate::suite_manifest::FeatureCases>| {
        let sources =
            crate::fixture_context::selected_sources(cli, root.path(), &["mysql".into()], &suites)?;
        crate::fixture_context::filter_selected_sources(
            cli, &sources, &suites, cases, &meta, &marker,
        )
    };
    let regular = Cli::parse_from(["runner", "--suite", "all"]);
    assert!(
        select(&regular, None)
            .unwrap()
            .active_suite_names()
            .is_empty()
    );
    let explicit = Cli::parse_from(["runner", "--suite", "mysql", "--include-explicit"]);
    assert_eq!(
        select(&explicit, None).unwrap().files["mysql"],
        [suites["mysql"].sql_dir.join("orders.sql")]
    );
    for (case, key) in [
        ("orders", "case_conditions.orders.engine_scope"),
        ("receipt", "conditions.engine_scope"),
    ] {
        let req = manifest.requirements(&path, case);
        assert!(req.explicit_only());
        assert!(req.requires_mysql() && !req.requires_rest());
        assert_eq!(req.mysql_versions(), &[8, 9]);
        let conditions = serde_json::json!(req);
        assert_eq!(conditions["sources"]["engine_scope"][0]["key"], key);
        if case == "orders" {
            assert!(conditions["engine_scope"].get("reason").is_none());
        }
    }
    for args in [
        &[][..],
        &["--engine", "novarocks"],
        &["--mode", "diff"],
        &["--mode", "record"],
        &["--mode", "record", "--engine", "novarocks"],
        &["--engine", "trino"],
        &["--mode", "record", "--engine", "trino"],
    ] {
        let cli = Cli::parse_from(
            ["runner", "--feature", "mysql"]
                .into_iter()
                .chain(args.iter().copied()),
        );
        let selection = crate::select_features(&cli, &members, &suites).unwrap();
        assert_eq!(selection.report.members.len(), 2);
        assert_eq!(manifest.paused_reason("orders", &cli), None);
        let active = select(&cli, Some(&selection.cases)).unwrap();
        assert!(active.load_errors().is_empty());
        assert!(active.requirements["mysql"].contains_key("orders"));
        assert_eq!(
            active.requirements["mysql"].contains_key("receipt"),
            args.contains(&"trino")
        );
        if args.contains(&"trino") {
            assert!(selection.report.paused.is_empty());
        } else {
            let [paused] = selection.report.paused.as_slice() else {
                panic!("only receipt should be paused for {args:?}");
            };
            assert_eq!(paused.id, "sql-case:mysql/receipt");
            assert_eq!(paused.reason, "Connector pending");
        }
    }
    let cli = Cli::parse_from(["runner", "--member", "sql-case:mysql/receipt"]);
    let selection = crate::select_features(&cli, &members, &suites).unwrap();
    assert_eq!(selection.report.members.len(), 1);
    assert_eq!(selection.report.paused[0].id, "sql-case:mysql/receipt");
    let Err(error) = select(&cli, Some(&selection.cases)) else {
        panic!("an explicit, entirely paused execution must report its reason");
    };
    assert!(error.to_string().contains("Connector pending"));
}

#[test]
fn mysql_listing_retains_paused_inputs_but_only_batches_active_members() {
    let root = mysql_suite_with_product_reads();
    let suites = crate::build_suite_configs(root.path()).unwrap();
    let members = crate::functional_members(&suites).unwrap();
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let cli = Cli::parse_from(["runner", "--list-declarations", "--feature", "mysql"]);
    let selection = crate::select_features(&cli, &members, &suites).unwrap();
    let sources =
        crate::fixture_context::selected_sources(&cli, root.path(), &["mysql".into()], &suites)
            .unwrap();
    let listed = crate::fixture_context::filter_selected_sources(
        &cli,
        &sources,
        &suites,
        Some(&selection.cases),
        &meta,
        &marker,
    )
    .unwrap();
    let declaration = crate::results_record::declarations(
        root.path(),
        &suites,
        &members,
        Some(&selection),
        Some(&listed),
        Some(&cli),
        &meta,
        &marker,
    )
    .unwrap();
    let cases = declaration["suites"][0]["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2);
    assert!(cases[0]["disabled_reason"].is_null());
    assert_eq!(cases[1]["id"], "sql-case:mysql/receipt");
    assert_eq!(cases[1]["disabled_reason"], "Connector pending");
    assert_eq!(declaration["selection"]["paused"][0]["id"], cases[1]["id"]);
    for case in cases {
        assert_eq!(case["mysql_versions"], serde_json::json!([8, 9]));
        assert!(
            case["owned_inputs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|input| input["path"] == crate::mysql::SHOP && input["kind"] == "container")
        );
    }
    let batches = declaration["batch_requirements"].as_array().unwrap();
    assert!(!batches.is_empty());
    assert!(
        batches
            .iter()
            .all(|batch| batch["cases"] == serde_json::json!(["orders"]))
    );
}

#[test]
fn mysql_version_expansion_preserves_the_requested_service_set() {
    use crate::config::FixtureStorageKind::Minio;
    let manifest = crate::SuiteManifest::parse(
        r#"
[case_conditions.orders]
catalogs = ["mysql"]
[case_conditions.cross]
catalogs = ["mysql", "ice_rest"]
[case_conditions.only9]
catalogs = ["mysql"]
mysql_versions = [9]
mysql_version_reason = "MySQL 9 metadata"
"#,
    )
    .unwrap();
    let expand = |case, lines: &[u8]| {
        let req = manifest.requirements(std::path::Path::new("suite.toml"), case);
        crate::run_variant::RunVariant::bind(&req, Minio, None)
            .unwrap()
            .expand(&req, lines)
            .into_iter()
            .map(|v| (v.fixture.mysql, v.fixture.storage))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        expand("orders", &[8, 8, 9]),
        [(Some(8), None), (Some(9), None)]
    );
    assert_eq!(expand("cross", &[9]), [(Some(9), Some(Minio))]);
    assert_eq!(expand("only9", &[8, 9]), [(Some(9), None)]);
    assert!(expand("only9", &[8]).is_empty());
    assert_eq!(expand("ordinary", &[8, 9]), [(None, Some(Minio))]);
}

#[test]
fn mysql_shared_input_is_bound_from_the_attempt_files() {
    use std::collections::BTreeMap;
    let root = mysql_suite_with_product_reads();
    let path = root.path().join(crate::mysql::SHOP);
    let bind = || {
        let mut bound = BTreeMap::new();
        crate::mysql::Inputs::default().shop(root.path(), &mut bound)?;
        anyhow::Ok(bound)
    };
    assert!(bind().unwrap_err().to_string().contains("shop.sql"));
    for script in [
        "INSERT INTO customers VALUES (7);",
        "INSERT INTO customers VALUES (9);",
    ] {
        std::fs::write(&path, script).unwrap();
        assert_eq!(
            bind().unwrap()["shop.sql"],
            crate::results_record::digest(script.as_bytes())
        );
    }
}

#[test]
fn mysql_version_restriction_explains_empty_intersection_and_respects_suite_pause() {
    let mut manifest = crate::SuiteManifest::parse(
        r#"
[conditions]
catalogs = ["mysql"]
[case_conditions.special]
mysql_versions = [9]
mysql_version_reason = "Needs MySQL 9"
"#,
    )
    .unwrap();
    let req = manifest.requirements(std::path::Path::new("suite.toml"), "special");
    req.validate_declarations().unwrap();
    assert_eq!(req.mysql_versions(), &[9]);
    let cli = Cli::parse_from(["runner", "--suite", "mysql", "--mysql-version", "8"]);
    assert_eq!(
        manifest.paused_reason("special", &cli),
        Some("Needs MySQL 9")
    );
    assert_eq!(manifest.paused_reason("orders", &cli), None);
    let both = Cli::parse_from([
        "runner",
        "--suite",
        "mysql",
        "--mysql-version",
        "8",
        "--mysql-version",
        "9",
    ]);
    assert_eq!(manifest.paused_reason("special", &both), None);
    let list = Cli::parse_from(["runner", "--list-declarations"]);
    assert_eq!(manifest.paused_reason("special", &list), None);
    manifest.disabled_reason = Some("Suite paused".into());
    assert_eq!(
        manifest.paused_reason("special", &cli),
        Some("Suite paused")
    );
}

#[test]
fn malformed_engine_scopes_and_version_restrictions_are_rejected() {
    for condition in [
        "engine_scope = { engines = [] }",
        "engine_scope = { engines = ['trino'] }",
        "engine_scope = { engines = ['trino'], reason = ' ' }",
        "engine_scope = { engines = ['novarocks', 'novarocks'] }",
        "engine_scope = { engines = ['mysql'], reason = 'Not an engine' }",
        "mysql_versions = [5]\nmysql_version_reason = 'Unsupported line'",
        "mysql_versions = []\nmysql_version_reason = 'Empty'",
        "mysql_versions = [9]",
        "mysql_versions = [8]\nmysql_version_reason = ' '",
        "mysql_version_reason = 'Missing line'",
        "catalogs = ['ice_rest']\nmysql_versions = [8]\nmysql_version_reason = 'No MySQL'",
    ] {
        let content =
            format!("[conditions]\ncatalogs = ['mysql']\n[case_conditions.test]\n{condition}");
        let result = crate::SuiteManifest::parse(&content).and_then(|manifest| {
            manifest
                .requirements(std::path::Path::new("suite.toml"), "test")
                .validate_declarations()
        });
        assert!(result.is_err(), "{condition}");
    }
}

#[test]
fn mysql_preflight_checks_every_selected_image_before_starting_any_service() -> anyhow::Result<()> {
    use std::fs;
    let root = mysql_suite_with_product_reads();
    let path = root.path();
    fs::create_dir_all(path.join("docker/fixture-inputs"))?;
    fs::create_dir_all(path.join("docker/iceberg-rest"))?;
    fs::copy(
        crate::resolve_repo_root()?.join("docker/fixture-inputs/versions.json"),
        path.join("docker/fixture-inputs/versions.json"),
    )?;
    fs::write(path.join(crate::mysql::SHOP), "SELECT 1;")?;
    // No service is contacted. Simulate a missing later line with the real
    // executable boundary, leaving the first checked image available.
    fs::write(
        path.join("docker/iceberg-rest/sql_inputs.py"),
        r#"
from pathlib import Path
import sys
assert sys.argv[1] == 'mysql'
root = Path(__file__).parent
with (root / 'checked').open('a') as out:
    print(sys.argv[2], file=out)
if ':9.' in sys.argv[2]:
    sys.exit(2)
print('sha256:' + '8' * 64)
"#,
    )?;
    let suites = crate::build_suite_configs(path)?;
    let meta = regex::Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$")?;
    let marker = regex::Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$")?;
    let mut cli = Cli::try_parse_from([
        "runner",
        "--suite",
        "mysql",
        "--include-explicit",
        "--engine",
        "trino",
        "--reference-url",
        "http://localhost:8080",
        "--check-run-inputs",
    ])?;
    let sources = crate::fixture_context::selected_sources(&cli, path, &["mysql".into()], &suites)?;
    let selected = crate::fixture_context::filter_selected_sources(
        &cli, &sources, &suites, None, &meta, &marker,
    )?;
    let mut config = crate::types::RunnerConfig::default();
    config.values.insert(
        "fixture_object_store_kind".into(),
        "invalid-unused-storage".into(),
    );
    let check = |cli: &Cli| {
        crate::check_selected_run_inputs(
            cli,
            path,
            &config,
            &selected,
            &mut crate::run_inputs::Issues::default(),
        )
    };
    assert!(
        check(&cli)
            .err()
            .unwrap()
            .to_string()
            .contains("--mysql-version")
    );
    cli.mysql_version = vec![8, 8, 9];
    let error = check(&cli).err().unwrap().to_string();
    assert!(
        error.contains("mysql-9")
            && error.contains("mysql/orders")
            && error.contains("mysql/receipt"),
        "{error}"
    );
    cli.mysql_version = vec![8, 8];
    let checked = check(&cli)?;
    assert!(checked.shared.is_none() && checked.storage_kind.is_none());
    assert_eq!(checked.variants["mysql"]["orders"].len(), 1);
    Ok(())
}
