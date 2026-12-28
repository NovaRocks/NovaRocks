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
    let selection = crate::select_features(&cli.feature, &cli.member, &members, &configs).unwrap();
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
