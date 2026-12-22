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

//! Source framing, directive parsing and validation precede scenario execution.

use super::super::*;
use super::meta_re;
use regex::Regex;

#[test]
fn source_frames_preserve_marked_byte_ranges_and_empty_steps() {
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let source = "-- café\r\n-- query 1\r\nSELECT 1;\r\n-- query 2\r\n-- metadata only\r\n-- query 3\nSELECT 1;\n";
    let frames = frame_case_source(source, &marker).unwrap();
    assert_eq!(&source[frames.file_preface], "-- café\r\n");
    assert_eq!(frames.sections.len(), 3);
    assert_eq!(
        frames.sections.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        &source[frames.sections[0].1.clone()],
        "-- query 1\r\nSELECT 1;\r\n"
    );
    assert_eq!(
        &source[frames.sections[1].1.clone()],
        "-- query 2\r\n-- metadata only\r\n"
    );
    assert_eq!(
        &source[frames.sections[2].1.clone()],
        "-- query 3\nSELECT 1;\n"
    );
    assert!(frame_case_source("-- query 1\nSELECT 1;\n-- query 3\nSELECT 2;", &marker).is_err());
}

#[test]
fn source_frames_keep_unmarked_line_rules_and_local_directives() {
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let meta = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let source = "-- comment ending in semicolon;\r\n-- @expect_trino_error=SYNTAX_ERROR,USER_ERROR\nSELECT @x;\r\nSELECT 1;\n-- trailing comment\n";
    let frames = frame_case_source(source, &marker).unwrap();
    assert_eq!(frames.file_preface, 0..source.len());
    assert_eq!(frames.sections.len(), 2);
    let mut seen = Vec::new();
    for (number, range) in frames.sections {
        let lines = source[range]
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>();
        let (controls, sql) = extract_meta_and_sql(&lines, &meta).unwrap();
        seen.push((number, controls.expect_trino_error.is_some(), sql));
    }
    assert_eq!(
        seen,
        vec![
            (1, true, "SELECT @x;".into()),
            (2, false, "SELECT 1;".into())
        ]
    );
    let decorative = "-- query 14\nSELECT 1; SELECT 2;\nSELECT 3";
    let frames = frame_case_source(decorative, &marker).unwrap();
    assert_eq!(
        frames.sections.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        &decorative[frames.sections[0].1.clone()],
        "-- query 14\nSELECT 1; SELECT 2;\n"
    );
    assert_eq!(&decorative[frames.sections[1].1.clone()], "SELECT 3");
}

#[test]
fn parse_meta_collects_explain_contains() {
    let re = meta_re();
    let lines = vec![
        "-- @explain_contains=INNER JOIN".to_string(),
        "-- @explain_contains=stats={rows=".to_string(),
    ];
    let meta = parse_meta(&lines, &re).expect("parse ok");
    assert_eq!(
        meta.explain_contains,
        vec!["INNER JOIN".to_string(), "stats={rows=".to_string()],
    );
}

#[test]
fn parse_meta_collects_explain_not_contains() {
    let re = meta_re();
    let lines = vec![
        "-- @explain_not_contains=LogicalJoin".to_string(),
        "-- @explain_not_contains=ShuffleExchange".to_string(),
    ];
    let meta = parse_meta(&lines, &re).expect("parse ok");
    assert_eq!(
        meta.explain_not_contains,
        vec!["LogicalJoin".to_string(), "ShuffleExchange".to_string()],
    );
}

#[test]
fn parse_meta_parses_normalize_explain_timing() {
    let re = meta_re();
    let lines = vec!["-- @normalize_explain_timing=true".to_string()];
    let meta = parse_meta(&lines, &re).expect("parse ok");
    assert!(meta.normalize_explain_timing);
}

#[test]
fn publication_fault_timing_preserves_default_and_rejects_empty_unknown_or_duplicate() {
    let re = meta_re();
    assert!(
        parse_meta(&[], &re)
            .unwrap()
            .publication_catalog_fault_timing
            .is_none()
    );
    for (name, expected) in [
        (
            "before-statement",
            PublicationCatalogFaultTiming::BeforeStatement,
        ),
        (
            "after-coordinator-exit",
            PublicationCatalogFaultTiming::AfterCoordinatorExit,
        ),
    ] {
        let meta = parse_meta(
            &[format!("-- @publication_catalog_fault_timing={name}")],
            &re,
        )
        .unwrap();
        assert_eq!(meta.publication_catalog_fault_timing, Some(expected));
        assert_eq!(
            merge_meta(&meta, &QueryMeta::default()).publication_catalog_fault_timing,
            Some(expected)
        );
    }
    for raw in ["", "after-restart", "before-start"] {
        assert!(
            parse_meta(
                &[format!("-- @publication_catalog_fault_timing={raw}")],
                &re
            )
            .is_err()
        );
    }
    assert!(
        parse_meta(
            &[
                "-- @publication_catalog_fault_timing=before-statement".into(),
                "-- @publication_catalog_fault_timing=after-coordinator-exit".into(),
            ],
            &re
        )
        .is_err()
    );
}

#[test]
fn publication_fault_target_names_are_exact_and_malformed_metadata_is_rejected() {
    let meta = parse_meta(
        &["-- @publication_catalog_fault_target=namespace=ns,table=a_mv".into()],
        &meta_re(),
    )
    .unwrap();
    assert_eq!(
        meta.publication_catalog_fault_target,
        Some(PublicationCatalogFaultTarget::Table {
            namespace: "ns".into(),
            table: "a_mv".into(),
        })
    );
    for (raw, logical) in [(r#""a b""#, "a b"), (r#""a%20b""#, "a%20b")] {
        let parsed =
            parse_publication_catalog_fault_target(&format!("namespace=ns,table={raw}")).unwrap();
        assert_eq!(
            parsed,
            PublicationCatalogFaultTarget::Table {
                namespace: "ns".into(),
                table: logical.into(),
            }
        );
    }
    assert_eq!(
        merge_meta(&meta, &QueryMeta::default()).publication_catalog_fault_target,
        meta.publication_catalog_fault_target
    );
    for raw in [
        "",
        "table=a_mv",
        "namespace=ns",
        "namespace=,table=a_mv",
        "namespace=ns,table=",
        "namespace=ns,table=*",
        "namespace=ns.*,table=a_mv",
        "namespace=IF EXISTS ns,table=a_mv",
        "namespace=ns,table=a_mv FORCE",
        "namespace=ns,table=a_mv;DROP TABLE x.y",
        "namespace=ns,namespace=other,table=a_mv",
        "namespace=ns,table=a_mv,extra=bad",
        "namespace=ns,table=a_mv,view=b_mv",
        "namespace=ns,view=a_mv,table=b_mv",
        "namespace=ns,view=a_mv,view=b_mv",
    ] {
        assert!(
            parse_meta(
                &[format!("-- @publication_catalog_fault_target={raw}")],
                &meta_re()
            )
            .is_err(),
            "accepted {raw:?}"
        );
    }
    assert!(
        parse_meta(
            &[
                "-- @publication_catalog_fault_target=namespace=ns,table=a_mv".into(),
                "-- @publication_catalog_fault_target=namespace=other,table=a_mv".into(),
            ],
            &meta_re()
        )
        .is_err()
    );
}

#[test]
fn definition_fault_targets_keep_tokens_without_weakening_bound_names() {
    let line = "-- @publication_catalog_fault_target=namespace=ns_${uuid0},table=t_${case_id}";
    assert!(parse_meta(&[line.into()], &meta_re()).is_err());
    let definition = parse_meta_with_name_binding(
        &[line.into()],
        &meta_re(),
        production_sql_error_descriptors(),
        MetadataNameBinding::LiteralDefinition,
        None,
    )
    .unwrap();
    assert_eq!(
        definition.publication_catalog_fault_target,
        Some(PublicationCatalogFaultTarget::Table {
            namespace: "ns_${uuid0}".into(),
            table: "t_${case_id}".into(),
        })
    );
    for raw in [
        "namespace=ns_${uuid0};DROP TABLE x.y,table=t",
        "namespace=ns_${uuid0}.other,table=t",
        "namespace=ns_${uuid0}/other,table=t",
        "namespace=ns_${uuid0,table=t",
        "namespace=ns_${},table=t",
        "namespace=ns_${uuid0},namespace=other,table=t",
        "namespace=ns_${uuid0},table=*",
    ] {
        assert!(parse_definition_publication_catalog_fault_target(raw).is_err());
    }
}

#[test]
fn actual_catalog_isolation_definition_retains_every_fault_control() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../correctness/mv-storage/sql/mv_catalog_isolation.sql");
    let source = fs::read_to_string(&path).unwrap();
    let variables = crate::extension_manifest::literal_placeholder_variables(&source);
    let marker = Regex::new(r"(?i)^--\s*query\s+(\d+)(?:\s+.*)?$").unwrap();
    let case =
        load_sql_case_from_file_preserving_placeholders(&path, &meta_re(), &marker, &variables)
            .unwrap()
            .unwrap();
    assert_eq!(case.steps.len(), 8);
    let restart = &case.steps[1];
    assert_eq!(restart.query_number, 2);
    assert!(restart.meta.restart_fe_after_step);
    assert!(restart.meta.skip_result_check);
    assert_eq!(restart.sql.trim(), "SELECT 1;");
    let fault = &case.steps[2];
    assert_eq!(fault.query_number, 3);
    assert!(fault.meta.publication_catalog_fault.is_some());
    assert_eq!(
        fault.meta.publication_catalog_fault_target,
        Some(PublicationCatalogFaultTarget::MaterializedViewStorage(
            IcebergViewFixtureTarget {
                catalog: None,
                namespace: "ns_${uuid0}".into(),
                view: "a_mv".into(),
            },
        ))
    );
    assert_eq!(fault.meta.publication_catalog_fault_timing, None);
    assert!(!fault.meta.restart_fe_after_step);
    assert!(
        fault
            .sql
            .contains("FROM system.runtime.materialized_view_states")
    );
    assert!(fault.meta.expect_trino_error.is_none());
    assert_eq!(fault.meta.result_rows_count, Some(1));
    assert_eq!(fault.meta.result_rows_expect.len(), 2);
    assert!(fault.sql.contains("manageability"));
    assert!(fault.sql.contains("manageability_reason"));
    assert!(case.steps[0].sql.contains("ice_rest.ns_${uuid0}"));
}

#[test]
fn publication_fault_target_uses_the_real_case_namespace_rewrite_before_parsing() {
    let dir = tempfile::tempdir().unwrap();
    let raw = "-- @sequential=true\n-- query 1\nCREATE SCHEMA c.ns_${uuid0};\n-- query 2\n-- @publication_catalog_fault=table-load,corrupt-package\n-- @publication_catalog_fault_target=namespace=ns_${uuid0},view=a_mv\nSELECT 1;\n";
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    let variables = crate::fixture_context::test_variables(&["left", "right"]);
    let mut targets = Vec::new();
    for name in ["left", "right"] {
        let path = dir.path().join(format!("{name}.sql"));
        fs::write(&path, raw).unwrap();
        let case = load_sql_case_from_file(&path, &meta_re(), &marker, &variables)
            .unwrap()
            .unwrap();
        let target = case.steps[1]
            .meta
            .publication_catalog_fault_target
            .as_ref()
            .unwrap();
        let PublicationCatalogFaultTarget::MaterializedViewStorage(target) = target else {
            panic!("fault target must remain a public view through namespace binding");
        };
        let case_vars = case_placeholder_variables(&variables, name).unwrap();
        let old_namespace = format!("ns_{}", case_vars["uuid0"]);
        assert_eq!(
            Some(&target.namespace),
            case.namespace_rewrites.get(&old_namespace)
        );
        assert_eq!(target.view, "a_mv");
        assert!(
            case.steps[0]
                .sql
                .contains(&format!("c.{}", target.namespace))
        );
        assert!(!target.namespace.contains("${"));
        targets.push(target.namespace.clone());
    }
    assert_ne!(targets[0], targets[1]);
}

#[test]
fn parse_meta_parses_typed_publication_catalog_fault() {
    let re = meta_re();
    let lines =
        vec!["-- @publication_catalog_fault=table-commit,after-commit-before-response".to_string()];
    let meta = parse_meta(&lines, &re).expect("parse publication catalog fault");
    assert_eq!(
        meta.publication_catalog_fault,
        Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableCommit,
            fault: PublicationCatalogFault::AfterCommitBeforeResponse,
        })
    );
}

#[test]
fn parse_meta_parses_catalog_discovery_and_package_read_faults() {
    let re = meta_re();
    for (directive, expected) in [
        (
            "-- @publication_catalog_fault=namespace-list,incomplete-discovery",
            PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::NamespaceList,
                fault: PublicationCatalogFault::IncompleteDiscovery,
            },
        ),
        (
            "-- @publication_catalog_fault=table-load,corrupt-package",
            PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableLoad,
                fault: PublicationCatalogFault::CorruptPackage,
            },
        ),
    ] {
        let meta =
            parse_meta(&[directive.to_string()], &re).expect("parse catalog observation fault");
        assert_eq!(meta.publication_catalog_fault, Some(expected));
    }
    let error = parse_meta(
        &["-- @publication_catalog_fault=namespace-list,corrupt-package".to_string()],
        &re,
    )
    .expect_err("crossed catalog observation fault must be rejected");
    assert!(error.to_string().contains("action/fault combination"));
}

#[test]
fn parse_meta_parses_inflight_publication_coordinator_kill_fault() {
    let re = meta_re();
    let meta = parse_meta(
        &[
            "-- @publication_catalog_fault=table-commit,after-commit-hold-for-coordinator-kill"
                .to_string(),
        ],
        &re,
    )
    .expect("parse in-flight coordinator kill fault");
    assert_eq!(
        meta.publication_catalog_fault,
        Some(PublicationCatalogFaultDirective {
            action: PublicationCatalogAction::TableCommit,
            fault: PublicationCatalogFault::AfterCommitHoldForCoordinatorKill,
        })
    );
}

#[test]
fn parse_meta_pairs_pre_requirement_holds_with_concurrent_shell() {
    let re = meta_re();
    for (fault_name, fault) in [
        (
            "before-dispatch-hold-for-concurrent-shell",
            PublicationCatalogFault::BeforeDispatchHoldForConcurrentShell,
        ),
        (
            "before-requirement-check-hold-for-concurrent-shell",
            PublicationCatalogFault::BeforeRequirementCheckHoldForConcurrentShell,
        ),
    ] {
        let meta = parse_meta(
            &[
                format!("-- @publication_catalog_fault=table-commit,{fault_name}"),
                "-- @publication_catalog_concurrent_shell=printf 'advance table\\n'".to_string(),
            ],
            &re,
        )
        .expect("parse concurrent publication hold");

        assert_eq!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action: PublicationCatalogAction::TableCommit,
                fault,
            })
        );
        assert_eq!(
            meta.publication_catalog_concurrent_shell.as_deref(),
            Some("printf 'advance table\\n'")
        );
    }

    let error = parse_meta(
        &[
            "-- @publication_catalog_fault=stage-create,before-dispatch-hold-for-concurrent-shell"
                .to_string(),
        ],
        &re,
    )
    .expect_err("concurrent mutation hold is valid only for an existing table commit");
    assert!(
        error.to_string().contains("action/fault combination"),
        "{error:#}"
    );
}

#[test]
fn parse_meta_parses_forbidden_before_dispatch_fault_for_mutations_only() {
    let re = meta_re();
    for (action_name, action) in [
        ("stage-create", PublicationCatalogAction::StageCreate),
        ("table-commit", PublicationCatalogAction::TableCommit),
    ] {
        let meta = parse_meta(
            &[format!(
                "-- @publication_catalog_fault={action_name},before-dispatch-forbidden"
            )],
            &re,
        )
        .expect("parse forbidden before-dispatch fault");
        assert_eq!(
            meta.publication_catalog_fault,
            Some(PublicationCatalogFaultDirective {
                action,
                fault: PublicationCatalogFault::BeforeDispatchForbidden,
            })
        );
        assert_eq!(
            meta.publication_catalog_fault.unwrap().fault.as_str(),
            "before-dispatch-forbidden"
        );
    }
    // The existing 400 fault keeps its own name and meaning.
    let meta = parse_meta(
        &["-- @publication_catalog_fault=stage-create,before-dispatch".to_string()],
        &re,
    )
    .expect("parse before-dispatch fault");
    assert_eq!(
        meta.publication_catalog_fault
            .map(|directive| directive.fault),
        Some(PublicationCatalogFault::BeforeDispatch)
    );
    for action_name in ["namespace-list", "table-load"] {
        let error = parse_meta(
            &[format!(
                "-- @publication_catalog_fault={action_name},before-dispatch-forbidden"
            )],
            &re,
        )
        .expect_err("a forbidden answer applies only to a mutation request");
        assert!(
            error.to_string().contains("action/fault combination"),
            "{error:#}"
        );
    }
}

#[test]
fn parse_meta_rejects_unknown_publication_catalog_fault_action() {
    let re = meta_re();
    let lines = vec!["-- @publication_catalog_fault=inspect,before-dispatch".to_string()];
    let error = parse_meta(&lines, &re).expect_err("unknown action must fail closed");
    assert!(
        error
            .to_string()
            .contains("invalid @publication_catalog_fault action")
    );
}

#[test]
fn merge_meta_inherits_explain_contains_from_base_when_override_empty() {
    let base = QueryMeta {
        explain_contains: vec!["X".to_string()],
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta::default();
    let merged = merge_meta(&base, &override_meta);
    assert_eq!(merged.explain_contains, vec!["X".to_string()]);
}

#[test]
fn merge_meta_inherits_explain_not_contains_from_base_when_override_empty() {
    let base = QueryMeta {
        explain_not_contains: vec!["Forbidden".to_string()],
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta::default();
    let merged = merge_meta(&base, &override_meta);
    assert_eq!(merged.explain_not_contains, vec!["Forbidden".to_string()]);
}

#[test]
fn merge_meta_overrides_explain_not_contains_when_override_present() {
    let base = QueryMeta {
        explain_not_contains: vec!["Base".to_string()],
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta {
        explain_not_contains: vec!["Override".to_string()],
        ..QueryMeta::default()
    };
    let merged = merge_meta(&base, &override_meta);
    assert_eq!(merged.explain_not_contains, vec!["Override".to_string()]);
}

#[test]
fn merge_meta_normalize_timing_is_logical_or() {
    let base = QueryMeta {
        normalize_explain_timing: true,
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta::default();
    let merged = merge_meta(&base, &override_meta);
    assert!(merged.normalize_explain_timing);
}

#[test]
fn parse_meta_parses_fault_injection_directives() {
    let re = meta_re();
    let lines = vec![
        "-- @kill_be_index=1".to_string(),
        "-- @heartbeat_delay_ms=250".to_string(),
        "-- @restart_be_delay_ms=500".to_string(),
    ];

    let meta = parse_meta(&lines, &re).expect("parse ok");

    assert_eq!(meta.kill_be_index, Some(1));
    assert_eq!(meta.heartbeat_delay_ms, Some(250));
    assert_eq!(meta.restart_be_delay_ms, Some(500));
}

#[test]
fn parse_meta_parses_post_step_coordinator_restart() {
    let re = meta_re();
    let meta = parse_meta(&["-- @restart_fe_after_step=true".to_string()], &re)
        .expect("parse coordinator restart directive");
    assert!(meta.restart_fe_after_step);

    let inherited = merge_meta(
        &meta,
        &QueryMeta {
            restart_fe_after_step: false,
            ..QueryMeta::default()
        },
    );
    assert!(inherited.restart_fe_after_step);
}

#[test]
fn parse_meta_parses_post_step_coordinator_kill() {
    let meta = parse_meta(&["-- @kill_fe_after_step=true".to_string()], &meta_re())
        .expect("parse coordinator kill directive");
    assert!(meta.kill_fe_after_step);
    assert!(!meta.restart_fe_after_step);
    let inherited = merge_meta(&meta, &QueryMeta::default());
    assert!(inherited.kill_fe_after_step);
}

#[test]
fn parse_meta_parses_query_lifecycle_fault_directives() {
    let re = meta_re();
    let lines = vec![
        "-- @kill_fe_after_mv_known_committed=true".to_string(),
        "-- @restart_be_after_node_execution_creation_header_index=1".to_string(),
        format!(
            "-- @cancel_query_after_be_log_contains={} plan_node=0",
            novarocks_observation_markers::TASK_SPLIT_ASSIGNMENT_ACCEPTED
        ),
    ];

    let meta = parse_meta(&lines, &re).expect("parse query lifecycle fault directives");

    assert!(meta.kill_fe_after_mv_known_committed);
    assert_eq!(
        meta.restart_be_after_node_execution_creation_header_index,
        Some(1)
    );
    assert_eq!(
        meta.cancel_query_after_be_log_contains.as_deref(),
        Some(
            format!(
                "{} plan_node=0",
                novarocks_observation_markers::TASK_SPLIT_ASSIGNMENT_ACCEPTED
            )
            .as_str()
        )
    );
}

#[test]
fn parse_meta_rejects_invalid_query_lifecycle_fault_number_with_context() {
    let re = meta_re();
    let error = parse_meta(
        &["-- @restart_be_after_node_execution_creation_header_index=first".into()],
        &re,
    )
    .unwrap_err();
    assert!(
        format!("{error:#}")
            .contains("invalid restart_be_after_node_execution_creation_header_index: first")
    );
}

#[test]
fn parse_expect_error_code_meta() {
    let re = meta_re();
    let lines = vec!["-- @expect_error_code=IcebergWriteDescriptorMismatch".to_string()];

    let meta = parse_meta(&lines, &re).expect("parse ok");

    assert_eq!(
        meta.expect_error_code,
        Some("IcebergWriteDescriptorMismatch".to_string())
    );
}

#[test]
fn parse_expect_error_code_rejects_unknown_code() {
    let re = meta_re();
    let lines = vec!["-- @expect_error_code=NotARealCode".to_string()];

    let err = parse_meta(&lines, &re).expect_err("unknown code should fail");

    assert!(
        err.to_string()
            .contains("unknown expect_error_code: NotARealCode"),
        "unexpected error: {err}"
    );
}

#[test]
fn parse_sql_error_directives_with_test_only_descriptors() {
    let re = meta_re();
    let lines = vec![
        "-- @expect_sql_code=sql.test.fixture".to_string(),
        "-- @expect_sql_phase=Parse".to_string(),
        "-- @expect_error_at=7:11".to_string(),
        "-- @expect_error_tier=target".to_string(),
    ];

    let meta = parse_meta_with_sql_error_descriptors(
        &lines,
        &re,
        crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
    )
    .expect("test descriptor should be accepted");
    validate_sql_error_expectations(&meta, crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS)
        .expect("complete target assertion should validate");

    assert_eq!(meta.expect_sql_code.as_deref(), Some("sql.test.fixture"));
    assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Parse));
    assert_eq!(
        meta.expect_error_at,
        Some(SqlErrorLocation {
            line: 7,
            column: 11
        })
    );
    assert_eq!(meta.sql_error_tier(), SqlErrorTier::Target);
}

#[test]
fn parse_nova_extension_is_declarative_metadata() {
    let re = meta_re();
    let meta = parse_meta(
        &["-- @nova_extension=iceberg branch and tag DDL".to_string()],
        &re,
    )
    .expect("extension annotation should parse");

    assert_eq!(
        meta.nova_extension.as_deref(),
        Some("iceberg branch and tag DDL")
    );
    assert!(!meta.has_error_expectation());
}

#[test]
fn production_sql_error_manifest_accepts_parser_codes_and_rejects_unknown_codes() {
    let re = meta_re();
    let meta = parse_meta(
        &[
            "-- @expect_sql_code=sql.parse.unsupported_statement".to_string(),
            "-- @expect_sql_phase=Parse".to_string(),
        ],
        &re,
    )
    .expect("generated manifest must expose parser descriptors");
    assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Parse));

    let error = parse_meta(&["-- @expect_sql_code=sql.test.fixture".to_string()], &re)
        .expect_err("unknown production code must fail fast");

    assert!(
        error
            .to_string()
            .contains("unknown expect_sql_code: sql.test.fixture"),
        "unexpected error: {error}"
    );
}

#[test]
fn target_tier_requires_code_and_location_after_meta_merge() {
    let incomplete = QueryMeta {
        expect_error_tier: Some(SqlErrorTier::Target),
        ..QueryMeta::default()
    };
    let error = validate_sql_error_expectations(
        &incomplete,
        crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
    )
    .expect_err("target tier without code must fail");
    assert!(error.to_string().contains("requires @expect_sql_code"));

    let missing_location = QueryMeta {
        expect_error_tier: Some(SqlErrorTier::Target),
        expect_sql_code: Some("sql.test.fixture".to_string()),
        ..QueryMeta::default()
    };
    let error = validate_sql_error_expectations(
        &missing_location,
        crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
    )
    .expect_err("target tier without location must fail");
    assert!(error.to_string().contains("requires @expect_error_at"));
}

#[test]
fn execution_target_uses_manifest_phase_without_a_sql_location() {
    let re = meta_re();
    let lines = [
        "-- @expect_error_tier=target".to_string(),
        "-- @expect_sql_code=query.execution.numeric_out_of_range".to_string(),
        "-- @expect_sql_phase=Execution".to_string(),
        "-- @expect_error=ERROR 1690 (22003): [query.execution.numeric_out_of_range]".to_string(),
    ];
    let meta = parse_meta(&lines, &re).expect("execution target has no source location");
    assert_eq!(meta.expect_sql_phase, Some(SqlErrorPhase::Execution));
    assert!(meta.expect_error_at.is_none());
    validate_sql_error_expectations(&meta, production_sql_error_descriptors())
        .expect("merged execution target has no source location");
    let mut located = lines.to_vec();
    located.push("-- @expect_error_at=1:1".to_string());
    let located = parse_meta(&located, &re).expect("metadata is syntactically valid");
    let error = validate_sql_error_expectations(&located, production_sql_error_descriptors())
        .expect_err("execution cannot invent a SQL span");
    assert!(error.to_string().contains("cannot carry @expect_error_at"));

    let mislabeled = QueryMeta {
        expect_error_tier: Some(SqlErrorTier::Target),
        expect_sql_code: Some("sql.test.fixture".to_string()),
        expect_sql_phase: Some(SqlErrorPhase::Execution),
        ..QueryMeta::default()
    };
    let error = validate_sql_error_expectations(
        &mislabeled,
        crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS,
    )
    .expect_err("declared phase cannot erase the manifest-owned parser location");
    assert!(error.to_string().contains("requires @expect_error_at"));
}

#[test]
fn sql_phase_requires_sql_code() {
    let meta = QueryMeta {
        expect_sql_phase: Some(SqlErrorPhase::Parse),
        ..QueryMeta::default()
    };
    let error =
        validate_sql_error_expectations(&meta, crate::sql_error_codes::TEST_SQL_ERROR_DESCRIPTORS)
            .expect_err("phase must be descriptor-addressable by code");
    assert!(
        error
            .to_string()
            .contains("@expect_sql_phase requires @expect_sql_code")
    );
}

#[test]
fn merge_meta_preserves_sql_error_assertion_fields() {
    let base = QueryMeta {
        expect_sql_code: Some("sql.test.fixture".to_string()),
        expect_sql_phase: Some(SqlErrorPhase::Parse),
        expect_error_at: Some(SqlErrorLocation { line: 3, column: 2 }),
        expect_error_tier: Some(SqlErrorTier::Target),
        ..QueryMeta::default()
    };
    let merged = merge_meta(&base, &QueryMeta::default());

    assert_eq!(merged.expect_sql_code, base.expect_sql_code);
    assert_eq!(merged.expect_sql_phase, base.expect_sql_phase);
    assert_eq!(merged.expect_error_at, base.expect_error_at);
    assert_eq!(merged.expect_error_tier, base.expect_error_tier);
}

#[test]
fn merge_meta_preserves_nova_extension_annotation() {
    let base = QueryMeta {
        nova_extension: Some("native syntax".to_string()),
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta {
        nova_extension: Some("more specific syntax".to_string()),
        ..QueryMeta::default()
    };

    assert_eq!(
        merge_meta(&base, &QueryMeta::default())
            .nova_extension
            .as_deref(),
        Some("native syntax")
    );
    assert_eq!(
        merge_meta(&base, &override_meta).nova_extension.as_deref(),
        Some("more specific syntax")
    );
}

#[test]
fn merge_meta_overrides_expect_error_code_when_present() {
    let base = QueryMeta {
        expect_error_code: Some("CommitUnknown".to_string()),
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta {
        expect_error_code: Some("ProtocolDecodeError".to_string()),
        ..QueryMeta::default()
    };

    let merged = merge_meta(&base, &override_meta);

    assert_eq!(
        merged.expect_error_code,
        Some("ProtocolDecodeError".to_string())
    );
}

#[test]
fn merge_meta_inherits_expect_error_code_when_override_empty() {
    let base = QueryMeta {
        expect_error_code: Some("CommitUnknown".to_string()),
        ..QueryMeta::default()
    };

    let merged = merge_meta(&base, &QueryMeta::default());

    assert_eq!(merged.expect_error_code, Some("CommitUnknown".to_string()));
}

#[test]
fn parse_meta_collects_imv_equivalence_check() {
    let re = meta_re();
    let lines = vec!["-- @imv_equivalence_check=orders_mv".to_string()];
    let meta = parse_meta(&lines, &re).unwrap();
    assert_eq!(meta.imv_equivalence_check.as_deref(), Some("orders_mv"));
}

#[test]
fn parse_meta_collects_imv_stateless_rebuild_with_default_level() {
    let re = meta_re();
    let lines = vec!["-- @imv_stateless_rebuild=orders_mv".to_string()];
    let meta = parse_meta(&lines, &re).expect("parse");
    let directive = meta.imv_stateless_rebuild.as_ref().expect("directive");
    assert_eq!(directive.mv, "orders_mv");
    assert_eq!(directive.level, ImvStatelessLevel::Package);
}

#[test]
fn parse_meta_collects_imv_stateless_rebuild_with_explicit_level() {
    let re = meta_re();
    let lines = vec!["-- @imv_stateless_rebuild=orders_mv,level=baseline".to_string()];
    let meta = parse_meta(&lines, &re).expect("parse");
    let directive = meta.imv_stateless_rebuild.as_ref().expect("directive");
    assert_eq!(directive.mv, "orders_mv");
    assert_eq!(directive.level, ImvStatelessLevel::Baseline);
}

#[test]
fn parse_meta_collects_imv_stateless_rebuild_with_catalog_and_level() {
    let re = meta_re();
    let lines =
        vec!["-- @imv_stateless_rebuild=orders_mv,catalog=mv_ice_x,level=package".to_string()];
    let meta = parse_meta(&lines, &re).expect("parse");
    let d = meta.imv_stateless_rebuild.as_ref().expect("directive");
    assert_eq!(d.mv, "orders_mv");
    assert_eq!(d.level, ImvStatelessLevel::Package);
    assert_eq!(d.catalog.as_deref(), Some("mv_ice_x"));
}

#[test]
fn parse_meta_collects_keyed_document_graph_expectations() {
    let lines=vec!["-- @mv_rest_document_graph=ns.mv,publications=2,slot-changes=4,logical-rows=1,total-records=2,delete-files-min=1".to_string()];
    let meta = parse_meta(&lines, &meta_re()).unwrap();
    let directive = meta.mv_rest_document_graph.as_deref().unwrap();
    let graph = crate::mv_rest_document_graph::parse_expectation(directive).unwrap();
    assert_eq!(graph.publications, 2);
    assert_eq!(graph.slot_changes, 4);
}

#[test]
fn parse_meta_reports_invalid_fault_number_with_context() {
    let re = meta_re();
    let lines = vec!["-- @restart_be_delay_ms=soon".to_string()];

    let err = parse_meta(&lines, &re).expect_err("invalid number should fail");

    assert!(
        format!("{err:#}").contains("invalid restart_be_delay_ms: soon"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn merge_meta_inherits_fault_directives_from_base() {
    let base = QueryMeta {
        kill_be_index: Some(1),
        heartbeat_delay_ms: Some(250),
        restart_be_delay_ms: Some(500),
        ..QueryMeta::default()
    };
    let merged = merge_meta(&base, &QueryMeta::default());

    assert_eq!(merged.kill_be_index, Some(1));
    assert_eq!(merged.heartbeat_delay_ms, Some(250));
    assert_eq!(merged.restart_be_delay_ms, Some(500));
}

#[test]
fn merge_meta_overrides_fault_directives_when_present() {
    let base = QueryMeta {
        kill_be_index: Some(1),
        heartbeat_delay_ms: Some(250),
        restart_be_delay_ms: Some(500),
        ..QueryMeta::default()
    };
    let override_meta = QueryMeta {
        kill_be_index: Some(3),
        heartbeat_delay_ms: Some(750),
        restart_be_delay_ms: Some(1000),
        ..QueryMeta::default()
    };
    let merged = merge_meta(&base, &override_meta);

    assert_eq!(merged.kill_be_index, Some(3));
    assert_eq!(merged.heartbeat_delay_ms, Some(750));
    assert_eq!(merged.restart_be_delay_ms, Some(1000));
}

#[test]
fn merge_meta_inherits_and_overrides_query_lifecycle_fault_directives() {
    let base = QueryMeta {
        kill_fe_after_mv_known_committed: true,
        restart_be_after_node_execution_creation_header_index: Some(0),
        cancel_query_after_be_log_contains: Some("reader-open".to_string()),
        ..QueryMeta::default()
    };
    let inherited = merge_meta(&base, &QueryMeta::default());
    assert!(inherited.kill_fe_after_mv_known_committed);
    assert_eq!(
        inherited.restart_be_after_node_execution_creation_header_index,
        Some(0)
    );
    assert_eq!(
        inherited.cancel_query_after_be_log_contains.as_deref(),
        Some("reader-open")
    );

    let override_meta = QueryMeta {
        restart_be_after_node_execution_creation_header_index: Some(2),
        cancel_query_after_be_log_contains: Some("metadata-open".to_string()),
        ..QueryMeta::default()
    };
    let overridden = merge_meta(&base, &override_meta);
    assert!(overridden.kill_fe_after_mv_known_committed);
    assert_eq!(
        overridden.restart_be_after_node_execution_creation_header_index,
        Some(2)
    );
    assert_eq!(
        overridden.cancel_query_after_be_log_contains.as_deref(),
        Some("metadata-open")
    );
}

#[test]
fn be_log_directive_parser_collects_log_directives() {
    let re = meta_re();
    let lines = vec![
        format!(
            "-- @be_log_contains={}",
            novarocks_observation_markers::TASK_CREATE_APPLIED
        ),
        format!(
            "-- @be_log_not_contains={}",
            novarocks_observation_markers::CONNECTOR_WRITER_OPENED
        ),
        format!(
            "-- @be_log_count_at_least={},2",
            novarocks_observation_markers::TASK_CREATE_APPLIED
        ),
        format!(
            "-- @be_log_be_count_at_least={},2",
            novarocks_observation_markers::EXCHANGE_SNAPSHOT
        ),
    ];

    let meta = parse_meta(&lines, &re).expect("parse BE log directives");

    assert_eq!(
        meta.be_log_contains,
        vec![novarocks_observation_markers::TASK_CREATE_APPLIED.to_string()]
    );
    assert_eq!(
        meta.be_log_not_contains,
        vec![novarocks_observation_markers::CONNECTOR_WRITER_OPENED.to_string()]
    );
    assert_eq!(
        meta.be_log_count_at_least,
        vec![(
            novarocks_observation_markers::TASK_CREATE_APPLIED.to_string(),
            2
        )]
    );
    assert_eq!(
        meta.be_log_be_count_at_least,
        vec![(
            novarocks_observation_markers::EXCHANGE_SNAPSHOT.to_string(),
            2
        )]
    );
}

#[test]
fn be_log_directive_parser_rejects_invalid_log_count() {
    let re = meta_re();
    let lines = vec![format!(
        "-- @be_log_count_at_least={},zero",
        novarocks_observation_markers::TASK_CREATE_APPLIED
    )];

    let error = parse_meta(&lines, &re).expect_err("invalid count must fail");

    assert!(
        format!("{error:#}").contains("invalid @be_log_count_at_least count: zero"),
        "unexpected error: {error:#}"
    );
}

// These tests protect the parser-to-observation contract, including the
// distinct argument order of count and targeted-process directives.
#[test]
fn log_directives_reject_unregistered_markers_and_fields() {
    let re = meta_re();
    for (directive, prefix, suffix) in [
        ("be_log_contains", "", ""),
        ("be_log_not_contains", "", ""),
        ("be_log_count_at_least", "", ",1"),
        ("be_log_be_count_at_least", "", ",1"),
        ("cancel_query_after_be_log_contains", "", ""),
        ("kill_fe_after_be_log_contains", "", ""),
        ("kill_be_after_be_log_contains", "1,", ""),
    ] {
        for (pattern, expected) in [
            ("NOVAROCKS_NO_SUCH_MARKER", "unregistered marker"),
            (
                format!("{}typo", novarocks_observation_markers::TASK_CREATE_APPLIED).as_str(),
                "unregistered marker",
            ),
            (
                format!(
                    "{} 123=1",
                    novarocks_observation_markers::TASK_CREATE_APPLIED
                )
                .as_str(),
                "unregistered field",
            ),
            (
                format!(
                    "{} unknown-task=1",
                    novarocks_observation_markers::TASK_CREATE_APPLIED
                )
                .as_str(),
                "unregistered field",
            ),
            (
                format!(
                    "{} no_such_field=1",
                    novarocks_observation_markers::TASK_CREATE_APPLIED
                )
                .as_str(),
                "unregistered field",
            ),
        ] {
            let error = parse_meta(&[format!("-- @{directive}={prefix}{pattern}{suffix}")], &re)
                .expect_err("unknown observation vocabulary must fail before execution");
            let error = format!("{error:#}");
            assert!(
                error.contains(expected) && error.contains(directive),
                "{error}"
            );
        }
        let error = parse_meta(&[format!("-- @{directive}=")], &re)
            .expect_err("empty observation directives must not disappear");
        assert!(format!("{error:#}").contains(directive));
    }
}

#[test]
fn log_patterns_preserve_registered_empty_and_partial_field_values() {
    use novarocks_observation_markers::TASK_CREATE_APPLIED;
    for pattern in [
        format!("{TASK_CREATE_APPLIED} task="),
        format!("{TASK_CREATE_APPLIED} task=1"),
    ] {
        assert_eq!(
            parse_observation_marker(&pattern).unwrap().name,
            TASK_CREATE_APPLIED
        );
    }
}

#[test]
fn targeted_log_trigger_parses_backend_before_registered_pattern() {
    let re = meta_re();
    let meta = parse_meta(
        &[format!(
            "-- @kill_be_after_be_log_contains=1,{}",
            novarocks_observation_markers::TASK_CREATE_APPLIED
        )],
        &re,
    )
    .expect("registered pattern follows backend index");
    let trigger = meta.kill_be_after_be_log_contains.unwrap();
    assert_eq!(trigger.be_index, 1);
    assert_eq!(
        trigger.pattern,
        novarocks_observation_markers::TASK_CREATE_APPLIED
    );
}

#[test]
fn expected_error_parser_preserves_be_log_directives_for_post_error_checks() {
    let re = meta_re();
    let lines = vec![
        "-- @expect_error=planned rejection".to_string(),
        format!(
            "-- @be_log_contains={}",
            novarocks_observation_markers::TASK_CREATE_APPLIED
        ),
    ];

    let meta = parse_meta(&lines, &re).expect("parse expected error with BE log directives");

    assert_eq!(meta.expect_error.as_deref(), Some("planned rejection"));
    assert!(meta.has_be_log_directives());
    assert_eq!(
        meta.be_log_contains,
        vec![novarocks_observation_markers::TASK_CREATE_APPLIED.to_string()]
    );
}

#[test]
fn rfo_8r2_fault_and_structured_assertions_parse_without_log_text_contracts() {
    let re = meta_re();
    let lines = vec![
        "-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,2".to_string(),
        "-- @expect_runtime_filter_available=available".to_string(),
    ];

    let meta = parse_meta(&lines, &re).expect("parse RFO-8R2 directives");
    assert_eq!(
        meta.query_lifecycle_fault,
        Some(QueryLifecycleFaultDirective {
            kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
            be_index: 2,
        })
    );
    assert_eq!(
        meta.query_lifecycle_faults,
        vec![QueryLifecycleFaultDirective {
            kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
            be_index: 2,
        }]
    );
    let assertion = meta
        .query_lifecycle_structured_assertion
        .expect("structured assertion");
    assert_eq!(
        assertion.runtime_filter_availability,
        Some(RuntimeFilterAvailabilityExpectation::Available)
    );
}

#[test]
fn parse_meta_replay_barrier_is_explicit_and_rejects_repeated_or_malformed_input() {
    let re = Regex::new(r"^--\s*@([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(.*)$").unwrap();
    let meta = parse_meta(&["-- @hold_task_status_until_replay=true".into()], &re).unwrap();
    assert_eq!(meta.hold_task_status_until_replay, Some(true));
    assert!(parse_meta(&["-- @hold_task_status_until_replay=maybe".into()], &re).is_err());
    assert!(
        parse_meta(
            &[
                "-- @hold_task_status_until_replay=true".into(),
                "-- @hold_task_status_until_replay=true".into()
            ],
            &re
        )
        .is_err()
    );
}

#[test]
fn parse_meta_allows_task_update_terminal_ack_drop() {
    let re = meta_re();
    let meta = parse_meta(
        &["-- @query_lifecycle_fault=task-update-terminal-ack-drop,1".to_string()],
        &re,
    )
    .expect("parse task update terminal acknowledgement fault");

    assert_eq!(
        meta.query_lifecycle_faults,
        vec![QueryLifecycleFaultDirective {
            kind: QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
            be_index: 1,
        }]
    );
}

#[test]
fn runtime_filter_terminal_directives_use_closed_typed_categories() {
    let re = meta_re();
    let lines = vec![
        "-- @expect_runtime_filter_available=available".to_string(),
        "-- @expect_runtime_filter_detail=completed-channel".to_string(),
        "-- @expect_runtime_filter_detail=accepted-producer".to_string(),
        "-- @expect_runtime_filter_detail=delivered-consumer".to_string(),
        "-- @expect_runtime_filter_total_at_least=transport_acked_count,1".to_string(),
        "-- @expect_runtime_filter_total_at_least=consumer_input_rows,20".to_string(),
    ];

    let meta = parse_meta(&lines, &re).expect("parse typed runtime-filter directives");
    let assertion = meta
        .query_lifecycle_structured_assertion
        .expect("structured runtime-filter assertion");
    assert_eq!(
        assertion.runtime_filter_availability,
        Some(RuntimeFilterAvailabilityExpectation::Available)
    );
    assert_eq!(
        assertion.runtime_filter_details,
        vec![
            RuntimeFilterDetailExpectation::CompletedChannel,
            RuntimeFilterDetailExpectation::AcceptedProducer,
            RuntimeFilterDetailExpectation::DeliveredConsumer,
        ]
    );
    assert_eq!(
        assertion.runtime_filter_totals_at_least,
        vec![
            RuntimeFilterTotalAtLeastExpectation {
                metric: RuntimeFilterTotalMetric::TransportAckedCount,
                value: 1,
            },
            RuntimeFilterTotalAtLeastExpectation {
                metric: RuntimeFilterTotalMetric::ConsumerInputRows,
                value: 20,
            },
        ]
    );

    for line in [
        "-- @expect_runtime_filter_available=partial",
        "-- @expect_runtime_filter_detail=json.path",
        "-- @expect_runtime_filter_total_at_least=raw_json,1",
        "-- @expect_runtime_filter_total_at_least=consumer_input_rows,0",
    ] {
        assert!(
            parse_meta(&[line.to_string()], &re).is_err(),
            "invalid typed runtime-filter directive must fail: {line}"
        );
    }
}

#[test]
fn parse_meta_accumulates_rfo_8r2_fault_directives() {
    let re = meta_re();
    let lines = vec![
        "-- @query_lifecycle_fault=runtime-filter-contribution-ack-drop,2".to_string(),
        "-- @query_lifecycle_fault=task-update-terminal-ack-drop,2".to_string(),
    ];

    let meta = parse_meta(&lines, &re).expect("parse multiple RFO-8R2 directives");

    assert_eq!(
        meta.query_lifecycle_fault,
        Some(QueryLifecycleFaultDirective {
            kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
            be_index: 2,
        })
    );
    assert_eq!(
        meta.query_lifecycle_faults,
        vec![
            QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::RuntimeFilterContributionAckDrop,
                be_index: 2,
            },
            QueryLifecycleFaultDirective {
                kind: QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                be_index: 2,
            },
        ]
    );
}

/// The defect this catches: an unrecognised directive used to be ignored,
/// so a case could read as though it armed a fault or checked evidence
/// while the runner did neither -- and then pass on whatever the engine
/// happened to do. Every failure this suite exists to catch has that
/// shape, and a typo or a directive retired out from under a case was
/// enough to reach it.
#[test]
fn an_unknown_directive_is_refused_rather_than_ignored() {
    let re = meta_re();
    let error = parse_meta(&["-- @not_a_directive=1".to_string()], &re)
        .expect_err("an unimplemented directive asserts nothing");
    let message = format!("{error:#}");
    assert!(
        message.contains("unknown directive @not_a_directive"),
        "the refusal has to name the directive, got: {message}"
    );

    // A directive parsed here and consumed elsewhere is still known.
    parse_meta(&["-- @sequential=true".to_string()], &re)
        .expect("a directive handled at case level is not unknown");
}

#[test]
fn rfo_8r2_fault_parser_rejects_unknown_arm() {
    let re = meta_re();
    let error = parse_meta(
        &["-- @query_lifecycle_fault=unknown-arm,0".to_string()],
        &re,
    )
    .expect_err("unknown arm must fail");
    assert!(
        format!("{error:#}").contains("invalid query_lifecycle_fault kind"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn query_stats_contract_metadata_is_strict_and_duplicates_fail_closed() {
    let regex = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let json = r#"{"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#;
    let line = format!("-- @query_stats_contract={json}");
    let parsed = parse_meta(std::slice::from_ref(&line), &regex).unwrap();
    assert!(parsed.query_stats_contract.is_some());
    assert!(parse_meta(&[line.clone(), line], &regex).is_err());
    assert!(parse_meta(&["-- @query_stats_contract={}".to_string()], &regex).is_err());
    let merged = merge_meta(&parsed, &QueryMeta::default());
    assert!(merged.query_stats_contract.is_some());
}
#[test]
fn query_stats_contract_suffix_expands_in_real_file_loader_and_is_case_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let json = r#"{"tables":[{"table_suffix":".${case_db}.build","rows":10,"confidence":"Exact","source":"IcebergManifest"}],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#;
    let raw = format!(
        "-- @query_stats_contract={json}\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT * FROM ice.${{case_db}}.build;\n"
    );
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    let variables = crate::fixture_context::test_variables(&["left", "right"]);
    let left_path = dir.path().join("left.sql");
    let right_path = dir.path().join("right.sql");
    fs::write(&left_path, &raw).unwrap();
    fs::write(&right_path, &raw).unwrap();
    let left = load_sql_case_from_file(&left_path, &meta_re(), &marker, &variables)
        .unwrap()
        .unwrap();
    let right = load_sql_case_from_file(&right_path, &meta_re(), &marker, &variables)
        .unwrap()
        .unwrap();
    let left_db = case_placeholder_variables(&variables, "left").unwrap()["case_db"].clone();
    let right_db = case_placeholder_variables(&variables, "right").unwrap()["case_db"].clone();
    assert_ne!(left_db, right_db);
    assert!(left.steps[0].sql.contains(&format!("ice.{left_db}.build")));
    assert!(!left.steps[0].sql.contains("${"));
    let response = format!(
        "TABLE STATS ref=42 table=ice.{left_db}.build rows=10 confidence=Exact source=IcebergManifest\n19:HASH JOIN (BROADCAST, INNER, eq: []) bcast_verdict=feasible bcast[verdict=feasible, forced=false, build_bytes=80, hash_table_bytes={}, backends=3, fanout_bytes=480, per_node_budget_bytes=268435456, risk_multiplier=2]",
        80.0 / 0.75 + 10.0 * 16.0
    );
    left.steps[0]
        .meta
        .query_stats_contract
        .as_ref()
        .unwrap()
        .verify(&left.steps[0].sql, &response)
        .unwrap();
    assert!(
        right.steps[0]
            .meta
            .query_stats_contract
            .as_ref()
            .unwrap()
            .verify(&right.steps[0].sql, &response)
            .is_err()
    );
    fs::write(&left_path, raw.replace("${case_db}", "${absent}")).unwrap();
    assert!(load_sql_case_from_file(&left_path, &meta_re(), &marker, &variables).is_err());
}

fn query_stats_loader_json() -> &'static str {
    r#"{"tables":[],"broadcast":{"distribution":"BROADCAST","join_kind":"INNER","verdict":"feasible","forced":false,"backends":3,"risk_multiplier":2,"per_node_budget_bytes":268435456,"cluster_network_budget_bytes":268435456},"payload":{"kind":"exact","bytes":80},"hash_table":{"kind":"exact","build_rows":10,"load_factor":0.75,"per_row_overhead_bytes":16}}"#
}

fn load_query_stats_test_case(raw: &str) -> Result<SqlCase> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("contract.sql");
    fs::write(&path, raw)?;
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    load_sql_case_from_file(
        &path,
        &meta_re(),
        &marker,
        &crate::fixture_context::test_variables(&[path.file_stem().unwrap().to_str().unwrap()]),
    )?
    .context("test must contain a SQL case")
}

#[test]
fn query_stats_loader_rejects_expected_error_bypass_before_execution() {
    let json = query_stats_loader_json();
    for error in [
        "expect_error=missing_function",
        "expect_error_code=IcebergWriteDescriptorMismatch",
        "expect_sql_code=sql.parse.unsupported_statement",
    ] {
        let raw = format!(
            "-- @query_stats_contract={json}\n-- @{error}\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT missing_function();\n"
        );
        let failure = load_query_stats_test_case(&raw).unwrap_err();
        assert!(
            format!("{failure:#}").contains("cannot be combined with error expectations"),
            "{failure:#}"
        );
    }
}

#[test]
fn query_stats_loader_rejects_side_effects_and_non_costs_ast() {
    let json = query_stats_loader_json();
    for sql in [
        "CREATE TABLE forbidden (a INT)",
        "INSERT INTO forbidden VALUES (1)",
        "DROP TABLE forbidden",
        "SELECT 1",
        "EXPLAIN WITH SESSION novarocks_explain_detail='VERBOSE' SELECT 1",
        "EXPLAIN (TYPE LOGICAL) SELECT 1",
    ] {
        let raw = format!("-- @query_stats_contract={json}\n{sql};\n");
        let failure = load_query_stats_test_case(&raw).unwrap_err();
        assert!(
            format!("{failure:#}").contains("invalid @query_stats_contract SQL"),
            "{sql}: {failure:#}"
        );
    }
    // Markers keep both statements in one step: a valid first statement
    // cannot authorize the following side effect.
    let raw = format!(
        "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\nINSERT INTO forbidden VALUES (1);\n-- query 2\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 2;\n"
    );
    assert!(load_query_stats_test_case(&raw).is_err());
}

#[test]
fn query_stats_loader_validates_final_inherited_and_overridden_step() {
    let json = query_stats_loader_json();
    for override_meta in [String::new(), format!("-- @query_stats_contract={json}\n")] {
        let raw = format!(
            "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\n-- query 2\n{override_meta}INSERT INTO forbidden VALUES (1);\n"
        );
        let failure = load_query_stats_test_case(&raw).unwrap_err();
        assert!(format!("{failure:#}").contains("contract-2"), "{failure:#}");
        assert!(format!("{failure:#}").contains("invalid @query_stats_contract SQL"));
    }
    let raw = format!(
        "-- @query_stats_contract={json}\n-- query 1\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 1;\n-- query 2\n-- @query_stats_contract={json}\n-- @skip_result_check=true\nEXPLAIN WITH SESSION novarocks_explain_detail='COSTS' SELECT 2;\n"
    );
    let case = load_query_stats_test_case(&raw).unwrap();
    assert_eq!(case.steps.len(), 2);
    assert!(
        case.steps
            .iter()
            .all(|step| step.meta.query_stats_contract.is_some())
    );
    assert!(case.steps[1].meta.skip_result_check);
}

#[test]
fn query_stats_loader_accepts_all_five_broadcast_fixture_controls() {
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../correctness/optimizer/sql");
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    for (name, steps, contract_query) in [
        ("broadcast_risk_fallback_large_build_rejected_dist", 6, 6),
        ("broadcast_risk_zero_stats_dist", 6, 6),
        ("broadcast_risk_narrow_build_medium_rows_kept_dist", 10, 10),
        ("broadcast_risk_small_build_kept_dist", 11, 11),
        ("broadcast_risk_wide_build_uncertain_rejected_dist", 11, 11),
    ] {
        let case = load_sql_case_from_file(
            &suite.join(format!("{name}.sql")),
            &meta_re(),
            &marker,
            &crate::fixture_context::test_variables(&[name]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(case.steps.len(), steps, "{name}");
        assert_eq!(
            case.steps
                .iter()
                .filter(|step| step.meta.query_stats_contract.is_some())
                .count(),
            1,
            "{name}"
        );
        assert!(
            case.steps
                .iter()
                .any(|step| step.query_number == contract_query
                    && step.meta.query_stats_contract.is_some()),
            "{name}"
        );
    }
}

fn load_result_rows_test_case(raw: &str) -> Result<SqlCase> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("result_rows.sql");
    fs::write(&path, raw)?;
    let marker = Regex::new(r"^--\s*query\s+(\d+)\s*$").unwrap();
    let mut variables = crate::fixture_context::test_variables(&["result_rows"]);
    variables.insert("suite_uuid0".into(), "abc123".into());
    load_sql_case_from_file(&path, &meta_re(), &marker, &variables)?
        .context("test must contain a SQL case")
}

#[test]
fn result_rows_assertion_binds_expanded_cells_to_each_step() {
    let case = load_result_rows_test_case(
        "-- query 1\n\
             -- @result_rows_where=table = jobs_${suite_uuid0}\n\
             -- @result_rows_where=catalog=cat\n\
             -- @result_rows_count=1\n\
             -- @result_rows_expect=state=SUCCEEDED\n\
             SELECT table_name, catalog_name, state FROM metadata_fixture;\n\
             -- query 2\n\
             SELECT 1;\n",
    )
    .unwrap();
    let meta = &case.steps[0].meta;
    assert_eq!(
        meta.result_rows_where,
        vec![
            ("table".to_string(), "jobs_abc123".to_string()),
            ("catalog".to_string(), "cat".to_string()),
        ]
    );
    assert_eq!(meta.result_rows_count, Some(1));
    assert_eq!(
        meta.result_rows_expect,
        vec![("state".to_string(), "SUCCEEDED".to_string())]
    );
    let unrelated = &case.steps[1].meta;
    assert!(unrelated.result_rows_where.is_empty());
    assert_eq!(unrelated.result_rows_count, None);
}

#[test]
fn result_rows_assertion_rejects_selectors_that_could_match_foreign_or_no_rows() {
    for (directives, expected) in [
        (
            "-- @result_rows_where=table=t\n-- @result_rows_expect=state=SUCCEEDED\n",
            "requires @result_rows_count",
        ),
        (
            "-- @result_rows_count=1\n-- @result_rows_expect=state=SUCCEEDED\n",
            "require @result_rows_where",
        ),
        (
            "-- @result_rows_where=table=t\n-- @result_rows_count=0\n-- @result_rows_expect=state=SUCCEEDED\n",
            "cannot hold over @result_rows_count=0",
        ),
        (
            "-- @result_rows_where=table=t\n-- @result_rows_where=table=u\n-- @result_rows_count=1\n",
            "names column \"table\" more than once",
        ),
        (
            "-- @result_rows_where=table\n-- @result_rows_count=1\n",
            "expects <column>=<value>",
        ),
        (
            "-- @result_rows_where==t\n-- @result_rows_count=1\n",
            "empty column name",
        ),
        (
            "-- @result_rows_where=table=t\n-- @result_rows_count=1\n-- @result_rows_count=1\n",
            "duplicate @result_rows_count",
        ),
    ] {
        let failure = load_result_rows_test_case(&format!(
            "{directives}SELECT table_name, catalog_name, state FROM metadata_fixture;\n"
        ))
        .unwrap_err();
        assert!(format!("{failure:#}").contains(expected), "{failure:#}");
    }
}
#[test]
fn reserved_test_capability_tags_are_explicit_and_inherited() {
    let regex = Regex::new(r"^--\s*@([a-zA-Z0-9_]+)\s*=\s*(.+?)\s*$").unwrap();
    let parsed = parse_meta(
        &["-- @tags=test-capability:mv-document-observation".into()],
        &regex,
    )
    .unwrap();
    assert_eq!(parsed.tags, [MV_DOCUMENT_OBSERVATION_TAG]);
    let unknown =
        parse_meta(&["-- @tags=test-capability:future-observer".into()], &regex).unwrap_err();
    assert!(
        unknown
            .to_string()
            .contains("unknown reserved test capability")
    );
    let merged = merge_meta(&parsed, &QueryMeta::default());
    assert_eq!(merged.tags, parsed.tags);
}
#[test]
fn reserved_test_capability_tags_reject_ordinary_values() {
    for values in [
        "regression",
        "test-capability:mv-document-observation,package",
    ] {
        let error = parse_meta(&[format!("-- @tags={values}")], &meta_re()).unwrap_err();
        assert!(error.to_string().contains("suite.toml"), "{error:#}");
    }
    let error = parse_meta(&["-- @tags=".into()], &meta_re()).unwrap_err();
    assert!(error.to_string().contains("requires a test-capability tag"));
}
#[test]
fn execution_observation_attempts_parse_and_inherit_explicit_finite_slots() {
    let re = meta_re();
    let base = parse_meta(&["-- @native_observation_attempts=1, 2".into()], &re).unwrap();
    assert_eq!(base.execution_observation_attempts, Some(vec![1, 2]));
    let default = QueryMeta::default();
    assert_eq!(
        merge_meta(&base, &default).execution_observation_attempts,
        Some(vec![1, 2])
    );
    let replacement = parse_meta(&["-- @native_observation_attempts=2,4".into()], &re).unwrap();
    assert_eq!(
        merge_meta(&base, &replacement).execution_observation_attempts,
        Some(vec![2, 4])
    );
    assert!(
        parse_meta(&[], &re)
            .unwrap()
            .execution_observation_attempts
            .is_none()
    );
}

#[test]
fn execution_observation_attempts_reject_malformed_or_repeated_declarations() {
    let re = meta_re();
    for value in [
        "",
        " ",
        "0",
        "1,0",
        "1,1",
        "1,",
        ",1",
        "1,,2",
        "-1",
        "one",
        "18446744073709551616",
    ] {
        let error =
            parse_meta(&[format!("-- @native_observation_attempts={value}")], &re).unwrap_err();
        assert!(
            error.to_string().contains("native_observation_attempts"),
            "{value:?}: {error:#}"
        );
    }
    assert!(
        parse_meta(
            &[
                "-- @native_observation_attempts=1".into(),
                "-- @native_observation_attempts=2".into()
            ],
            &re
        )
        .is_err()
    );
}
