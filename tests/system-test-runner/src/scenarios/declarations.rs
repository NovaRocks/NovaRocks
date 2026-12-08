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

//! Shared declarations consumed by scenario owners in the same domain. This
//! module declares no scenarios; discovery continues to use `scenarios::all`.

use crate::scenario::{ScenarioDeclaration, ScenarioEnvironmentInput, ScenarioHeavyReason};
use novarocks_test_functional_catalog::InputKind;

#[track_caller]
pub(super) fn for_container(module: &str, name: &str, explicit: bool) -> ScenarioDeclaration {
    for_definition(module, name, explicit, InputKind::Container)
}

#[track_caller]
pub(super) fn for_member(module: &str, name: &str, explicit: bool) -> ScenarioDeclaration {
    for_definition(module, name, explicit, InputKind::Member)
}

#[track_caller]
pub(super) fn for_definition(
    module: &str,
    name: &str,
    explicit: bool,
    kind: InputKind,
) -> ScenarioDeclaration {
    use super::task_creation::constant_capacity::LARGE_STATIC;
    let mut declaration = ScenarioDeclaration {
        owned_inputs: vec![crate::scenario::definition_input(
            std::panic::Location::caller().file(),
            kind,
        )],
        ..Default::default()
    };
    let private_rest_warehouse = uses_private_rest_warehouse(module, name);
    let env: &[(&str, &str)] = match module {
        "coordinator_lifecycle" if private_rest_warehouse => &[],
        "query_tool" => &[("NOVA_CI_ARTIFACT_RECEIPT", "file-content")],
        "paimon" => &[
            ("NOVAROCKS_PAIMON_FIXTURE_MANIFEST", "file-content"),
            ("NOVA_ENV_REST_ENV_FILE", "file-content"),
            ("AWS_S3_ACCESS_KEY_ID", "value"),
            ("AWS_S3_SECRET_ACCESS_KEY", "value"),
        ],
        "uea4_scan_readiness" => &[
            ("NOVAROCKS_ICEBERG_REST_URI", "value"),
            ("NOVAROCKS_ICEBERG_REST_WAREHOUSE", "value"),
            ("AWS_S3_ENDPOINT", "value"),
            ("NOVAROCKS_PAIMON_FIXTURE_MANIFEST", "file-content"),
            ("NOVA_ENV_REST_ENV_FILE", "file-content"),
            ("AWS_S3_ACCESS_KEY_ID", "value"),
            ("AWS_S3_SECRET_ACCESS_KEY", "value"),
        ],
        "uea4_catalog_planning" => &[
            ("NOVAROCKS_UEA4A4_ICEBERG_FIXTURE_MANIFEST", "file-content"),
            ("NOVAROCKS_UEA4A4_PAIMON_FIXTURE_MANIFEST", "file-content"),
            ("NOVAROCKS_UEA4A4_S3_ACCESS_KEY_ID", "value"),
            ("NOVAROCKS_UEA4A4_S3_SECRET_ACCESS_KEY", "value"),
            ("AWS_S3_ACCESS_KEY_ID", "value"),
            ("AWS_S3_SECRET_ACCESS_KEY", "value"),
        ],
        "coordinator_lifecycle" => &[
            ("NOVAROCKS_ICEBERG_REST_URI", "value"),
            ("NOVAROCKS_ICEBERG_REST_WAREHOUSE", "value"),
            ("AWS_S3_ENDPOINT", "value"),
        ],
        _ => &[],
    };
    declaration.env_inputs = env
        .iter()
        .map(|&(name, kind)| ScenarioEnvironmentInput { name, kind })
        .collect();
    if private_rest_warehouse
        || module.starts_with("mv_")
        || matches!(
            module,
            "catalog_publication"
                | "sql_client_ctas"
                | "table_maintenance"
                | "listing_real_rest"
                | "uea4_range_reads"
                | "iceberg_manifest_pruning"
                | "iceberg_delete_applicability"
                | "iceberg_delete_warm"
                | "managed_output_storage"
        )
        || name.contains("vended-")
        || name == "catalog-state/drop-blocked-by-mv"
    {
        declaration.env_inputs.extend(
            [
                "DOCKER_CONTEXT",
                "DOCKER_HOST",
                "DOCKER_TLS_VERIFY",
                "DOCKER_CERT_PATH",
                "DOCKER_CONFIG",
                "NOVA_FIXTURE_STORE",
                "XDG_CONFIG_HOME",
                "XDG_CACHE_HOME",
                "XDG_STATE_HOME",
            ]
            .into_iter()
            .map(|name| ScenarioEnvironmentInput {
                name,
                kind: "value",
            }),
        );
    }
    if explicit {
        let (reason, detail) = if private_rest_warehouse {
            (
                "fixture",
                "Starts a private Docker Iceberg REST warehouse with the original invocation budget.",
            )
        } else if name == LARGE_STATIC {
            (
                "cost",
                "Generates and transports two large static VALUES inputs with an isolated FE SQL text length overlay.",
            )
        } else if matches!(
            module,
            "uea4_catalog_planning" | "uea4_scan_readiness" | "paimon"
        ) {
            (
                "dataset",
                "Requires an explicitly prepared provider dataset or independently generated oracle receipt.",
            )
        } else if module == "iceberg_manifest_pruning" {
            (
                "external-programs",
                "Requires private Docker REST, object store and Spark, the released Trino 484 image, and a JDK/Maven for the Java Iceberg 1.12.0 writer.",
            )
        } else if name == "mv/external-refresh-and-cold-recovery"
            || matches!(
                module,
                "uea4_range_reads" | "iceberg_delete_applicability" | "iceberg_delete_warm"
            )
        {
            (
                "fixture",
                "Requires private Docker REST, object store and Spark to generate and verify deterministic data within the invocation.",
            )
        } else if matches!(
            module,
            "mv_recovery"
                | "mv_uea7"
                | "mv_uea7_documents"
                | "mv_uea7_handover"
                | "mv_uea7_incarnation"
                | "mv_uea7_storage"
                | "sql_client_ctas"
                | "catalog_publication"
                | "table_maintenance"
                | "listing_real_rest"
                | "coordinator_lifecycle"
        ) || name.contains("vended-")
            || name == "catalog-state/drop-blocked-by-mv"
            || module == "rpc_trust"
        {
            (
                "fixture",
                "Requires an isolated Docker provider fixture or an explicitly supplied external catalog fixture.",
            )
        } else {
            (
                "cost",
                "Explicit distributed lifecycle, protocol-fault or concurrency scenario outside the default functional baseline.",
            )
        };
        declaration.heavy = Some(ScenarioHeavyReason { reason, detail });
    }
    declaration
}

fn uses_private_rest_warehouse(module: &str, name: &str) -> bool {
    matches!(
        module,
        "distributed_writer"
            | "exchange_flow"
            | "exchange_flow_cte_retained"
            | "execution_failure"
            | "sql_client"
    ) || name.starts_with("query-lifecycle/json-membership-")
        || name.starts_with("task-creation/replacement-memory-")
        || matches!(
            name,
            "catalog-state/catalog-attachment-restart"
                | "connector/access-domain-cache-isolation"
                | "connector/catalog-fe-restart-cache"
                | "connector/catalog-read-write-runtime"
                | "connector/catalog-ready-lifecycle"
                | "connector/catalog-version-drain"
                | "connector/distributed-reader-cancel"
                | "connector/distributed-reader-kill-connection"
                | "connector/iceberg-paimon-read"
                | "connector/iceberg-typed-read-data"
                | "connector/predicate-page-index-pruning"
                | "connector/static-catalog-placement"
                | "connector/static-credential-generation"
                | "connector/static-page-index-defaults"
                | "connector/uea5d-multi-split-dop"
                | "coordinator-lifecycle/catalog-partial-readiness"
                | "coordinator-lifecycle/static-file-disposable-carrier"
                | "membership/catalog-manifest-pages"
                | "membership/discovery-iceberg"
                | "membership/pre-ready-dml-no-recovery"
                | "membership/pre-ready-replan"
                | "membership/worker-drain-shutdown"
                | "query-lifecycle/distributed-limit-stages"
                | "query-lifecycle/fe-crash"
                | "query-lifecycle/fe-terminal-retained-crash"
                | "query-lifecycle/json-relational-keys"
                | "query-lifecycle/limit-zero-unknown-sender"
                | "query-output/deep-wide-types"
                | "query-output/ordered-aggregate-depth64"
                | "query-output/typed-layout"
                | "runtime-filter/accepted-after-ack-drop"
                | "runtime-filter/cancel-terminal-ack-replay"
                | "runtime-filter/ncp-5-feedback-contract-digest-corrupt"
                | "runtime-filter/ncp-5-feedback-unavailable"
                | "runtime-filter/ncp-5-partitioned-feedback-pruning"
                | "runtime-filter/nid-2-foreign-attempt-rejection"
                | "state-family/wipe-start-rebuild"
                | "trino-protocol/command-completion-shape"
                | "trino-protocol/ddl-update-type"
                | "trino-protocol/query-observation-and-kill"
                | "trino-protocol/session-effects"
        )
}
