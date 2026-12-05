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
    let env: &[(&str, &str)] = match module {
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
        "frontend_lifecycle" => &[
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
    if module.starts_with("mv_")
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
        let (reason, detail) = if name == LARGE_STATIC {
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
                | "frontend_lifecycle"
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
