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

use crate::scenario::{
    ScenarioDeclaration, ScenarioEnvironmentInput, ScenarioHeavyReason, ScenarioImpact,
};

pub(super) fn for_module(module: &str, name: &str, explicit: bool) -> ScenarioDeclaration {
    let private_rest_warehouse = uses_private_rest_warehouse(module, name);
    let domains: &[&str] = match module {
        "query_output" => &[
            "novarocks/query/trino-http/**",
            "novarocks/query/statements/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/result/types/**",
            "novarocks/result/render/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/kernel/**",
            "novarocks/native-adapter/**",
            "novarocks/worker/**",
            "novarocks-server/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "tests/system-test-runner/src/actors/trino_protocol.rs",
        ],
        "sql_client" | "sql_client_ctas" | "query_tool" => &[
            "novarocks/query/trino-http/**",
            "novarocks/query/statements/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/connector/iceberg/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/kernel/**",
            "novarocks/worker/**",
            "novarocks/native-adapter/**",
            "novarocks/result/types/**",
            "novarocks/result/render/**",
            "novarocks-server/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        "trino_protocol" => &[
            "novarocks/http-access/**",
            "novarocks/native-adapter/src/management_http.rs",
            "novarocks/query/trino-http/**",
            "novarocks/result/render/**",
            "novarocks/result/types/**",
            "novarocks/sql/planner/src/compiler/root_render_type.rs",
            "novarocks/query/statements/src/session*.rs",
            "novarocks/query/statements/src/session_control/**",
            "novarocks/query/statements/src/sql/session/**",
            "novarocks/query/statements/src/query_control.rs",
            "novarocks/query/statements/src/protocol_delivery.rs",
            "novarocks/query/statements/src/client_query_id.rs",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks-server/**",
            "tests/system-test-runner/src/actors/trino_protocol.rs",
        ],
        "example_role_directories" => &[
            "novarocks-fe.example/**",
            "novarocks-be.example/**",
            "novarocks-server/**",
            "novarocks/connector/iceberg/**",
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "docker/iceberg-rest/**",
        ],
        "role_directories" => &[
            "novarocks-server/**",
            "novarocks/http-access/**",
            "novarocks/native-adapter/**",
            "novarocks/rpc/trust/**",
            "novarocks/server/frontend/**",
            "novarocks/query/trino-http/**",
            "novarocks/connector/iceberg/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "docker/iceberg-rest/**",
            "docker/fixture-inputs/**",
            "tools/ci/lib/server.sh",
        ],
        "backend_membership" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/worker/**",
            "novarocks/native-adapter/**",
            "novarocks/execution-contract/**",
            "novarocks-server/**",
        ],
        "rpc_trust" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/rpc/trust/**",
            "novarocks/native-adapter/**",
            "novarocks/worker/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/execution-contract/**",
            "novarocks-server/**",
        ],
        "catalog_state"
        | "state_family"
        | "catalog_publication"
        | "listing"
        | "listing_real_rest" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/catalog/service/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/query/statements/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/connector/**",
            "novarocks/storage/fs/**",
        ],
        "connector"
        | "paimon"
        | "iceberg_manifest_pruning"
        | "iceberg_delete_applicability"
        | "iceberg_delete_warm"
        | "uea4_catalog_planning"
        | "uea4_range_reads"
        | "uea4_scan_readiness" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/connector/**",
            "novarocks/storage/fs/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/worker/**",
            "novarocks/execution/kernel/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/local-program/**",
            "novarocks/native-adapter/**",
        ],
        "distributed_writer" | "table_maintenance" | "managed_output_storage" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/connector/iceberg/**",
            "novarocks/storage/fs/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/query/statements/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/kernel/**",
            "novarocks/worker/**",
            "novarocks/native-adapter/**",
        ],
        "exchange_flow" | "exchange_flow_cte_retained" => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/execution/kernel/**",
            "novarocks/execution-contract/**",
            "novarocks/native-adapter/**",
            "novarocks/worker/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/query/statements/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/physical-plan/**",
            "novarocks/execution/plan-codec/**",
            "novarocks/task-codec/**",
            "novarocks/proto-codec/**",
            "novarocks/execution/local-program/**",
            "novarocks/execution/local-compiler/**",
            "novarocks/connector/iceberg/**",
            "novarocks/storage/fs/**",
            "novarocks-server/**",
        ],
        "memory_attribution" => &[
            "novarocks/scalar/functions/src/builtin/regexp_count/**",
            "novarocks/scalar/expression/src/evaluator/guarded/regexp.rs",
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/resource/memory/**",
            "novarocks/native-adapter/**",
            "novarocks/storage/fs/**",
            "novarocks/spi/src/connector/read_stack/**",
            "novarocks/execution/kernel/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/worker/**",
            "novarocks-server/**",
        ],
        module if module.starts_with("mv_") => &[
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/query/statements/**",
            "novarocks/catalog/service/**",
            "novarocks/maintenance/mv/**",
            "novarocks/connector/iceberg/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/execution/kernel/**",
            "novarocks/storage/fs/**",
        ],
        "frontend_lifecycle"
        | "runtime_filter"
        | "task_creation"
        | "rpc_ingress"
        | "execution_failure_prepared" => &[
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/query/statements/**",
            "novarocks/query/trino-http/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "novarocks/worker/**",
            "novarocks/execution/kernel/**",
            "novarocks/execution-contract/**",
            "novarocks/native-adapter/**",
            "novarocks/execution/plan-codec/**",
            "novarocks/execution/local-program/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/result/types/**",
        ],
        "result_delivery_root_reply"
        | "result_delivery_held_late_ack"
        | "result_delivery_progress"
        | "result_delivery_concurrency"
        | "result_delivery_deadline"
        | "result_delivery_closing"
        | "query_concurrency" => &[
            "novarocks/query/trino-http/**",
            "novarocks/result/render/**",
            "novarocks/result/types/**",
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/query/statements/**",
            "novarocks/coordination/types/**",
            "novarocks/worker/**",
            "novarocks/execution/kernel/**",
            "novarocks/execution-contract/**",
            "novarocks/native-adapter/**",
            "novarocks/execution/plan-codec/**",
            "novarocks/task-codec/**",
            "novarocks/proto-codec/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "tests/system-test-runner/src/actors/sql.rs",
            "tests/system-test-runner/src/actors/trino_protocol.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        _ => &[
            "novarocks/server/frontend/**",
            "novarocks/coordination/attempt/**",
            "novarocks/coordination/types/**",
            "novarocks/query/statements/**",
            "novarocks/query/trino-http/**",
            "novarocks/worker/**",
            "novarocks/execution/kernel/**",
            "novarocks/execution-contract/**",
            "novarocks/native-adapter/**",
            "novarocks/execution/plan-codec/**",
            "novarocks/execution/local-program/**",
            "novarocks/sql/planner/**",
            "novarocks/sql/testkit/**",
            "novarocks/result/types/**",
        ],
    };
    let mut paths = domains
        .iter()
        .map(|path| (*path).to_owned())
        .collect::<Vec<_>>();
    // Public materialization and storage geometry are execution dependencies.
    // Keep their impact with the same scenario domain, including failure facts.
    if domains.contains(&"novarocks/execution/kernel/**") {
        paths.push("novarocks/scalar/value-arrays/**".into());
    }
    paths.extend([
        format!("tests/system-test-runner/src/scenarios/{module}.rs"),
        "tests/trino-client/**".into(),
        "tests/cluster-harness/**".into(),
        "tests/test-support/**".into(),
        "novarocks/failpoint/**".into(),
        "tests/system-test-runner/src/*.rs".into(),
        "tests/system-test-runner/src/scenarios/declarations.rs".into(),
        "novarocks/types/**".into(),
    ]);
    if module == "result_delivery" {
        paths.extend(
            [
                "novarocks/query/trino-http/**",
                "novarocks/result/render/**",
                "tests/system-test-runner/src/actors/sql.rs",
                "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
                "tests/system-test-runner/src/scenarios/independent_root_target.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_inputs.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_trino_protocol.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_trino_retention.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_trino_rows.rs",
                "tests/system-test-runner/src/actors/trino_protocol.rs",
                "docs/testing/trc-3/root-read-refusal-v3.json",
                "tests/system-test-runner/src/scenarios/result_delivery_root_protocol.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_root_owned_probe.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if module == "result_delivery_root_reply" {
        paths.push("docs/testing/trc-3/root-reply-*-v2.json".into());
    }
    if module == "result_delivery_held_late_ack" {
        paths.extend(
            [
                "tests/system-test-runner/src/scenarios/result_delivery_root_protocol.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_root_owned_probe.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_root_held_response.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_inputs.rs",
                "tests/system-test-runner/src/scenarios/independent_root_target.rs",
                "tests/system-test-runner/src/scenarios/result_delivery_support.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if matches!(
        module,
        "execution_failure"
            | "execution_failure_prepared"
            | "execution_failure_representation"
            | "execution_failure_streaming"
    ) {
        paths.extend(
            [
                "novarocks/failure/types/**",
                "novarocks/failure/user-error/**",
                "novarocks/resource/memory-failure/**",
                "novarocks/resource/memory/**",
                "novarocks/scalar/function-types/**",
                "novarocks/scalar/functions/**",
                "novarocks/type-contract/**",
                "novarocks/connector-contract/**",
                "novarocks/proto-codec/**",
                "novarocks/task-codec/**",
                "novarocks/execution/local-compiler/**",
                "novarocks/result/render/**",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if matches!(
        module,
        "execution_failure" | "execution_failure_representation" | "execution_failure_streaming"
    ) {
        paths.extend(
            [
                "novarocks/query/trino-http/**",
                "tests/trino-client/**",
                "tests/system-test-runner/src/actors/sql.rs",
                "tests/system-test-runner/src/actors/trino_protocol.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if module == "mv_recovery" && name == "mv/current-dependency-recheck" {
        paths.extend(
            [
                "novarocks/spi/src/connector/**",
                "novarocks/connector-contract/**",
                "novarocks/connector/iceberg/**",
                "novarocks/failure/types/**",
                "tests/system-test-runner/src/scenarios/mv_control_plan.rs",
                "tests/system-test-runner/src/scenarios/mv_uea7.rs",
                "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs",
                "tests/system-test-runner/src/scenarios/mv_uea7_documents/wire.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if module == "managed_output_storage" {
        paths.extend(
            [
                "tests/system-test-runner/src/scenarios/connector.rs",
                "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
                "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
                "tests/system-test-runner/src/scenarios/writer_statement_actor.rs",
                "docker/iceberg-rest/**",
                "docker/fixture-inputs/**",
                "tests/fixtures/iceberg-rest-publication/**",
            ]
            .map(str::to_owned),
        );
    }
    if module == "distributed_writer" {
        paths.extend(
            [
                "tests/system-test-runner/src/scenarios/distributed_writer_row_level.rs",
                "tests/system-test-runner/src/scenarios/distributed_writer_dop_observation.rs",
                "tests/system-test-runner/src/scenarios/distributed_writer_same_file.rs",
                "tests/system-test-runner/src/scenarios/distributed_writer_small_slots.rs",
                "tests/system-test-runner/src/scenarios/exchange_flow.rs",
                "novarocks/execution-contract/**",
                "novarocks/result/types/**",
                "novarocks/execution/physical-plan/**",
                "novarocks/execution/plan-codec/**",
                "novarocks/task-codec/**",
                "novarocks/execution/local-program/**",
                "novarocks/execution/local-compiler/**",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if module == "query_concurrency" {
        paths.extend(
            [
                "novarocks/execution/local-program/**",
                "tests/system-test-runner/src/scenarios/query_concurrency_controls.rs",
                "tests/system-test-runner/src/scenarios/query_concurrency_trino.rs",
                "tests/system-test-runner/src/actors/trino_protocol.rs",
                "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            ]
            .map(str::to_owned),
        );
    }
    if module == "frontend_lifecycle" {
        paths.extend(
            [
                "novarocks/http-access/**",
                "tests/system-test-runner/src/scenarios/frontend_lifecycle/**",
            ]
            .map(str::to_owned),
        );
    }
    let fe_crash = matches!(
        name,
        "query-lifecycle/fe-crash" | "query-lifecycle/fe-terminal-retained-crash"
    );
    if module == "query_lifecycle" {
        paths.push("tests/system-test-runner/src/scenarios/query_lifecycle/**".into());
        if fe_crash {
            paths.extend(
                [
                    "novarocks/coordination/worker-decisions/**",
                    "novarocks/connector/iceberg/**",
                    "novarocks-server/**",
                    "tools/ci/fixtures/system-scenarios-base/**",
                    "tests/system-test-runner/src/actors/sql.rs",
                    "tests/system-test-runner/src/scenarios/exchange_flow.rs",
                    "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
                    "tests/system-test-runner/src/scenarios/paimon/scan_statement_actor.rs",
                ]
                .map(str::to_owned),
            );
        }
        if matches!(
            name,
            "query-lifecycle/query-timeout"
                | "query-lifecycle/client-abandonment"
                | "query-lifecycle/no-effect-read-after-backend-exit"
        ) || name.starts_with("query-lifecycle/nid-2-")
        {
            paths.extend(
                [
                    "novarocks/query/trino-http/**",
                    "tests/system-test-runner/src/actors/trino_protocol.rs",
                    "tests/system-test-runner/src/scenarios/result_delivery_deadline.rs",
                    "tests/system-test-runner/src/scenarios/trino_protocol.rs",
                ]
                .map(str::to_owned),
            );
        }
        if matches!(
            name,
            "query-lifecycle/distributed-baseline"
                | "query-lifecycle/live-backend-partition"
                | "query-lifecycle/limit-zero-unknown-sender"
                | "query-lifecycle/distributed-limit-stages"
        ) {
            paths.extend(
                [
                    "novarocks/query/trino-http/**",
                    "tests/system-test-runner/src/actors/sql.rs",
                    "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
                ]
                .map(str::to_owned),
            );
        }
    }
    // These private source dependencies follow the existing scenario calls
    // and path modules. They do not grant admission or classify stability.
    let helper_sources: &[&str] = match module {
        "result_delivery_concurrency" => &[
            "tests/system-test-runner/src/scenarios/result_delivery_support.rs",
            "tests/system-test-runner/src/scenarios/result_delivery_concurrency_tests.rs",
        ],
        "result_delivery_deadline" => &[
            "tests/system-test-runner/src/scenarios/result_delivery.rs",
            "tests/system-test-runner/src/scenarios/result_delivery_support.rs",
        ],
        "result_delivery_closing" => &[
            "tests/system-test-runner/src/scenarios/result_delivery_progress.rs",
            "tests/system-test-runner/src/scenarios/result_delivery_support.rs",
            "tests/system-test-runner/src/scenarios/trino_protocol.rs",
        ],
        "result_delivery_progress" => &[
            "tests/system-test-runner/src/scenarios/result_delivery.rs",
            "tests/system-test-runner/src/scenarios/result_delivery_support.rs",
        ],
        "backend_membership" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_dop_observation.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_row_level.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_same_file.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_small_slots.rs",
            "tests/system-test-runner/src/scenarios/exchange_flow.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
            "tests/system-test-runner/src/scenarios/writer_statement_actor.rs",
        ],
        "connector" => &[
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "distributed_writer" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_dop_observation.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_row_level.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_same_file.rs",
            "tests/system-test-runner/src/scenarios/distributed_writer_small_slots.rs",
            "tests/system-test-runner/src/scenarios/exchange_flow.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
            "tests/system-test-runner/src/scenarios/writer_statement_actor.rs",
        ],
        "exchange_flow" | "exchange_flow_cte_retained" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "execution_failure_prepared" => &[
            "tests/system-test-runner/src/scenarios/rpc.rs",
            "tests/system-test-runner/src/scenarios/task_creation.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        "iceberg_delete_applicability" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "iceberg_manifest_pruning" => &[
            "novarocks/failpoint/**",
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/datasketches-tck/interop/trino/rest-catalog/**",
            "tests/sql/fixtures/iceberg-manifest-pruning/**",
        ],
        "iceberg_delete_warm" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/paimon.rs",
            "tests/system-test-runner/src/scenarios/provider_mysql_actors.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "listing" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "listing_real_rest" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/listing.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "memory_attribution" => {
            &["tests/system-test-runner/src/scenarios/sql_execution_controls.rs"]
        }
        "mv_recovery" => &[
            "tests/system-test-runner/src/scenarios/mv_recovery/**",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_storage.rs",
        ],
        "mv_uea7_documents" => &[
            "tests/system-test-runner/src/scenarios/mv_recovery.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_storage.rs",
        ],
        "mv_uea7_handover" => &["tests/system-test-runner/src/scenarios/mv_uea7.rs"],
        "mv_uea7_incarnation" => &[
            "tests/system-test-runner/src/scenarios/mv_recovery.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_storage.rs",
        ],
        "mv_uea7_storage" => &[
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/mv_recovery.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs",
        ],
        "task_creation" => &[
            "tests/system-test-runner/src/scenarios/rpc.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        "rpc_ingress" => &[
            "tests/system-test-runner/src/scenarios/rpc.rs",
            "tests/system-test-runner/src/scenarios/task_creation.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        "rpc_trust" => &[
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/rpc_trust_controls.rs",
        ],
        "paimon" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "runtime_filter" => &["tests/system-test-runner/src/scenarios/sql_execution_controls.rs"],
        "table_maintenance" => &[
            "tests/system-test-runner/src/scenarios/mv_uea7.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
        ],
        "uea4_catalog_planning" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/paimon.rs",
            "tests/system-test-runner/src/scenarios/provider_mysql_actors.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "uea4_range_reads" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/paimon.rs",
            "tests/system-test-runner/src/scenarios/provider_mysql_actors.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
        ],
        "uea4_scan_readiness" => &[
            "tests/system-test-runner/src/scenarios/connector.rs",
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/paimon.rs",
            "tests/system-test-runner/src/scenarios/provider_mysql_actors.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs",
            "tests/system-test-runner/src/scenarios/uea4_catalog_planning.rs",
        ],
        _ => &[],
    };
    for &source in helper_sources {
        if !paths.iter().any(|path| path == source) {
            paths.push(source.into());
        }
    }
    if module.starts_with("mv_") {
        for source in [
            "tests/system-test-runner/src/scenarios/mv_control_plan.rs",
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs",
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs",
        ] {
            if !paths.iter().any(|path| path == source) {
                paths.push(source.into());
            }
        }
    }
    if paths
        .iter()
        .any(|path| path == "tests/system-test-runner/src/scenarios/storage_control_plan.rs")
        && !paths
            .iter()
            .any(|path| path == "tests/system-test-runner/src/scenarios/scan_statement_actor.rs")
    {
        paths.push("tests/system-test-runner/src/scenarios/scan_statement_actor.rs".into());
    }
    if module == "task_creation" {
        paths.push("tests/system-test-runner/src/actors/trino_protocol.rs".into());
    }
    if module == "exchange_flow_cte_retained" {
        paths.extend([
            "novarocks/execution/physical-plan/**".into(),
            "novarocks/execution/plan-codec/**".into(),
            "novarocks/execution/local-program/**".into(),
            "novarocks/execution/local-compiler/**".into(),
            "novarocks/resource/memory/**".into(),
            "novarocks/failpoint/**".into(),
            "tests/system-test-runner/src/scenarios/exchange_flow.rs".into(),
        ]);
    }
    if module == "exchange_normal_close" {
        paths.extend([
            "novarocks/execution/physical-plan/**".into(),
            "novarocks/execution/local-compiler/**".into(),
            "novarocks/task-codec/**".into(),
            "tests/system-test-runner/src/scenarios/exchange_flow.rs".into(),
            "tests/system-test-runner/src/scenarios/rpc.rs".into(),
            "tests/system-test-runner/src/scenarios/task_creation.rs".into(),
            "tests/system-test-runner/src/scenarios/query_lifecycle.rs".into(),
            "tests/system-test-runner/src/scenarios/result_delivery_root_protocol.rs".into(),
        ]);
    }
    if module == "query_lifecycle"
        && matches!(
            name,
            "query-lifecycle/limit-zero-unknown-sender"
                | "query-lifecycle/distributed-limit-stages"
        )
    {
        paths.extend([
            "novarocks/execution/physical-plan/**".into(),
            "novarocks/execution/plan-codec/**".into(),
            "novarocks/sql/planner/src/planner/distributed/**".into(),
            "novarocks/execution/local-compiler/**".into(),
            "novarocks/execution/local-program/**".into(),
            "novarocks/execution/kernel/src/exec/operators/limit_processor.rs".into(),
            "novarocks/execution/kernel/src/exec/pipeline/**".into(),
            "novarocks/failpoint/src/observation_marker.rs".into(),
            "tests/system-test-runner/src/scenarios/task_create_hold.rs".into(),
        ]);
        paths.extend([
            "novarocks/query/trino-http/**".into(),
            "tests/system-test-runner/src/actors/sql.rs".into(),
            "tests/system-test-runner/src/scenarios/connector.rs".into(),
            "tests/system-test-runner/src/scenarios/connector_control_plan.rs".into(),
            "tests/system-test-runner/src/scenarios/sql_execution_controls.rs".into(),
            "tests/system-test-runner/src/scenarios/paimon.rs".into(),
            "tests/system-test-runner/src/scenarios/scan_statement_actor.rs".into(),
            "tests/system-test-runner/src/scenarios/storage_control_plan.rs".into(),
        ]);
    }
    if private_rest_warehouse
        || module.starts_with("mv_")
        || matches!(
            module,
            "mv_uea7"
                | "mv_uea7_documents"
                | "mv_uea7_handover"
                | "mv_uea7_incarnation"
                | "mv_uea7_storage"
                | "sql_client_ctas"
                | "catalog_publication"
                | "table_maintenance"
                | "listing_real_rest"
        )
        || name.contains("vended-")
        || name == "catalog-state/drop-blocked-by-mv"
    {
        paths.extend([
            "docker/iceberg-rest/**".into(),
            "tests/fixtures/iceberg-rest-publication/**".into(),
        ]);
    }
    if name.contains("vended-") || name == "catalog-state/drop-blocked-by-mv" {
        paths.push("tests/system-test-runner/src/scenarios/mv_uea7.rs".into());
    }
    if module == "rpc_trust" && name.contains("vended-") {
        paths.push("tests/system-test-runner/src/scenarios/connector.rs".into());
    }
    if name == "catalog-state/drop-blocked-by-mv" {
        paths.extend([
            "novarocks/maintenance/mv/**".into(),
            "docker/fixture-inputs/**".into(),
            "tests/system-test-runner/src/scenarios/mv_control_plan.rs".into(),
            "tests/system-test-runner/src/scenarios/mv_uea7_documents.rs".into(),
        ]);
    }
    if module == "trino_protocol" && name == "trino-protocol/show-metadata-type-signatures" {
        paths.extend([
            "novarocks/connector/paimon/**".into(),
            "novarocks/scalar/functions/**".into(),
            "novarocks/query/statements/**".into(),
            "novarocks/sql/planner/**".into(),
            "novarocks/sql/testkit/**".into(),
        ]);
    }
    if module == "trino_protocol" && name == "trino-protocol/command-completion-shape" {
        paths.extend(
            [
                "novarocks/query/statements/**",
                "novarocks/sql/planner/**",
                "novarocks/sql/testkit/**",
                "novarocks/connector/iceberg/**",
                "novarocks/execution/kernel/**",
                "novarocks/worker/**",
                "novarocks/native-adapter/**",
            ]
            .into_iter()
            .map(str::to_owned),
        );
    }
    if module == "sql_client_ctas" {
        paths.extend([
            "tests/system-test-runner/src/actors/trino_protocol.rs".into(),
            "tests/system-test-runner/src/scenarios/trino_protocol.rs".into(),
        ]);
    }
    if paths.iter().any(|path| {
        matches!(
            path.as_str(),
            "novarocks/execution/local-program/**"
                | "novarocks/execution/local-compiler/**"
                | "novarocks/execution/physical-plan/**"
                | "novarocks/execution/plan-codec/**"
        )
    }) {
        paths.extend([
            "novarocks/scalar/expression-types/**".into(),
            "novarocks/scalar/expression/**".into(),
        ]);
    }
    if private_rest_warehouse {
        paths.extend([
            "tests/cluster-harness/src/isolated_iceberg_rest.rs".into(),
            "docker/fixture-inputs/**".into(),
        ]);
    }
    let mut declaration = ScenarioDeclaration {
        reference_inputs: Vec::new(),
        impact: ScenarioImpact { paths },
        env_inputs: Vec::new(),
        initial_state: Some("isolated"),
        basis: Some(if private_rest_warehouse {
            "Starts a private Docker REST warehouse for this invocation."
        } else {
            "Each invocation launches fresh FE/BE processes and a unique runtime directory; generated local stores, in-process services and any private Docker fixture belong to this invocation."
        }),
        heavy: None,
    };
    if fe_crash {
        declaration.basis = Some(
            "Fresh managed FE+3BE and a private preconfigured REST Iceberg warehouse for each invocation. An exact statement and FE launch own the crash. The same three BE launches supply ordered Participation evidence and offline resource readings before the ordinary successor reads the original table.",
        );
    }
    if module == "exchange_flow" {
        declaration.basis = Some(
            "Fresh FE+3BE and a private REST Iceberg warehouse; original invocation budget, authenticated finite statement/role scopes, exact stream fault receipts, actual SlotPool/call guards and joined SQL/process owners. No shared fixture mutation or prepared benchmark input.",
        );
    }
    if module == "exchange_flow_cte_retained" {
        declaration.basis = Some(
            "Fresh FE+3BE with a private partitioned Iceberg fixture. The original Trino statement and bounded authenticated hold are bound to the same signed probe Unit; only the declared finite TaskProtocol and ExchangeSnapshot observations are enabled. Proof uses the receiver's accepted Consumed close, exact original result or cancellation, and joined process/fault owners.",
        );
    }
    if module == "exchange_normal_close" {
        declaration.basis = Some(
            "Fresh FE+3BE, independent raw Task attempts and exact process scopes; the multicast case also authenticates and holds an actual granted Data Unit during withdrawal. The same-edge control uses the original pre-open withdrawal. Root End, Task exits and resource convergence are observed.",
        );
    }
    if name == "connector/distributed-writer-row-level-small-slots" {
        declaration.basis = Some(
            "Original row-level data, types, DOP and SQL deadlines on isolated FE+3BE; explicit floor1/max2/floating0/window1 and the authenticated actual append hold/end-scope protocol. Original writer/source-summary identities, resource convergence and real exits remain required.",
        );
    }
    if module == "query_tool" {
        declaration.impact.paths.extend([
            "tools/plan-quality/**".into(),
            "tools/ci/cargo-artifacts.py".into(),
            "tests/system-test-runner/fixtures/trino_query_probe.py".into(),
        ]);
    }
    use super::task_creation::constant_capacity::{
        DEFAULT_FOLD, DEFAULT_STATIC, LARGE_STATIC, OVERSIZE,
    };
    if matches!(
        name,
        DEFAULT_STATIC | DEFAULT_FOLD | LARGE_STATIC | OVERSIZE
    ) {
        declaration.impact.paths.extend([
            "novarocks/constant-contract/**".into(),
            "novarocks/arrow/batch-codec/**".into(),
            "novarocks/execution/local-compiler/**".into(),
            "novarocks/execution/physical-plan/**".into(),
            "novarocks/scalar/functions/**".into(),
            "novarocks/resource/workload-control/**".into(),
            "novarocks-server/**".into(),
            "tools/ci/fixtures/system-scenarios-base/**".into(),
            "tests/system-test-runner/src/scenarios/task_creation_constant_capacity.rs".into(),
            "tests/system-test-runner/src/scenarios/task_creation_constant_markers.rs".into(),
            "tests/system-test-runner/src/scenarios/query_lifecycle.rs".into(),
            "tests/system-test-runner/src/scenarios/task_evidence.rs".into(),
        ]);
        declaration.basis = Some(match name {
            DEFAULT_STATIC => {
                "Fresh managed 1FE+3BE at default query and Client window limits. Generates the 990,000-unit ASCII and alternating 8,193-row SQL inputs, checks typed row bags, exact statement and Task evidence, and original resource/role cleanup."
            }
            DEFAULT_FOLD => {
                "Independent managed 1FE+3BE at the same defaults. Generates a one-row rpad workload with a 9 MiB result before short projection, checks the typed Trino row and the function_translate step-four row, original Task exit, and resource/role cleanup."
            }
            LARGE_STATIC => {
                "Fresh managed 1FE+3BE generates a 9 MiB literal and six 3 MiB literals. Raises only the FE SQL text length and uses the default Client window, verifies typed Trino rows and linked IPC/Values evidence on an exact released Task, and checks resource/role cleanup."
            }
            OVERSIZE => {
                "Fresh managed 1FE+3BE uses an 8 MiB ordinary Request limit on every role. The 9 MiB optional fold must freeze, fail in FE before CreateTask is sent, and surface one typed resource rejection on attempt 1. Observes actual Task, resource and role cleanup."
            }
            _ => unreachable!(),
        });
    }
    let env: &[(&str, &str)] = match module {
        "frontend_lifecycle" if private_rest_warehouse => &[],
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
    if (!private_rest_warehouse || module == "paimon")
        && matches!(
            module,
            "paimon" | "uea4_scan_readiness" | "uea4_catalog_planning" | "frontend_lifecycle"
        )
    {
        declaration.initial_state = None;
        declaration.basis = Some(
            "Uses externally prepared or shared provider state; an invocation-wide reset or immutability contract has not been established.",
        );
    }
    if name.starts_with("mv/private-aggregate-conformance/")
        || matches!(
            module,
            "uea4_range_reads"
                | "iceberg_manifest_pruning"
                | "iceberg_delete_applicability"
                | "iceberg_delete_warm"
        )
    {
        declaration.initial_state = Some("isolated");
        declaration.basis = Some(
            "Creates and verifies deterministic fixture data inside the scenario's private REST, object-store and Spark lifecycle before using it on 1FE+3BE.",
        );
        declaration
            .impact
            .paths
            .push("docker/iceberg-rest/**".into());
        if matches!(
            module,
            "iceberg_manifest_pruning" | "iceberg_delete_applicability" | "iceberg_delete_warm"
        ) {
            declaration
                .impact
                .paths
                .push("tests/sql/fixtures/iceberg-delete-applicability/**".into());
        }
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
                | "frontend-lifecycle/catalog-partial-readiness"
                | "frontend-lifecycle/static-file-disposable-carrier"
                | "membership/catalog-manifest-pages"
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

#[cfg(test)]
mod tests {
    #[test]
    fn p10_exchange_and_small_slot_writer_share_their_actual_input_owners() {
        let scenarios = super::super::all();
        for id in [
            "exchange/bounded-backpressure",
            "exchange/cross-query-probe-build",
            "exchange/unit-replay",
            "exchange/grant-subscription-rebuild",
            "exchange/long-wait-without-idle-failure",
            "exchange/control-liveness",
            "connector/distributed-writer-row-level-small-slots",
        ] {
            let matches: Vec<_> = scenarios
                .iter()
                .filter(|scenario| scenario.name() == id)
                .collect();
            assert_eq!(
                matches.len(),
                1,
                "P10 exact ID must be registered once: {id}"
            );
            let declaration = matches[0].declaration();
            assert_eq!(declaration.initial_state, Some("isolated"));
            for owner in [
                "novarocks/execution/kernel/**",
                "novarocks/execution/physical-plan/**",
                "novarocks/task-codec/**",
                "tests/cluster-harness/**",
                "tests/system-test-runner/src/scenarios/exchange_flow.rs",
            ] {
                assert!(
                    declaration.impact.paths.iter().any(|path| path == owner),
                    "{id} omits {owner}"
                );
            }
        }
    }

    #[test]
    fn every_scenario_declares_shared_process_and_session_owners() {
        let scenarios = super::super::all();
        assert!(!scenarios.is_empty());
        for scenario in scenarios {
            let declaration = scenario.declaration();
            for shared in [
                "tests/trino-client/**",
                "tests/cluster-harness/**",
                "tests/test-support/**",
                "novarocks/failpoint/**",
            ] {
                assert!(
                    declaration.impact.paths.iter().any(|path| path == shared),
                    "{} omits its shared launch owner {shared}",
                    scenario.name(),
                );
            }
        }
    }
}
