#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Generate the CPA-12 vocabulary ledger from the pinned stage-one inputs."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path, PurePosixPath
import re
import subprocess

from migrate import SQL_PARTITION_ALGORITHM_DIRECTIVE


TOKEN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:-[A-Za-z0-9_]+)*")
NATIVE = re.compile(r"(?<![A-Za-z])native", re.IGNORECASE)
EMBEDDED_NATIVE = re.compile(r"(?<=[a-z0-9])Native(?=[A-Z0-9]|$)")
DEFINITION = re.compile(r"\b(?:fn|struct|enum|trait|type|union|const|static|mod)\s+$")
COMMENT = re.compile(r"^\s*(?://|#(?!\[)|--|\*)")
HISTORICAL = (
    ".codex/handoffs/",
    "docs/adr/",
    "docs/guides/development/tst-g2-validation-status.md",
    "docs/testing/",
    "docs/workbench/workflow/archive/",
    "vendor/",
)
CATEGORY_REASONS = {
    "rpc": "CPA-12 §2.2 ①: interprocess RPC and transport",
    "backend": "CPA-12 §2.2 ②: logical execution with backend participants",
    "compatibility": "CPA-12 §2.2 ③: compatibility island",
    "engine": "CPA-12 §2.2 ④: engine-owned representation or algorithm",
    "deployment": "CPA-12 §2.2 ⑤: deployment wording",
    "generic": "CPA-12 §2.2 G: independent technical meaning or upstream name",
    "exception": "CPA-12 §2.2: established configuration, persistence, or retained owner",
    "stage-one": "CPA-12 §2.1: Cargo package identity resolved in the preceding step",
    "historical": "CPA-12 §2.2: historical record or third-party material",
}

IDL = {
    "NATIVE_JSON": "JSON_VALUE",
    "SCALAR_NATIVE_JSON": "SCALAR_JSON_VALUE",
    "JSON_PATH_FORMAT_NATIVE": "JSON_PATH_FORMAT_JSON_VALUE",
    "NativeRenderType": "RenderType",
    "native_type": "render_type",
    "NativeCompatibilityId": "CompatibilityId",
    "native_compatibility_id": "compatibility_id",
    "NativeResultSupportGeometry": "ResultSupportGeometry",
    "transport_frontend_native_additional_bytes": "transport_frontend_rpc_additional_bytes",
    "ORDERED_COMPARISON_ALGORITHM_NATIVE_SCALAR_ORDER_V1":
        "ORDERED_COMPARISON_ALGORITHM_SCALAR_ORDER_V1",
}
for algorithm in ("EXCHANGE_V1", "BUCKET_CRC32_V1", "HIERARCHICAL_V1",
                  "EXCHANGE_V2", "VARIANT_V1", "VARIANT_GROUPING_V1"):
    IDL[f"PARTITION_HASH_ALGORITHM_NATIVE_{algorithm}"] = f"PARTITION_HASH_ALGORITHM_{algorithm}"

# Local naming exceptions specify the distinction the old term failed to make.
EXACT = {
    "NATIVE_COMPAT_EPOCH": ("COMPATIBILITY_EPOCH", "compatibility"),
    "NativeRunFailed": ("RunFailed", "backend"),
    "NativeJson": ("JsonValue", "engine"),
    "ScalarNativeJson": ("ScalarJsonValue", "engine"),
    "NativeVariant": ("VariantValue", "engine"),
    "native_json": ("json_value", "engine"),
    "native_json_type": ("json_value_type", "engine"),
    "native_variant": ("variant_value", "engine"),
    "variant_native": ("variant_value", "engine"),
    "native_observation": ("execution_observation", "backend"),
    "native_observations": ("execution_observations", "backend"),
    "native-direct-controls": ("direct-execution-controls", "backend"),
    "native_direct_controls": ("direct_execution_controls", "backend"),
    "native_sql_controls": ("sql_execution_controls", "backend"),
    "native-observation": ("execution-observation", "backend"),
    "native-observations": ("execution-observations", "backend"),
    "native-observation-cancel": ("execution-observation-cancel", "backend"),
    "native-raw-observations": ("execution-raw-observations", "backend"),
    "native-statistics-dataflow": ("statistics-dataflow", "deployment"),
    "native-data": ("rpc-data", "rpc"),
    "native-refusal-trino": ("rpc-refusal-trino", "rpc"),
    "native-creation": ("task-creation", "rpc"),
    "native_create_hold": ("task_create_hold", "rpc"),
    "native_creation": ("task_creation", "rpc"),
    "native-trust": ("rpc-trust", "rpc"),
    "native-trust-vending-coordinator": ("rpc-trust-vending-coordinator", "rpc"),
    "native-trust.md": ("internal-communication.md", "rpc"),
    "native_ingress": ("rpc_ingress", "rpc"),
    "native_type_construction": ("type_construction", "engine"),
    "native_type_decode": ("type_decode", "engine"),
    "native_transport": ("rpc_transport", "rpc"),
    "native_runtime_filter": ("rpc_runtime_filter", "rpc"),
    "NativeExecutionContractError": ("BackendExecutionContractError", "backend"),
    "NativeEffect": ("BackendEffect", "backend"),
    "NativeFact": ("BackendFact", "backend"),
    "NativeAction": ("BackendAction", "backend"),
    "NativeExecutor": ("BackendExecutor", "backend"),
    "NativeChannelKey": ("RpcChannelKey", "rpc"),
    "NativeTypedScanLiveDynamicFilterFactory": ("BackendTypedScanLiveDynamicFilterFactory", "backend"),
    "native_comparisons": ("metadata_comparisons", "engine"),
    "left_native": ("left_json", "engine"),
    "right_native": ("right_json", "engine"),
    "input_native": ("rpc_input", "rpc"),
    "native_trust_mode": ("rpc_trust_mode", "rpc"),
    "native_execution_adapter": ("backend_execution_adapter", "backend"),
    "NativeAttemptSourceCaptures": ("DistributedAttemptSourceCaptures", "backend"),
    "native_fragment": ("static_fragment", "engine"),
    "native_fragments": ("compiled_fragments", "engine"),
    "native_template": ("compiled_template", "engine"),
    "native_counter": ("profile_counter", "engine"),
    "native_collector": ("startup_collector", "backend"),
    "native_tail": ("backend_tail", "backend"),
    "native_faults": ("rpc_faults", "rpc"),
    "native_before": ("tasks_before", "rpc"),
    "native_after": ("tasks_after", "rpc"),
    "native1FE": ("1FE", "deployment"),
    "TST_G9B3_NATIVE_UNKNOWN_AFTER_AP_EXIT": ("TST_G9B3_BACKEND_UNKNOWN_AFTER_AP_EXIT", "backend"),
    "NOVAROCKS_TST_G9B3_NATIVE_UNKNOWN_AFTER_AP_EXIT": (
        "NOVAROCKS_TST_G9B3_BACKEND_UNKNOWN_AFTER_AP_EXIT", "backend",
    ),
    "native_tuple_hashes_observed": ("exchange_v1_hashes_observed", "engine"),
    "native_build_identity": ("build_identity", "deployment"),
    "NOVAROCKS_BUILDINFO_NATIVE_IDENTITY": ("NOVAROCKS_BUILDINFO_BUILD_IDENTITY", "deployment"),
    "NATIVE_IDENTITY": ("BUILD_IDENTITY", "deployment"),
    "_native": ("_accounting", "engine"),
}
NAME_TOKENS_TO_KEEP = {
    "native-adapter", "novarocks-native-adapter", "novarocks_native_adapter",
    "native_adapter", "native_proto", "NATIVE20",
    "STATE_ENCODING_NATIVE_COLUMN_V1", "StateEncodingNativeColumnV1", "NativeColumnV1",
    "NOVAROCKS_NATIVE_SHARED_SECRET", "NOVAROCKS_NATIVE_TRUST_REST_BEARER",
    "NOVAROCKS_SYSTEM_NATIVE_TRUST_SECRET",
    "NOVAROCKS_NATIVE_BUILD_IDENTITY",
    "NOVA_CI_NATIVE_CROSS_PROCESS_CORE", "NOVA_CI_NATIVE_CROSS_PROCESS_FULL",
    "NOVA_CI_NATIVE_CROSS_PROCESS_REQUIRED", "native_proxy", "native-roots",
    "original_native02_variables", "p10-native03",
    "native_query_contexts_active", "native_query_active_tasks",
}
GENERIC = {
    "as_native", "from_native", "to_native", "native-endian", "native_endian",
    "ArrowNativeType", "ArrowNativeTypeOp", "NativeEndian", "NativeTls",
    "NativeTlsConnector", "NativeCodeLoader", "NativeLibrary", "NativeDataVersion",
    "native_byte_order", "native_offset", "hdfs-native", "hdfs_native", "HdfsNative", "lake-native",
    "lake_native", "lake_native_mv_smoke", "cloud-native", "cloud_native", "CloudNative",
    "native-image", "enable-native-access",
    "NativeCommitPhase", "MysqlNativeCommitDispatcher", "MysqlNativeError",
    "METADATA_DEPTH_NATIVE_COMMIT_OBSERVED", "metadata_depth_native",
    "commit_native", "connector_native_datum",
}
PRESERVED_STRING_KEYS = {
    "native_build_identity": "Build-information documents use this existing provenance key.",
    "native_exit_code": "Verification records use this existing process-provenance key.",
    "native_observation_attempts": "SQL fixtures use this existing observation directive.",
    "native_scenario_seconds": "The frozen real-REST fixture declares this input.",
    "native_freeze": "The real-REST scenario retains its existing evidence key.",
    "native_freeze_qualification": "The real-REST scenario retains its existing evidence key.",
    "native_drop_execution_proved": "The real-REST fixture records this execution fact.",
    "native_trust_deployment_id": "Effective launch documents retain this evidence key.",
    "native_handler_body_frame_and_marker_exit": "The scenario retains its existing exit evidence key.",
    "body_frame_and_native_marker_exit": "The scenario retains its existing exit evidence key.",
    "functional_native_observation": "The scenario retains its existing observation evidence key.",
    "native_transport_tagged_bytes_after_exit": "The scenario retains its existing byte evidence key.",
    "native_before_tasks_created": "The deadline scenario retains its existing evidence key.",
    "native_after_tasks_created": "The deadline scenario retains its existing evidence key.",
    "native_acceptance": "The deferred acceptance scenario retains its existing evidence key.",
    "expected_native_bytes": "The retention scenario retains its existing evidence key.",
    "native_tasks_created": "The Trino rows scenario retains its existing evidence key.",
    "native_segment_bytes": "The Trino rows scenario retains its existing evidence key.",
    "native_topology": "The catalog planning scenario retains its existing evidence key.",
    "uea4g_native": "The SQL fixture retains its existing namespace.",
    "frontend_native": "The restart scenario retains its existing frontend evidence key.",
    "backend_native": "The restart scenario retains its existing backend evidence key.",
    "exchange_flow.native_flow.rows": "The exchange-flow fixture retains its existing table.",
    "exchange_flow.native_flow.broadcast_build": "The exchange-flow fixture retains its existing table.",
    "exchange_flow.native_flow.retained_rows": "The exchange-flow fixture retains its existing table.",
}
PRESERVED_FIXTURE_SUFFIXES = {
    ".sql": "SQL statements and directives are fixture inputs.",
    ".result": "Golden outputs record the existing SQL fixture contract.",
    ".log": "Checked-in logs preserve the original tool output.",
}
GENERIC_TOOL_PREFIXES = (
    "docker/iceberg-rest/tests/", "tools/ci/aliyun_ci/", "tools/ci/tests/", "tools/ci/verification/",
)
GENERIC_TOOL_FILES = {
    ".config/nextest.toml",
    "docker/fixture-inputs/fixture_inputs.py",
    "docker/fixture-inputs/provision.py",
    "docker/foundationdb/README.md",
    "docker/iceberg-rest/fixture_runtime.py",
    "docker/iceberg-rest/machine_runtime.py",
    "docker/iceberg-rest/rest-mv/build/verification-metadata.xml",
    "docker/iceberg-rest/runtime_entry.py",
    "tests/cluster-harness/src/fixture_run.rs",
    "tools/ci/baselines/admission-scope.json",
    "tools/ci/lib/invocation_record.py",
    "tools/ci/lib/sql_suites.sh",
    "tools/ci/local-full-ci.sh",
    "tools/ci/sql-suite-map.py",
    "tools/ci/test-run.py",
    "tools/dev/linux_env.py",
    "tools/dev/migrate_suite_iceberg_v3.py",
}
COMPATIBILITY_SELECTOR_FILES = (
    "tools/ci/local-full-ci.sh",
    "tools/ci/tests/system-scenarios-stage-test.sh",
    "tools/ci/tests/verification-run-test.py",
    "tools/ci/verification/run.py",
)
SQL_FIXTURE_IDENTITIES = {
    "variant_native", "native_json_type", "native_real", "native-lake-",
}
SCOPED_RUST = {
    "novarocks/execution/src/exec/chunk/memory.rs": {"Native": "Accounted"},
    "novarocks/execution/src/exec/chunk/source_authority.rs": {"native": "accounting"},
    "novarocks/execution/src/exec/expr/filter_conjunction_frame_tests.rs": {"NATIVE": "NOVA_QUERY"},
    "tests/compile-to-execute/tests/it/filter_conjunction.rs": {"NATIVE": "NOVA_QUERY"},
    "novarocks/execution/src/runtime/exchange.rs": {"Native": "RemoteTask", "native": "remote_task"},
    "novarocks/attempt-protocol/src/core/turn.rs": {"Native": "Backend", "native": "backend_source"},
    "novarocks/attempt-protocol/src/core.rs": {"native": "backend_source"},
    "novarocks/attempt-protocol/src/start.rs": {"native": "backend_source"},
    "novarocks/failure-contract/src/lib.rs": {"NATIVE": "RPC"},
    "novarocks/frontend-application/src/control_runtime/actor.rs": {"Native": "Backend"},
    "novarocks/frontend-application/src/native_workload.rs": {"native": "rpc"},
    "novarocks/frontend-application/src/native_workload/installation.rs": {"native": "rpc"},
    "novarocks/frontend-application/src/control_runtime/logical/application.rs": {"native": "backend"},
    "novarocks/frontend-application/src/control_runtime/logical/failure/originals.rs": {
        "native": "backend",
    },
    "novarocks/frontend-application/src/control_runtime/logical/failure/supervisor.rs": {
        "native": "backend",
    },
    "novarocks/frontend-application/src/control_runtime/logical/install.rs": {"native": "backend"},
    "novarocks/frontend-application/src/control_runtime/logical/source.rs": {"native": "backend"},
    "novarocks/frontend-application/src/control_runtime/logical/tails.rs": {"native": "backend"},
    "novarocks/frontend-application/src/fixtures/scripts.rs": {"native": "backend"},
    "novarocks/frontend-application/src/query_execution/logical_execution_test_profile.rs": {
        "native": "backend",
    },
    "novarocks/frontend-application/src/native/apply_send_owner/shared.rs": {"Native": "Original"},
    "novarocks/frontend-application/src/native/apply_send_owner/shared/tests.rs": {"Native": "Original"},
    "novarocks/frontend-application/src/query/mv_action/step.rs": {"Native": "Distributed"},
    "novarocks/frontend-application/src/query_execution/native_execution_adapter.rs": {
        "Native": "Backend",
    },
    "novarocks/frontend-application/src/task_execution/host/adapter/tests.rs": {"native": "backend_source"},
    "novarocks/frontend-application/src/task_execution/host/geometry.rs": {"native": "backend_source"},
    "novarocks/frontend-application/src/task_execution/host/subscription/observation_tests/liveness.rs": {
        "native": "backend_source",
    },
    "novarocks/frontend-application/src/task_execution/host/transport/replacement_permission_tests.rs": {
        "native": "backend",
    },
    "novarocks/frontend-application/src/task_execution/host/transport/replacement_permission_tests/create.rs": {
        "native": "backend",
    },
    "novarocks/frontend-application/src/task_execution/host/subscription/failure.rs": {"Native": "Rpc"},
    "novarocks/native-adapter/src/backend_task_execution/execution_host.rs": {
        "from_native": "from_rpc_host",
    },
    "novarocks/native-adapter/src/backend_task_execution/compiled_package.rs": {"Native": "Compiled"},
    "novarocks/function-contract/src/json_path.rs": {"Native": "JsonValue"},
    "novarocks/functions/src/json_path.rs": {"Native": "JsonValue"},
    "novarocks/functions/src/json_path/tests.rs": {"native": "json_item"},
    "novarocks/query-application/src/coordination/executor/mod.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/executor/native.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/executor/relay.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/original_exit.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/original_exit/tests.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/runtime_registry.rs": {"native": "backend"},
    "novarocks/query-application/src/coordination/supervisor.rs": {"Native": "Backend", "native": "backend"},
    "novarocks/query-application/src/coordination/supervisor_role_bank_fixture.rs": {
        "native": "backend",
    },
}
MODULE_PATHS = {
    "novarocks-server/library/src/native_trust.rs": ("rpc_trust.rs", "rpc"),
    "novarocks/frontend-application/src/native": ("rpc", "rpc"),
    "novarocks/frontend-application/src/query/mv_action/native.rs": ("rpc.rs", "rpc"),
    "novarocks/logical-execution-protocol/src/core/native.rs": ("backend.rs", "backend"),
    "novarocks/query-application/src/api/native.rs": ("backend.rs", "backend"),
    "novarocks/query-application/src/coordination/executor/native.rs": ("backend.rs", "backend"),
    "novarocks/query-application/src/coordination/executor/native": ("backend", "backend"),
    "tests/system-test-runner/src/scenarios/native_trust.rs": ("rpc_trust.rs", "rpc"),
    "docs/guides/deployment/native-trust.md": ("internal-communication.md", "rpc"),
}
SCOPED_MODULES = {
    "novarocks/frontend-application/src/lib.rs": ("mod native", "mod rpc", "rpc"),
    "novarocks/frontend-application/src/query/mv_action.rs": ("mod native", "mod rpc", "rpc"),
    "novarocks/logical-execution-protocol/src/core.rs": ("mod native", "mod backend", "backend"),
    "novarocks/query-application/src/api/mod.rs": ("mod native", "mod backend", "backend"),
    "novarocks/query-application/src/coordination/executor/mod.rs": ("mod native", "mod backend", "backend"),
}

BACKEND_PATHS = (
    "novarocks/attempt-protocol/src/core/",
    "novarocks/frontend-application/src/control_runtime/",
    "novarocks/frontend-application/src/query_execution/native_execution_adapter",
    "novarocks/frontend-application/src/task_execution/host/",
    "novarocks/logical-execution-protocol/",
    "novarocks/query-application/src/api/native",
    "novarocks/query-application/src/api/statement_native",
    "novarocks/query-application/src/coordination/",
)
RPC_PATHS = (
    "novarocks-server/library/src/native_trust",
    "novarocks/frontend-application/src/native/",
    "novarocks/native-adapter/",
    "novarocks/native-trust/",
    "novarocks/proto-codec/",
    "novarocks/transport-io/",
    "novarocks/workload-control/",
    "tests/cluster-harness/",
    "tests/system-test-runner/src/scenarios/native_",
)
BACKEND_MARKERS = re.compile(
    r"(?:logical.?execution|attempt|native.?effect|native.?fact|native.?action|"
    r"native.?executor|observations?|native.?run|native.?activation|native.?preparation|"
    r"native.?active.?custody|native.?session|native.?receipt)",
    re.IGNORECASE,
)
RPC_MARKERS = re.compile(
    r"(?:^native.?rpc|rpc|grpc|lane|endpoint|channel|transport|trust|ingress|listener|"
    r"client|server|wire|proxy|membership|authenticated|tls|remote|sealing|dial|"
    r"native.?process.?identity|native.?process.?subject)",
    re.IGNORECASE,
)
ENGINE_MARKERS = re.compile(
    r"(?:json|variant|inlist|between|like|negate|bitmap|hll|type|render|cast|encoding|"
    r"bucket|partition|comparison|hierarchical|scalar.?order|exchange.?v[12]|"
    r"vector|storage|recipe|result.?support|hash)",
    re.IGNORECASE,
)


def run_git(*args):
    return subprocess.check_output(["git", *args])


def has_native(token):
    return bool(NATIVE.search(token) or EMBEDDED_NATIVE.search(token))


def shelf(path):
    if path.startswith(".github/") or path.startswith("tools/"):
        return "ci"
    if path.endswith(".proto"):
        return "idl"
    if path.endswith((".md", ".txt")) or path in {"AGENTS.md", "README.md"}:
        return "wording"
    return "identifier" if path.endswith(".rs") else "text"


def kind_for(token, paths, definitions):
    if token in IDL:
        return "idl"
    if token == "native-compatibility-test-fixture":
        return "cargo-feature"
    metric_sources = (
        "/backend_metrics.rs",
        "/metrics/native_transport.rs",
        "/server/frontend/src/metrics/mod.rs",
    )
    if re.match(r"novarocks_(?:frontend_|backend_)?native_", token) and any(
        path.endswith(metric_sources) for path in paths
    ):
        return "metric-sample" if token.endswith("_seconds_count") else "metric"
    if any(path.endswith("/observation_marker.rs") for path in paths):
        return "observation-marker"
    if "-" in token and any(path.startswith("tests/system-test-runner/") for path in paths):
        return "system-scenario"
    if definitions:
        return "rust-identifier"
    return shelf(min(paths, key=lambda path: (not path.endswith(".rs"), path)))


def rationale(token, category):
    if category == "exception":
        if token in {"native-adapter", "novarocks-native-adapter", "novarocks_native_adapter", "native_adapter"}:
            return "CPA-12 §2.2: Cargo package and Rust crate identity retained for CPA-10"
        if token == "native_trust" or "NATIVE_TRUST" in token:
            return "CPA-12 §2.2: configuration identity retained for CFG-3d"
        if token == "native_ingress":
            return "CPA-12 §2.2: CFG-owned runtime key, or stable saturation metric label"
        if token in {"native_query_contexts_active", "native_query_active_tasks"}:
            return "CPA-12 §4.5: existing query execution resource metric label value"
        if token in SQL_FIXTURE_IDENTITIES:
            return "CPA-12 P5A: original SQL statement, case, or fixture identity"
        if token in {"STATE_ENCODING_NATIVE_COLUMN_V1", "StateEncodingNativeColumnV1", "NativeColumnV1"}:
            return "CPA-12 §5: MV persistence descriptor is unchanged"
    return CATEGORY_REASONS[category]


def camel_parts(token):
    return re.findall(r"[A-Z]+(?=[A-Z][a-z]|$)|[A-Z]?[a-z]+(?:[0-9]+)?|[0-9]+", token)


def transform(token, replacement):
    if "_" in token or "-" in token or token.islower() or token.isupper():
        parts = re.split(r"([-_])", token)
        for index, part in enumerate(parts):
            if part.lower() == "native":
                if replacement:
                    parts[index] = replacement.upper() if part.isupper() else replacement
                elif index + 1 < len(parts):
                    del parts[index:index+2]
                elif index:
                    del parts[index-1:]
                else:
                    return token
                return "".join(parts)
        return token
    if replacement:
        return re.sub(r"Native(?=[A-Z0-9]|$)", replacement.title(), token, count=1)
    reduced = re.sub(r"Native(?=[A-Z0-9]|$)", "", token, count=1)
    return reduced or token


def retained(token, path):
    low = token.lower()
    if path.startswith(HISTORICAL) or re.match(r"ADR-\d+-", token):
        return "historical"
    if low.endswith("-freeze-v1"):
        return "historical"
    if token in SQL_FIXTURE_IDENTITIES and (
        path.endswith((".sql", ".result")) or path.startswith("tests/sql/correctness/")
    ):
        return "exception"
    if token in NAME_TOKENS_TO_KEEP:
        return "exception"
    if token in GENERIC or any(word in low for word in (
        "netty", "graalvm", "lake_native", "lake-native", "cloud_native", "cloud-native",
        "hdfs-native", "native-endian",
        "native_endian", "native_commit", "native-commit", "nativecommit", "conditional_install",
        "native_data_version", "nextest-native", "native-column-v1",
    )):
        return "generic"
    if low in {"novarocks-native-trust", "novarocks_native_trust"}:
        return "stage-one"
    if low == "native_trust":
        return "exception"
    if path.endswith((".toml", ".yml", ".yaml", ".env")) and (
        low in {"native_ingress", "native_transport", "native_tls"} or low.startswith("novarocks_native_")
    ):
        return "exception"
    # Never reinterpret third-party fixture technology or package names as the RPC protocol.
    if low in {"native-hadoop", "native-s3", "native-azure", "native-gcs", "native-local"}:
        return "generic"
    return None


def rename(token, path):
    category = retained(token, path)
    if category:
        return token, category
    if token in IDL:
        category = "compatibility" if "compatibility" in token.lower() else "engine"
        if token == "transport_frontend_native_additional_bytes":
            category = "rpc"
        return IDL[token], category
    if token in EXACT:
        return EXACT[token]
    low = token.lower()
    if low.startswith(("native_creation_", "native-creation-")):
        return re.sub("native", "task", token, count=1), "rpc"
    if low.startswith(("native_json_", "native-json-")) or low == "nativejson":
        sep = "_" if "_" in token else "-"
        return token.replace(f"native{sep}json", f"json{sep}value", 1), "engine"
    if low.startswith(("native_observation_", "selected_native_observation")):
        return token.replace("native_observation", "execution_observation", 1), "backend"
    if "compat" in low:
        return transform(token, ""), "compatibility"
    if low.startswith(("novarocks_native_", "novarocks_backend_native_", "novarocks_frontend_native_")) and low.endswith(
        ("_total", "_seconds", "_bytes", "_slots", "_streams", "_connections", "_positions", "_progress")
    ):
        return transform(token, "rpc"), "rpc"
    if RPC_MARKERS.search(token):
        replacement = "" if any(p.lower() == "rpc" for p in re.split("[-_]", token) + camel_parts(token)) else "rpc"
        return transform(token, replacement), "rpc"
    if ENGINE_MARKERS.search(token):
        return transform(token, ""), "engine"
    if BACKEND_MARKERS.search(token) or path.startswith(BACKEND_PATHS):
        replacement = "" if re.search(r"native[_-]?attempt", token, re.IGNORECASE) else "backend"
        if any(p.lower() == "backend" for p in re.split("[-_]", token) + camel_parts(token)):
            replacement = ""
        return transform(token, replacement), "backend"
    if path.startswith(RPC_PATHS) and not token.startswith("test_"):
        return transform(token, "rpc"), "rpc"
    return transform(token, ""), "deployment"

# Type-qualified variants may share a file with upstream Arrow's associated type.
QUALIFIED = {
    "ActionResult::Native": ("ActionResult::Backend", "backend"),
    "ActionTag::Native": ("ActionTag::Backend", "backend"),
    "LogicalEffectBody::Native": ("LogicalEffectBody::Backend", "backend"),
    "LogicalLane::Native": ("LogicalLane::Backend", "backend"),
    "E::Native": ("E::Backend", "backend"),
    "OriginalStartHeader::Native": ("OriginalStartHeader::Backend", "backend"),
    "LogicalRoleInput::Native": ("LogicalRoleInput::Backend", "backend"),
    "CompiledProgramOutput::Native": ("CompiledProgramOutput::Compiled", "engine"),
    "PreparedCompiledSource::Native": ("PreparedCompiledSource::Compiled", "engine"),
    "AttemptSourceCaptures::Native": ("AttemptSourceCaptures::Backend", "backend"),
    "AttemptSourceInputs::Native": ("AttemptSourceInputs::Backend", "backend"),
    "ChunkMemoryChargeOwner::Native": ("ChunkMemoryChargeOwner::Accounted", "engine"),
    "TransferredChunkBytesOwner::Native": ("TransferredChunkBytesOwner::Accounted", "engine"),
    "DisposalPhase::Native": ("DisposalPhase::Original", "rpc"),
    "SubscriptionError::Native": ("SubscriptionError::Rpc", "rpc"),
    "ExchangeSenderIdentity::Native": ("ExchangeSenderIdentity::RemoteTask", "rpc"),
    "ExchangeSenderIdentity::native": ("ExchangeSenderIdentity::remote_task", "rpc"),
    "JsonPathFormat::Native": ("JsonPathFormat::JsonValue", "engine"),
    "JsonPathInputFormat::Native": ("JsonPathInputFormat::JsonValue", "engine"),
    "JsonPathOutput::Native": ("JsonPathOutput::JsonValue", "engine"),
    "PathItem::Native": ("PathItem::JsonValue", "engine"),
    "PathScalar::Native": ("PathScalar::JsonValue", "engine"),
    "domain::NATIVE": ("domain::RPC", "rpc"),
    "novarocks.native-compatibility-id/v8": ("novarocks.compatibility-id/v8", "compatibility"),
    "resolved native compatibility material": ("resolved compatibility material", "compatibility"),
    "Local EXPLAIN cannot start Native work": ("Local EXPLAIN cannot start backend work", "backend"),
    "native SQL parser rejection": ("SQL parser rejection", "engine"),
    "backend.native_ingress": ("backend.rpc_ingress", "rpc"),
    "sources.native": ("sources.backend_source", "backend"),
    "captured.native": ("captured.rpc", "rpc"),
    "NATIVE:20": ("RPC:20", "rpc"),
    "ChunkMemoryCharge::native(": ("ChunkMemoryCharge::accounted(", "engine"),
    "TransferredChunkBytes::native(": ("TransferredChunkBytes::accounted(", "engine"),
    "CompiledTaskProgram::native(": ("CompiledTaskProgram::compiled(", "engine"),
}

# Keep the noun that makes each documented contract precise.
COMMON_WORDING = {
    "native compatibility": ("compatibility", "compatibility"),
    "native FE/BE": ("FE/BE", "deployment"),
    "native FE+3BE": ("FE+3BE", "deployment"),
    "native FE": ("FE", "deployment"),
    "native BE": ("BE", "deployment"),
    "native 1FE+3BE": ("1FE+3BE", "deployment"),
    "native System": ("System", "deployment"),
    "native SQL": ("SQL", "deployment"),
    "native gRPC": ("gRPC", "rpc"),
    "native RPC": ("RPC", "rpc"),
    "native trust": ("RPC trust", "rpc"),
    "native ingress": ("RPC ingress", "rpc"),
    "native transport": ("RPC transport", "rpc"),
    "native wire": ("RPC wire", "rpc"),
    "native listener": ("RPC listener", "rpc"),
    "native endpoint": ("RPC endpoint", "rpc"),
    "native channel": ("RPC channel", "rpc"),
    "native lane": ("RPC lane", "rpc"),
    "native codec": ("RPC codec", "rpc"),
    "native connection": ("RPC connection", "rpc"),
    "native TLS": ("RPC TLS", "rpc"),
    "native request body": ("RPC request body", "rpc"),
    "native RPC listener": ("RPC listener", "rpc"),
    "native {role_label} gRPC": ("{role_label} gRPC", "rpc"),
    "native protocol error": ("RPC protocol error", "rpc"),
    "native raw probe": ("RPC wire probe", "rpc"),
    "native DNS reference": ("DNS reference", "rpc"),
    "native decoded-message": ("RPC decoded-message", "rpc"),
    "native Data and Control": ("RPC data and control", "rpc"),
    "native direct target": ("direct RPC target", "rpc"),
    "native direct hold": ("direct RPC hold", "rpc"),
    "native data gRPC": ("data gRPC", "rpc"),
    "native advertised endpoint": ("advertised RPC endpoint", "rpc"),
    "native request refusal": ("RPC request refusal", "rpc"),
    "native Adapter": ("RPC adapter", "rpc"),
    "native adapter": ("RPC adapter", "rpc"),
    "native marker": ("observation marker", "backend"),
    "native runtime-filter": ("runtime filter", "engine"),
    "native RF": ("runtime filter", "engine"),
    "native observation": ("execution observation", "backend"),
    "native plan": ("compiled plan", "engine"),
    "Native 计划契约": ("计划契约", "engine"),
    "Native development defaults": ("Development defaults", "deployment"),
    "native tests, tools, and role binaries": ("tests, tools, and role binaries", "deployment"),
    "Native scenario additionally observes": ("The scenario additionally observes", "deployment"),
    "The native harness": ("The cluster harness", "deployment"),
    "native cluster harness": ("cluster harness", "deployment"),
    "native SQL runner": ("SQL runner", "deployment"),
    "Native Data gRPC listener": ("Data listener for internal communication", "rpc"),
    "Native Control listener": ("control listener for internal communication", "rpc"),
    "Native task ingress limits": ("Task RPC ingress limits", "rpc"),
    "Native coordinator-report gRPC listener": ("Coordinator-report listener for internal communication", "rpc"),
    "The FE Native listener": ("The FE internal-communication listener", "rpc"),
    "Native/Exchange activity": ("backend exchange activity", "rpc"),
    "Native/Source exit": ("backend or Source exit", "backend"),
    "Native/data": ("RPC data", "rpc"),
    "post-phase/native deadline": ("backend post-phase deadline", "backend"),
    "They grant no Native/32 or zero-standalone result.": ("Report those results as component evidence.", "deployment"),
    "native JSON value": ("JSON value", "engine"),
    "native JSON": ("JSON value", "engine"),
    "native Variant value": ("Variant value", "engine"),
    "native Variant": ("Variant value", "engine"),
    "native type construction": ("type construction", "engine"),
    "native type does": ("type does", "engine"),
    "native ScanRangeParams": ("ScanRangeParams", "engine"),
    "native keyed assert": ("keyed assert", "engine"),
    "native memory tracker": ("memory tracker", "engine"),
    "native profile range": ("execution profile range", "engine"),
    "native decode capacity": ("decode capacity", "engine"),
    "native first nomination": ("first backend nomination", "backend"),
    "native queue reservation": ("backend queue reservation", "backend"),
    "native nominated statement": ("nominated statement", "backend"),
    "native statement observation": ("statement execution observation", "backend"),
    "native installed resource": ("installed resource", "backend"),
    "native qualification binding": ("backend qualification binding", "backend"),
    "native roster": ("backend roster", "backend"),
    "native distributed ANALYZE": ("distributed ANALYZE", "deployment"),
    "native follow-up": ("follow-up", "deployment"),
}
for noun in (
    "attempt", "backend", "frontend", "worker", "fault", "hold", "original", "preparation",
    "execution", "query", "runtime", "Task", "task", "result", "terminal", "root", "Root",
    "submission", "template", "fragment", "cleanup", "query runtime", "caller", "action",
    "owner", "work", "reply", "receiver", "control", "input", "output", "exchange", "process",
    "acceptance", "tail", "activation", "admission", "boundary", "binding", "completion",
    "nomination", "authorization", "grant", "proof", "handle", "state", "dispatch", "aggregate",
    "split", "refusal", "replay", "release", "metadata", "failure", "writer", "query context",
    "replacement", "request", "response", "target", "session", "exit", "resource", "handoff",
    "send", "Apply", "Join", "ChangeEventExpand", "collect-on-write", "statistics",
):
    COMMON_WORDING.setdefault(f"native {noun}", (noun, "deployment"))
for phrase, (new, category) in list(COMMON_WORDING.items()):
    if phrase.startswith("native"):
        COMMON_WORDING[phrase.replace("native", "Native", 1)] = (new[0].upper() + new[1:], category)

COMPATIBILITY_GOLDEN = {
    "novarocks/version/src/lib.rs": (
        "75a4b247c42dbd484cb49d189891c03d0a844add97aa3d185ad2e4fe505dcf3b",
        "5569eaf2b453e352f289ef8c640f9d57b8751c0c1173c00d822af90df2257366",
    ),
}

SEALED_BARE_NATIVE = (
    "novarocks/logical-execution-protocol/src/core.rs",
    "novarocks/logical-execution-protocol/src/effect.rs",
    "novarocks/logical-execution-protocol/src/input.rs",
)

SOURCE_SUFFIXES = {
    ".rs", ".proto", ".py", ".sh", ".toml", ".yml", ".yaml", ".md", ".json",
    ".jsonl", ".txt", ".sql", ".result", ".xml", ".java", ".scala", ".lock",
}
def load_paths(paths_file, revision):
    if paths_file.suffix == ".json":
        moved = json.loads(paths_file.read_text())["paths"]
        original_paths = run_git("ls-tree", "-r", "-z", "--name-only", revision).split(b"\0")
        files = [path.decode() for path in original_paths if path]
        return {path: moved.get(path, path) for path in files}
    with paths_file.open(encoding="utf-8") as stream:
        header = next(stream).rstrip("\n").split("\t")
        if header != ["source", "destination"]:
            raise ValueError("Expected a source/destination path ledger")
        return dict(line.rstrip("\n").split("\t", 1) for line in stream)


def branch_lines(revision):
    proc = subprocess.run(
        ["git", "grep", "-n", "-I", "-i", "-e", "native", revision, "--", ".", ":(exclude)vendor"],
        stdout=subprocess.PIPE, check=True, text=True,
    )
    for line in proc.stdout.split("\n"):
        if line:
            _, path, number, text = line.split(":", 3)
            yield path, int(number), text.rstrip("\r")


def content_rows(revision, paths):
    uses = defaultdict(lambda: defaultdict(set))
    definitions = defaultdict(set)
    compounds = defaultdict(set)
    prose = defaultdict(set)
    for old_path, number, line in branch_lines(revision):
        if old_path not in paths:
            raise ValueError(f"Missing path projection for {old_path}")
        path = paths[old_path]
        if old_path.startswith(HISTORICAL):
            continue
        if PurePosixPath(old_path).suffix in PRESERVED_FIXTURE_SUFFIXES:
            continue
        if old_path in GENERIC_TOOL_FILES or old_path.startswith(GENERIC_TOOL_PREFIXES):
            continue
        if (PurePosixPath(old_path).suffix not in SOURCE_SUFFIXES and not old_path.endswith(".toml.example")
                and old_path not in {
            "AGENTS.md", "LICENSE", "NOTICE", "Makefile", ".gitignore",
        }):
            continue
        for old in QUALIFIED:
            if old in line:
                if old == "sources.native" and old_path.endswith("/native_workload/installation.rs"):
                    continue
                compounds[old].add(path)
        if not old_path.endswith((".sql", ".result")):
            for old in COMMON_WORDING:
                if re.search(r"(?<![A-Za-z0-9_])" + re.escape(old) + r"(?![A-Za-z0-9_])", line):
                    compounds[old].add(path)
        for m in TOKEN.finditer(line):
            token = m.group()
            if not has_native(token):
                continue
            before = line[m.start() - 1:m.start()] if m.start() else ""
            after = line[m.end():m.end() + 1]
            if token in PRESERVED_STRING_KEYS and before in {"'", '"'} and after == before:
                continue
            if token == "native_observation_attempts" and before in {"@", "'", '"'}:
                continue
            if token == "native-compatibility-id" and "novarocks.native-compatibility-id/v8" in line:
                # The full domain separator owns this occurrence.
                continue
            if token in {"native", "Native", "NATIVE", "Natively", "natively", "natives"}:
                # Bare words in declarations are handled separately from prose. Upstream
                # associated types and these several unrelated variants cannot be replaced globally.
                if bare_destination(token, old_path) is not None or (
                    token == "Native" and old_path in SEALED_BARE_NATIVE
                    and (re.match(r"\s*Native\b", line) or "Self::Native" in line)
                ):
                    uses[token][old_path].add(path)
                else:
                    prose[path].add(number)
                continue
            uses[token][old_path].add(path)
            if old_path.endswith(".rs") and DEFINITION.search(line[:m.start()]):
                definitions[token].add((path, number))
    return uses, definitions, compounds, prose


def bare_destination(token, original):
    override = SCOPED_RUST.get(original, {}).get(token)
    if override is not None:
        return override
    if token == "native" and original.startswith(
            "novarocks/query-application/src/coordination/executor/native/"):
        return "backend"
    if token == "native" and original.startswith("novarocks/attempt-protocol/src/core/tests/"):
        return "backend_source"
    return None


def classify_bare(token, original):
    new = bare_destination(token, original)
    if new is not None:
        if new in {"Rpc", "RPC", "rpc", "RemoteTask", "remote_task", "Original"}:
            category = "rpc"
        elif new in {"Backend", "backend", "backend_source"}:
            category = "backend"
        else:
            category = "engine"
        return new, category
    if token == "Native" and original in SEALED_BARE_NATIVE:
        return "Backend", "backend"
    raise ValueError(f"Unclassified bare word {token!r} in {original}")


# These bare Rust bindings have different owners. Keep literal field names, log
# text and comments out of the identifier rewrite.
RUST_BINDINGS = {
    ("rpc_controls", "rpc"): (
        "novarocks/frontend-application/src/application.rs",
        "novarocks/frontend-application/src/test_session.rs",
        "novarocks/native-adapter/src/backend_application.rs",
        "novarocks/native-adapter/src/backend_test_session.rs",
    ),
    ("rpc_ingress", "rpc"): (
        "novarocks/native-adapter/src/backend_application/worker_node_config.rs",
    ),
    ("rpc_host", "rpc"): (
        "novarocks/native-adapter/src/backend_task_execution/execution_host.rs",
    ),
    ("connector", "rpc"): (
        "novarocks/native-adapter/src/native_lane_outgoing_exit_tests.rs",
    ),
    ("accepted_rpc", "rpc"): (
        "novarocks/frontend-application/src/native/apply_send_owner.rs",
        "novarocks/frontend-application/src/native/apply_send_owner/canonical_reply.rs",
        "novarocks/frontend-application/src/native/apply_send_owner/shared.rs",
    ),
    ("apply_retirement", "rpc"): (
        "novarocks/frontend-application/src/task_execution/host/custody/transport_retirement.rs",
    ),
    ("apply_layouts", "rpc"): (
        "novarocks/frontend-application/src/task_execution/host/transport/send_source.rs",
        "novarocks/frontend-application/src/native/apply_send_owner/shared/tests.rs",
    ),
    ("actor_transport", "rpc"): (
        "novarocks/frontend-application/src/task_execution/host/transport/effect_source.rs",
    ),
    ("source_layout", "rpc"): (
        "novarocks/frontend-application/src/task_execution/host/transport/quote.rs",
    ),
    ("transport_registration", "rpc"): (
        "novarocks/frontend-application/src/task_execution/host/custody.rs",
        "novarocks/frontend-application/src/task_execution/host/custody/actor_result.rs",
    ),
    ("data_runtime", "rpc"): (
        "novarocks/frontend-application/src/native/data_runtime.rs",
        "novarocks/frontend-application/src/task_execution/host/publication/tests/current_covered_recovery.rs",
        "novarocks/frontend-application/src/task_execution/host/publication/tests/current_covered_recovery/terminal.rs",
    ),
    ("read_stage", "backend"): (
        "novarocks/frontend-application/src/query/explain_action.rs",
        "novarocks/frontend-application/src/query/read_action.rs",
        "novarocks/frontend-application/src/query/read_action/error_residual_tests.rs",
    ),
    ("distributed_phase", "backend"): (
        "novarocks/frontend-application/src/query/mv_action/step.rs",
        "novarocks/frontend-application/src/query/mv_action/step/aggregate.rs",
    ),
    ("verification", "backend"): (
        "novarocks/frontend-application/src/query/mv_action/step/aggregate_prefix.rs",
    ),
    ("backend_fence", "backend"): (
        "novarocks/workload-control/src/joint_admission/ledger.rs",
    ),
    ("backend_action", "backend"): (
        "novarocks/logical-execution-protocol/tests/it/phase/terminal.rs",
    ),
    ("backend_failure", "backend"): (
        "novarocks/frontend-application/src/task_execution/host/strict_tail_tests.rs",
    ),
    ("drained_leases", "backend"): (
        "novarocks/frontend-application/src/query_execution/lifecycle_plan.rs",
    ),
    ("compiled_fragments", "engine"): (
        "novarocks/frontend-application/src/query_execution/physical_encoding.rs",
        "novarocks/frontend-application/src/query_execution/dml/mutation_flow/tests/merge_router_completion.rs",
        "novarocks/frontend-application/src/query_execution/artifact/task_manifest_binding.rs",
        "novarocks/frontend-application/src/query_execution/artifact/task_manifest_binding_router_freeze_tests.rs",
    ),
    ("compiled", "engine"): (
        "novarocks/native-adapter/src/backend_task_execution/compiled_metadata_host_tests.rs",
    ),
    ("use_compiled_hosts", "engine"): (
        "novarocks/native-adapter/src/backend_task_execution/compiled_package.rs",
    ),
    ("compiled_fragment_ids", "engine"): (
        "novarocks/frontend-application/src/query_execution/assembly.rs",
    ),
    ("distributed_template", "engine"): (
        "novarocks/frontend-application/src/query_execution/artifact.rs",
    ),
    ("json_value_bytes", "engine"): (
        "novarocks/functions/src/json_path/output.rs",
        "novarocks/functions/tests/it/comparison.rs",
        "novarocks/result-render/tests/encoder.rs",
    ),
    ("request_context", "engine"): (
        "novarocks/frontend-application/src/query_execution/logical_execution.rs",
    ),
    ("query_options", "engine"): (
        "novarocks/execution/src/runtime/query_options.rs",
    ),
    ("installed", "engine"): (
        "novarocks/connector/iceberg/src/commit/write_stack/tests.rs",
    ),
    ("accounted", "engine"): (
        "novarocks/execution/src/exec/chunk/source_authority_tests.rs",
    ),
    ("logical", "engine"): (
        "novarocks/plan-codec/src/physical_call_requests_v2/json_path.rs",
    ),
    ("render_type", "engine"): (
        "novarocks/result-render/src/trino_json_tests.rs",
        "novarocks/result-render/tests/allocation_bounds.rs",
    ),
    ("converted_bits", "engine"): (
        "novarocks/expression/src/evaluator/tests/cast/float_identity.rs",
        "novarocks/expression/tests/it/cast/float_identity.rs",
    ),
    ("catalogue", "engine"): (
        "novarocks/functions/src/builtin/catalogue.rs",
    ),
    ("fixed_width_values", "engine"): (
        "novarocks/functions/src/scalar_output_resources.rs",
    ),
    ("value_layout", "engine"): (
        "novarocks/functions/src/scalar_resources.rs",
    ),
    ("binding", "engine"): (
        "novarocks/sql/src/analyzer/json_path/tests.rs",
    ),
    ("current_type", "engine"): (
        "novarocks/types/tests/m07_nested_domain_merge.rs",
    ),
}
DATA_RUNTIME_TESTS = "novarocks/frontend-application/src/task_execution/host/subscription/observation_tests/"


def classify_token(token, originals, definition_paths, paths):
    if token in {"native", "Native", "NATIVE"}:
        return {old_path: classify_bare(token, old_path) for old_path in originals}
    if token == "native_ingress":
        categories = {}
        for old_path in originals:
            if old_path.startswith("novarocks/native-adapter/") and not old_path.endswith("/backend_metrics.rs"):
                categories[old_path] = ("rpc_ingress", "rpc")
            elif old_path.startswith("novarocks/frontend-application/") or old_path.endswith(
                ("/scenarios/mod.rs", "/scenarios/declarations.rs")
            ):
                categories[old_path] = ("rpc_ingress", "rpc")
            else:
                categories[old_path] = (token, "exception")
        return categories
    if token == "from_native":
        return {
            old_path: (SCOPED_RUST[old_path][token], "rpc") if token in SCOPED_RUST.get(old_path, {})
            else (token, "generic")
            for old_path in originals
        }
    if token == "NativeChannelKey":
        return {old_path: ("RpcChannelKey", "rpc") for old_path in originals}
    canonical = [old_path for old_path in originals if paths[old_path] in definition_paths]
    if not canonical:
        canonical = list(originals)
    candidates = Counter(rename(token, old_path) for old_path in canonical)
    choice = sorted(
        candidates, key=lambda candidate: (
            candidates[candidate], candidate[1] in {"rpc", "backend", "compatibility", "engine"},
            candidate[0] != token, candidate,
        ),
    )[-1]
    groups = {}
    for old_path in originals:
        retained_category = retained(token, old_path)
        if token == "native_trust" and old_path.endswith(
            ("/scenarios/declarations.rs", "/scenarios/native_trust.rs")
        ):
            groups[old_path] = ("rpc_trust", "rpc")
        elif retained_category:
            groups[old_path] = (token, retained_category)
        elif token.endswith("Native") and old_path.startswith("novarocks/state-store/"):
            groups[old_path] = (token, "generic")
        else:
            groups[old_path] = choice
    return groups


def path_components(original, stage_one, decisions):
    if original.startswith(HISTORICAL) or stage_one == "CLAUDE.md":
        return stage_one, ()
    original_parts = PurePosixPath(original).parts
    result = list(PurePosixPath(stage_one).parts)
    i = len(original_parts) - 1
    j = len(result) - 1
    categories = set()
    while i >= 0 and j >= 0 and original_parts[i] == result[j]:
        prefix = "/".join(original_parts[:i+1])
        component = original_parts[i]
        if prefix in MODULE_PATHS:
            result[j], category = MODULE_PATHS[prefix]
            categories.add(category)
        elif not (i == 1 and result[0] == "novarocks" and component == "native-adapter"):
            stem, dot, suffix = component.partition(".")
            # Remaining file-stem names have the same spelling as their module identifier.
            if has_native(stem):
                if stem in decisions:
                    destination = decisions[stem]
                    if destination[0] != stem:
                        result[j] = destination[0] + dot + suffix
                        categories.add(destination[1])
                else:
                    destination = rename(stem, original)
                    if destination[0] != stem:
                        result[j] = destination[0] + dot + suffix
                        categories.add(destination[1])
        i -= 1
        j -= 1
    return "/".join(result), sorted(categories)


def ledger(revision, paths):
    uses, definitions, compounds, prose = content_rows(revision, paths)
    renames = []
    keep = []
    decisions = {}
    for token, originals in sorted(uses.items()):
        defs = sorted(definitions[token])
        token_groups = classify_token(token, originals, {path for path, _ in defs}, paths)
        by_choice = defaultdict(set)
        for old_path, choice in token_groups.items():
            by_choice[choice].update(originals[old_path])
        if len(by_choice) == 1:
            decisions[token] = next(iter(by_choice))
        for (destination, category), group in sorted(by_choice.items()):
            item = {
                "kind": kind_for(token, group, defs),
                "old": token,
                "category": category,
                "reason": rationale(token, category),
            }
            if defs:
                item["definitions"] = [
                    {"path": path, "line": line} for path, line in defs if path in group
                ]
            if destination == token:
                item["paths"] = sorted(group)
                keep.append(item)
                continue
            item["new"] = destination
            if len(by_choice) > 1 or token in {"native", "Native", "NATIVE", "from_native"}:
                item["paths"] = sorted(group)
            renames.append(item)

    for old, group in sorted(compounds.items()):
        new, category = (QUALIFIED | COMMON_WORDING)[old]
        renames.append({
            "kind": "wording" if old in COMMON_WORDING else "qualified-name",
            "old": old,
            "new": new,
            "match": "literal",
            "category": category,
            "reason": CATEGORY_REASONS[category],
            "paths": sorted(group),
        })

    for (new, category), originals in RUST_BINDINGS.items():
        group = sorted(paths[path] for path in originals if path in paths)
        if new == "data_runtime":
            group.extend(sorted(
                paths[path] for path in paths if path.startswith(DATA_RUNTIME_TESTS)
                and PurePosixPath(path).stem in {
                    "native_all_frames", "native_blackhole", "native_cursors",
                    "native_failures", "native_pressure", "native_receive",
                    "native_unread", "native_rpc_retirement", "native_wire_validation",
                }
            ))
        renames.append({
            "kind": "rust-identifier",
            "old": "native",
            "new": new,
            "match": "rust-code",
            "category": category,
            "reason": CATEGORY_REASONS[category],
            "paths": group,
        })

    for path, (old, new) in sorted(COMPATIBILITY_GOLDEN.items()):
        if path in paths:
            renames.append({
                "kind": "compatibility-golden",
                "old": old,
                "new": new,
                "match": "literal",
                "category": "compatibility",
                "reason": "CPA-12 §4.5: same frozen material, changed domain separator",
                "paths": [paths[path]],
            })

    def add_qualified(old, new, category, group):
        renames.append({
            "kind": "qualified-name",
            "old": old,
            "new": new,
            "match": "literal",
            "category": category,
            "reason": CATEGORY_REASONS[category],
            "paths": sorted(group),
        })

    for path, (old, new, category) in SCOPED_MODULES.items():
        if path in paths:
            add_qualified(old, new, category, [paths[path]])
    for path, old, new in (
        ("novarocks/execution/src/exec/chunk/memory.rs", "fn native(", "fn accounted("),
        ("novarocks/execution/src/exec/chunk/memory.rs", "Self::native(", "Self::accounted("),
        ("novarocks/native-adapter/src/backend_task_execution/compiled_package.rs", "fn native(", "fn compiled("),
    ):
        add_qualified(old, new, "engine", [paths[path]])
    retirement = paths["novarocks/frontend-application/src/task_execution/host/custody/transport_retirement.rs"]
    for old in ("self.original.native", ".original\n            .native"):
        add_qualified(old, old.replace("native", "transport_registration"), "rpc", [retirement])
    manifest_binding = "novarocks/frontend-application/src/query_execution/artifact/task_manifest_binding"
    add_qualified("template.native.fork_for_attempt", "template.distributed_template.fork_for_attempt",
                  "engine", [paths[manifest_binding + suffix] for suffix in (".rs", "_router_freeze_tests.rs")])
    adapter = paths["novarocks/frontend-application/src/task_execution/host/adapter.rs"]
    for old, new, category in (
        ("executor: native,", "executor: actor_transport,", "rpc"),
        ("native.0.clone()", "actor_transport.0.clone()", "rpc"),
        ("native,\n                    other: executor.clone(),",
         "actor_transport,\n                    other: executor.clone(),", "rpc"),
        ("let native = runtime_source(start.sources.native);",
         "let backend_source = runtime_source(start.sources.backend_source);", "backend"),
        ("failure_work,\n                native,", "failure_work,\n                backend_source,", "backend"),
        ("native_source: native,", "backend_source,", "backend"),
    ):
        add_qualified(old, new, category, [adapter])
    apply_tests = "novarocks/frontend-application/src/native/apply_send_owner/shared/tests"
    add_qualified("native: transport::ActorTransportExecutor", "actor_transport: transport::ActorTransportExecutor",
                  "rpc", [paths[apply_tests + suffix] for suffix in (".rs", "/ordinary_mass.rs")])
    for path, old, new in (
        ("novarocks/memory/tests/README.md", "check/test and the native\n1FE+3BE",
         "check/test and the\n1FE+3BE"),
        ("novarocks/connector/iceberg/src/parquet_metrics/tests/fixtures/README.md",
         "as the native\nIceberg compatibility suite", "as the\nNovaRocks Iceberg compatibility suite"),
    ):
        add_qualified(old, new, "deployment", [paths[path]])
    add_qualified("native-compatibility", "compatibility", "compatibility",
                  [paths[path] for path in COMPATIBILITY_SELECTOR_FILES if path in paths])
    add_qualified(
        '"novarocks/scalar/functions/src/native_*.rs",',
        '"novarocks/scalar/functions/src/inlist.rs",\n'
        '    "novarocks/scalar/functions/src/inlist/**",\n'
        '    "novarocks/scalar/functions/src/like.rs",\n'
        '    "novarocks/scalar/functions/src/like_tests.rs",',
        "engine",
        ["tests/sql/correctness/function/suite.toml"],
    )
    add_qualified(
        '"novarocks/scalar/functions/src/native_inlist*.rs",',
        '"novarocks/scalar/functions/src/inlist.rs",\n'
        '    "novarocks/scalar/functions/src/inlist/**",',
        "engine",
        ["tests/sql/correctness/subquery/suite.toml"],
    )
    add_qualified(
        "AttemptId as NativeAttemptId, BackendProcessId, QueryExecutionId as NativeQueryExecutionId,\n"
        "        QueryId as NativeQueryId, StageId, TaskId,",
        "BackendProcessId, StageId, TaskId,",
        "engine",
        [paths["novarocks/frontend-application/src/query_execution/profile.rs"]],
    )
    add_qualified(
        "QueryId as NativeQueryId,",
        "QueryId,",
        "engine",
        [paths["novarocks/worker/src/result_buffer.rs"]],
    )

    ingress_scenario = "tests/system-test-runner/src/scenarios/native_ingress.rs"
    if ingress_scenario in paths:
        add_qualified(
            'for_module(\n            "native_ingress"',
            'for_module(\n            "rpc_ingress"',
            "rpc",
            [paths[ingress_scenario]],
        )

    module_literals = defaultdict(set)
    sql_algorithm_directives = defaultdict(set)
    for old_path, _, line in branch_lines(revision):
        if old_path.startswith(HISTORICAL):
            continue
        path = paths[old_path]
        if old_path.endswith(".sql") and SQL_PARTITION_ALGORITHM_DIRECTIVE.fullmatch(line):
            sql_algorithm_directives[line].add(path)
        if old_path.startswith("novarocks/frontend-application/") and re.search(
            r"(?<![A-Za-z0-9_])native::", line
        ):
            module_literals["native::", "rpc::", "rpc"].add(path)
        if old_path.startswith("novarocks/query-application/") and re.search(
            r"(?<![A-Za-z0-9_])native::", line
        ):
            module_literals["native::", "backend::", "backend"].add(path)
        for old, new, category in (
            ("super::native::", "super::rpc::", "rpc"),
            ("in crate::native)", "in crate::rpc)", "rpc"),
            ("native::MvPhase", "rpc::MvPhase", "rpc"),
            ("use native::", "use backend::", "backend"),
            ("executor::native::", "executor::backend::", "backend"),
            ("native_trust::", "rpc_trust::", "rpc"),
            ("mod native_trust", "mod rpc_trust", "rpc"),
            ("Format::Native", "Format::JsonValue", "engine"),
            ("native_ingress: runtime_config.native_ingress", "rpc_ingress: runtime_config.native_ingress", "rpc"),
            ("native-trust.md", "internal-communication.md", "rpc"),
        ):
            if old in line and (
                old.startswith(("native_trust", "mod native_trust"))
                and old_path.startswith(("novarocks-server/", "tests/system-test-runner/"))
                and "novarocks_native_trust::" not in line
                or old.startswith("super::") and "/query/mv_action" in old_path
                or old == "in crate::native)" and old_path.startswith("novarocks/frontend-application/")
                or old == "native::MvPhase" and "/query/mv_action" in old_path
                or old.startswith(("use native::", "executor::")) and (
                    old_path.startswith("novarocks/query-application/") or "executor::native::" in line
                )
                or old == "Format::Native" and "/physical_call_requests_v2/json_path.rs" in old_path
                or old == "native_ingress: runtime_config.native_ingress" and
                    old_path == "novarocks-server/library/src/composition.rs"
                or old == "native-trust.md"
            ):
                module_literals[old, new, category].add(path)
    for (old, new, category), group in sorted(module_literals.items()):
        add_qualified(old, new, category, group)

    for old, group in sorted(sql_algorithm_directives.items()):
        renames.append({
            "kind": "sql-result-directive",
            "old": old,
            "new": old.replace("novarocks.native-", "novarocks.", 1),
            "match": "sql-result-directive",
            "category": "engine",
            "reason": "CPA-12 §2.3: preserve the exact EXPLAIN partition algorithm assertion",
            "paths": sorted(group),
        })

    moves = []
    taken = {}
    for original, stage_one in sorted(paths.items()):
        destination, categories = path_components(original, stage_one, decisions)
        if destination in taken:
            raise ValueError(f"Path collision: {taken[destination]} and {stage_one} -> {destination}")
        taken[destination] = stage_one
        if destination != stage_one:
            category = categories[-1]
            moves.append({
                "kind": "path",
                "old": stage_one,
                "new": destination,
                "category": category,
                "reason": CATEGORY_REASONS[category],
            })

    for path in taken:
        for parent in PurePosixPath(path).parents:
            if str(parent) in taken:
                raise ValueError(f"File/directory collision: {path} and {parent}")

    wording = [
        {"kind": "wording", "path": path, "lines": sorted(lines)}
        for path, lines in sorted(prose.items())
    ]
    return {
        "schema": 1,
        "source_revision": revision,
        "renames": renames,
        "paths": moves,
        "retained": keep,
        "preserved_string_keys": PRESERVED_STRING_KEYS,
        "preserved_fixture_suffixes": PRESERVED_FIXTURE_SUFFIXES,
        "generic_tool_prefixes": list(GENERIC_TOOL_PREFIXES),
        "generic_tool_files": sorted(paths[path] for path in GENERIC_TOOL_FILES if path in paths),
        "wording": wording,
        "historical_prefixes": list(HISTORICAL),
        "descriptor_json_names": {
            "nativeType": "renderType",
            "nativeCompatibilityId": "compatibilityId",
            "transportFrontendNativeAdditionalBytes": "transportFrontendRpcAdditionalBytes",
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--stage-one-paths", type=Path, required=True,
                        help="Package migration JSON report or a complete source/destination TSV ledger.")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    revision = run_git("rev-parse", "--verify", f"{args.revision}^{{commit}}").decode().strip()
    mapping = ledger(revision, load_paths(args.stage_one_paths, revision))
    args.output.write_text(json.dumps(mapping, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    counts = Counter(row["category"] for row in mapping["renames"])
    print(f"Renames: {len(mapping['renames'])}; paths: {len(mapping['paths'])}; "
          f"retained: {len(mapping['retained'])}; files for wording review: {len(mapping['wording'])}")
    print(", ".join(f"{key}={value}" for key, value in sorted(counts.items())))


if __name__ == "__main__":
    main()
