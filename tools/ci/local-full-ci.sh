#!/usr/bin/env bash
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

set -o pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/lib/logging.sh"
source "$SCRIPT_DIR/lib/command.sh"
source "$SCRIPT_DIR/lib/build_capabilities.sh"
source "$SCRIPT_DIR/lib/sql_suites.sh"
source "$SCRIPT_DIR/lib/server.sh"
source "$SCRIPT_DIR/lib/system_scenarios.sh"

DISPOSITIONS_FILE="$SCRIPT_DIR/baselines/dispositions.json"
RUN_MODE="stable"
CI_TIER="full"
CI_FROM_RUN_DIR=""
CARGO_ONLY="false"
CI_COLLECT_ALL="false"
CI_COLLECTION_REACHED_END="false"
CI_RUN_REACHED_END="false"
CI_COLLECTION_RESULT=0
CARGO_ONLY_CONFLICT="false"
ALL_DISCOVERED_REQUESTED="false"
RESET_EXCLUSIVE_FIXTURE="false"
SQL_CONFIG_EXPLICIT=false
SQL_CONFIG_PATH=""
SKIP_CARGO_TEST="false"
SKIP_SYSTEM_SCENARIOS="false"
SYSTEM_SCENARIO_ROLE_TEMPLATE_DIR="$SCRIPT_DIR/fixtures/system-scenarios-base"
SYSTEM_SCENARIO_CLUSTER_SIZE="${NOVA_CI_SYSTEM_CLUSTER_SIZE:-3}"
SYSTEM_SCENARIO_TIMEOUT_SECS="${NOVA_CI_SYSTEM_TIMEOUT_SECS:-900}"
REQUESTED_SUITES=()
NOVA_CI_CARGO_PROFILE="${NOVA_CI_CARGO_PROFILE:-dev}"
SQL_CLUSTER_MODE="${SQL_CLUSTER_MODE:-cross-process}"
SQL_CLUSTER_LAUNCH_PROFILE=""
if [ -n "${SQL_CLUSTER_SIZE:-}" ]; then
  SQL_CLUSTER_SIZE_EXPLICIT="true"
else
  SQL_CLUSTER_SIZE_EXPLICIT="false"
  case "$SQL_CLUSTER_MODE" in
    all-in-one)
      SQL_CLUSTER_SIZE="1"
      ;;
    *)
      SQL_CLUSTER_SIZE="3"
      ;;
  esac
fi
# Design: ADR-0368 (docs/adr/ADR-0368-separate-pr-checks-and-manual-regression.md)
CI_SCOPE=default
CI_SCOPE_EXPLICIT=false

ci_list_stages() {
  cat <<'STAGES'
{
  "schema": 1,
  "stages": [
    {"name": "Linux environment tests", "tier": "admission", "domain": ["tools/dev/**"]},
    {"name": "Aliyun CI platform tests", "tier": "admission", "domain": ["tools/ci/aliyun_ci/**", ".github/workflows/aliyun-ci*.yml"]},
    {"name": "CI build inputs", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "locked Cargo metadata", "tier": "admission", "domain": ["**"]},
    {"name": "Cargo dependency policy", "tier": "admission", "domain": ["**"]},
    {"name": "unused dependencies", "tier": "admission", "domain": ["**"]},
    {"name": "unused dependencies tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "system scenario stage tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "Rust executor regression tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "documented fixture configuration", "tier": "admission", "domain": ["docker/iceberg-rest/**", "tools/ci/**"]},
    {"name": "shared benchmark fixture lifecycle", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "shared benchmark fixture contract", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "cargo fmt", "tier": "admission", "domain": ["**"]},
    {"name": "cargo clippy", "tier": "admission", "domain": ["**"]},
    {"name": "joint tests and binaries preparation", "tier": "admission", "domain": ["tools/ci/**", "tests/compile-to-execute/**"]},
    {"name": "main binary build information", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "SQL error manifest freshness", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "functional default scenario selection", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "workspace nextest and doctests", "tier": "admission", "domain": ["**"]},
    {"name": "identity snapshot tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "invocation record tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "verification composition tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "local CI classification tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "disabled SQL suite tests", "tier": "admission", "domain": ["tools/ci/**"]},
    {"name": "control-runtime:loom", "mode": "loom", "tier": "full", "domain": ["novarocks/control-runtime/**", "novarocks/control-runtime-core/**", "tools/ci/control-runtime-model-checks.sh"], "env_inputs": [{"name": "RUSTFLAGS", "kind": "value"}, {"name": "CARGO_ENCODED_RUSTFLAGS", "kind": "value"}, {"name": "CARGO_BUILD_JOBS", "kind": "value"}, {"name": "RUSTUP_TOOLCHAIN", "kind": "value"}, {"name": "RUSTC", "kind": "value"}, {"name": "RUSTC_WRAPPER", "kind": "value"}, {"name": "RUSTC_WORKSPACE_WRAPPER", "kind": "value"}, {"name": "CARGO_BUILD_TARGET", "kind": "value"}, {"name": "LOOM_MAX_BRANCHES", "kind": "value"}, {"name": "LOOM_MAX_PERMUTATIONS", "kind": "value"}, {"name": "LOOM_MAX_DURATION", "kind": "value"}, {"name": "LOOM_MAX_PREEMPTIONS", "kind": "value"}, {"name": "LOOM_CHECKPOINT_FILE", "kind": "value"}, {"name": "LOOM_CHECKPOINT_INTERVAL", "kind": "value"}, {"name": "LOOM_LOCATION", "kind": "value"}, {"name": "LOOM_LOG", "kind": "value"}]},
    {"name": "resource-api:loom", "mode": "loom", "tier": "full", "domain": ["novarocks/resource/api/**", "tools/ci/resource-api-model-checks.sh"], "env_inputs": [{"name": "RUSTFLAGS", "kind": "value"}, {"name": "CARGO_ENCODED_RUSTFLAGS", "kind": "value"}, {"name": "CARGO_BUILD_JOBS", "kind": "value"}, {"name": "RUSTUP_TOOLCHAIN", "kind": "value"}, {"name": "RUSTC", "kind": "value"}, {"name": "RUSTC_WRAPPER", "kind": "value"}, {"name": "RUSTC_WORKSPACE_WRAPPER", "kind": "value"}, {"name": "CARGO_BUILD_TARGET", "kind": "value"}, {"name": "LOOM_MAX_BRANCHES", "kind": "value"}, {"name": "LOOM_MAX_PERMUTATIONS", "kind": "value"}, {"name": "LOOM_MAX_DURATION", "kind": "value"}, {"name": "LOOM_MAX_PREEMPTIONS", "kind": "value"}, {"name": "LOOM_CHECKPOINT_FILE", "kind": "value"}, {"name": "LOOM_CHECKPOINT_INTERVAL", "kind": "value"}, {"name": "LOOM_LOCATION", "kind": "value"}, {"name": "LOOM_LOG", "kind": "value"}]},
    {"name": "memory-model:loom", "mode": "loom", "tier": "full", "domain": ["novarocks/resource/memory/**", "tools/ci/memory-model-checks.sh"]},
    {"name": "memory-model:miri", "mode": "miri", "tier": "full", "domain": ["novarocks/resource/memory/**", "tools/ci/memory-model-checks.sh"]}
  ]
}
STAGES
}

usage() {
  cat <<'EOF'
Usage: tools/ci/local-full-ci.sh [options]

Runs NovaRocks local full CI with local logs under logs/ci-full/<timestamp>/.
SQL uses the native runner's default worker pool and per-case conditions.
Explicit suite requests and --all-discovered include explicitly eligible SQL cases.
Rust tests use native nextest's four slots and configured resource groups;
Cargo doctests run as a separate execution domain.
Cargo check/clippy/build/test/run stages use NOVA_CI_CARGO_PROFILE, defaulting to dev.
Clippy denies warnings. Regression topology is 1FE+3BE, cross-process.
Partial diagnostics cannot be combined with --scope or --collect-all.

Options:
  --scope default|full  Run regular regression (default) or include explicit SQL, Loom and Miri.
  --sql-config PATH     With --scope full, consume prepared inputs and authorize
                        this run's selected HMS receipt. No provisioning.
                        Full exits nonzero until explicit System coverage is connected.
  --cargo-only          Run engineering checks, regular Workspace and declarations only.
  --collect-all         Continue after ordinary blocking failures with confirmed cleanup.
  --all-discovered      Run every correctness suite through typed runner discovery.
  --suite <name>        Run only the named SQL suite. May be repeated.
  --tier <name>         Stable tier: smoke, targeted, or full. Default: full.
  --from <run-dir>      Write a SQL-only report under logs/ci-reclassify/ without rerun.
  --skip-cargo-test     Skip the Rust test stages. Only for runner debugging.
  --skip-system-scenarios
                        Skip the 1FE+3BE System Scenario stage. Only for
                        runner debugging; the stable default runs every
                        registered scenario and records a skip as SKIP.
  --cluster-mode <mode> SQL runner cluster mode. Default: cross-process.
  --cluster-size <n>    Number of BE processes. Default: 3, or 1 for all-in-one.
  --cluster-launch-profile <fault-scenario|performance>
                        Pass an explicit launch profile to every SQL round.
  --reset-exclusive-fixture
                        Reset this dedicated machine's exclusive project once
                        before each invocation selecting an exclusive member.
  -h, --help            Show this help text.
EOF
}

validate_cluster_args() {
  case "$SQL_CLUSTER_MODE" in
    all-in-one|cross-process)
      ;;
    *)
      echo "error: --cluster-mode must be all-in-one or cross-process" >&2
      exit 2
      ;;
  esac

  case "$SQL_CLUSTER_SIZE" in
    ''|*[!0-9]*)
      echo "error: --cluster-size must be a positive integer" >&2
      exit 2
      ;;
  esac

  if [ "$SQL_CLUSTER_SIZE" -lt 1 ]; then
    echo "error: --cluster-size must be >= 1" >&2
    exit 2
  fi

  if [ "$SQL_CLUSTER_MODE" = "all-in-one" ] && [ "$SQL_CLUSTER_SIZE" -ne 1 ]; then
    echo "error: all-in-one mode requires --cluster-size 1" >&2
    exit 2
  fi
}

validate_tier_arg() {
  case "$CI_TIER" in
    smoke|targeted|full)
      ;;
    *)
      echo "error: --tier must be smoke, targeted, or full" >&2
      exit 2
      ;;
  esac
}

parse_args() {
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --sql-config)
        if [ "$SQL_CONFIG_EXPLICIT" = true ] || [ -z "${2:-}" ] || [[ "$2" = --* ]]; then
          echo "error: provide --sql-config PATH exactly once" >&2
          exit 2
        fi
        SQL_CONFIG_EXPLICIT=true
        case "$2" in
          /*) SQL_CONFIG_PATH="$2" ;;
          *) SQL_CONFIG_PATH="$PWD/$2" ;;
        esac
        shift 2
        ;;
      --scope)
        if [ "$CI_SCOPE_EXPLICIT" = true ] || { [ "${2:-}" != default ] && [ "${2:-}" != full ]; }; then
          echo "error: specify --scope default or --scope full once" >&2
          exit 2
        fi
        CI_SCOPE="$2"
        CI_SCOPE_EXPLICIT=true
        shift 2
        ;;
      --cargo-only)
        CARGO_ONLY="true"
        shift
        ;;
      --collect-all)
        CARGO_ONLY_CONFLICT="true"
        CI_COLLECT_ALL="true"
        shift
        ;;
      --all-discovered)
        CARGO_ONLY_CONFLICT="true"
        ALL_DISCOVERED_REQUESTED="true"
        shift
        ;;
      --suite)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --suite requires a suite name" >&2
          exit 2
        fi
        REQUESTED_SUITES+=("$2")
        shift 2
        ;;
      --tier)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --tier requires a tier name" >&2
          exit 2
        fi
        CI_TIER="$2"
        validate_tier_arg
        shift 2
        ;;
      --from)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --from requires a run directory" >&2
          exit 2
        fi
        CI_FROM_RUN_DIR="$2"
        shift 2
        ;;
      --skip-cargo-test)
        CARGO_ONLY_CONFLICT="true"
        SKIP_CARGO_TEST="true"
        shift
        ;;
      --skip-system-scenarios)
        CARGO_ONLY_CONFLICT="true"
        SKIP_SYSTEM_SCENARIOS="true"
        shift
        ;;
      --cluster-mode)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --cluster-mode requires a mode" >&2
          exit 2
        fi
        SQL_CLUSTER_MODE="$2"
        if [ "$SQL_CLUSTER_SIZE_EXPLICIT" != "true" ]; then
          case "$SQL_CLUSTER_MODE" in
            all-in-one)
              SQL_CLUSTER_SIZE="1"
              ;;
            *)
              SQL_CLUSTER_SIZE="3"
              ;;
          esac
        fi
        shift 2
        ;;
      --cluster-launch-profile)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --cluster-launch-profile requires a profile" >&2
          exit 2
        fi
        case "$2" in
          fault-scenario|performance) SQL_CLUSTER_LAUNCH_PROFILE="$2" ;;
          *) echo "error: unsupported --cluster-launch-profile: $2" >&2; exit 2 ;;
        esac
        shift 2
        ;;
      --cluster-size)
        CARGO_ONLY_CONFLICT="true"
        if [ "$#" -lt 2 ]; then
          echo "error: --cluster-size requires a count" >&2
          exit 2
        fi
        SQL_CLUSTER_SIZE="$2"
        SQL_CLUSTER_SIZE_EXPLICIT="true"
        shift 2
        ;;
      --reset-exclusive-fixture)
        CARGO_ONLY_CONFLICT="true"
        RESET_EXCLUSIVE_FIXTURE="true"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        echo "error: unknown option: $1" >&2
        usage >&2
        exit 2
      ;;
  esac
  done

  validate_cluster_args
  validate_tier_arg

  if [ "$CARGO_ONLY" = "true" ] && [ "$CARGO_ONLY_CONFLICT" = "true" ]; then
    echo "error: --cargo-only cannot be combined with runtime, SQL, reclassification, or skip options" >&2
    exit 2
  fi

  if [ "$ALL_DISCOVERED_REQUESTED" = "true" ] && [ "${#REQUESTED_SUITES[@]}" -gt 0 ]; then
    echo "error: --all-discovered cannot be combined with --suite" >&2
    exit 2
  fi

  if [ "$CARGO_ONLY" = true ] || [ -n "$SQL_CLUSTER_LAUNCH_PROFILE" ] ||
    [ -n "$CI_FROM_RUN_DIR" ] || [ "$SKIP_CARGO_TEST" = true ] ||
    [ "$SKIP_SYSTEM_SCENARIOS" = true ] || [ "$ALL_DISCOVERED_REQUESTED" = true ] ||
    [ "${#REQUESTED_SUITES[@]}" -ne 0 ] || [ "$CI_TIER" != full ] ||
    [ "$SQL_CLUSTER_MODE" != cross-process ] || [ "$SQL_CLUSTER_SIZE" -ne 3 ] ||
    [ "$SYSTEM_SCENARIO_CLUSTER_SIZE" != 3 ]; then
    if [ "$CI_SCOPE_EXPLICIT" = true ] || [ "$CI_COLLECT_ALL" = true ]; then
      echo "error: --scope and --collect-all require the complete set and 1FE+3BE" >&2
      exit 2
    fi
    CI_SCOPE=partial
  fi

  if [ "$SQL_CONFIG_EXPLICIT" = true ] && [ "$CI_SCOPE" != full ]; then
    echo "error: --sql-config requires --scope full" >&2
    exit 2
  fi
  if [ "$ALL_DISCOVERED_REQUESTED" = "true" ]; then
    RUN_MODE="all-discovered"
  elif [ "${#REQUESTED_SUITES[@]}" -gt 0 ]; then
    RUN_MODE="explicit"
  else
    RUN_MODE="stable"
  fi
}

init_from_run_dir() {
  local run_dir="$CI_FROM_RUN_DIR"

  case "$run_dir" in
    /*)
      ;;
    *)
      run_dir="$REPO_ROOT/$run_dir"
      ;;
  esac

  if [ ! -d "$run_dir" ]; then
    echo "error: --from run directory does not exist: $CI_FROM_RUN_DIR" >&2
    exit 2
  fi

  if [ ! -d "$run_dir/sql" ]; then
    echo "error: --from run directory has no sql logs: $CI_FROM_RUN_DIR" >&2
    exit 2
  fi

  CI_FROM_RUN_DIR="$(cd "$run_dir" && pwd -P)" || return 1
  mkdir -p "$REPO_ROOT/logs/ci-reclassify" || return 1
  CI_RUN_DIR="$(mktemp -d "$REPO_ROOT/logs/ci-reclassify/sql-XXXXXXXX")" || return 1
  CI_ORIGINAL_COMMIT="$(python3 -c 'import json,sys
try: print(json.load(open(sys.argv[1]))["source"]["commit"])
except (OSError, ValueError, KeyError, TypeError): print("unknown")' "$CI_FROM_RUN_DIR/source-start.json")" || return 1
  CI_ORIGINAL_SCOPE="$(sed -n 's/^- Scope: //p' "$CI_FROM_RUN_DIR/summary.md" 2>/dev/null || true)"
  CI_SUMMARY="$CI_RUN_DIR/summary.md"
  ci_init_summary_state
  ci_set_repo_context \
    "$REPO_ROOT" \
    "$(git -C "$REPO_ROOT" symbolic-ref --short -q HEAD || echo HEAD)" \
    "$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
}

init_run_dir() {
  local stamp
  stamp="$(date +"%Y%m%d-%H%M%S")"
  mkdir -p "$REPO_ROOT/logs/ci-full" || return $?
  CI_RUN_DIR="$(mktemp -d "$REPO_ROOT/logs/ci-full/$stamp-XXXXXXXX")" || return $?
  mkdir "$CI_RUN_DIR/sql" || return $?
  export NOVA_VERIFY_RUN_ID="${CI_RUN_DIR##*/}" NOVA_VERIFY_ATTEMPT_ID="${CI_RUN_DIR##*/}"
  export NOVA_VERIFY_SOURCE_START="$CI_RUN_DIR/source-start.json"
  CI_SUMMARY="$CI_RUN_DIR/summary.md"
  ci_init_summary_state
  ci_set_repo_context \
    "$REPO_ROOT" \
    "$(git -C "$REPO_ROOT" symbolic-ref --short -q HEAD || echo HEAD)" \
    "$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
  ci_record_request || {
    CI_REPORT_ISSUE=request
    echo "warning: manual report request unavailable" >&2
  }
  ci_render_summary "RUNNING"
  python3 "$SCRIPT_DIR/lib/identity_snapshot.py" source --repo "$REPO_ROOT" --output "$NOVA_VERIFY_SOURCE_START" || return $?

}

cleanup() {
  local status=$? source_code=0 stop_code=0 runtime_code=0 runtime_attempted=false
  local summary_code=0 collection_code=0 finalization_status=PASS final_status=PASS
  local summary_ready=false finalization_log=""
  if [ -n "${CI_RUN_DIR:-}" ] && [ -d "$CI_RUN_DIR" ] &&
     [ -n "${CI_SUMMARY:-}" ] && [ -n "${CI_STARTED_EPOCH:-}" ]; then
    summary_ready=true
  fi
  if [ -n "${CI_RUN_DIR:-}" ] && [ -d "$CI_RUN_DIR" ]; then
    python3 "$SCRIPT_DIR/lib/identity_snapshot.py" source --repo "$REPO_ROOT" --output "$CI_RUN_DIR/source-end.json" || source_code=$?
    if [ "$source_code" -eq 0 ] &&
       ! cmp -s "$CI_RUN_DIR/source-start.json" "$CI_RUN_DIR/source-end.json"; then
      echo "error: source state changed during verification run" >&2
      source_code=1
    fi
  else
    source_code=1
  fi
  ci_stop_external_sql_fixture || stop_code=$?

  if { [ "$source_code" -ne 0 ]; } || [ "$stop_code" -ne 0 ] || [ "$runtime_code" -ne 0 ] ||
     [ "${CI_RUN_REACHED_END:-false}" != true ]; then
    [ "$status" -ne 0 ] || status=1
    finalization_status=FAIL
  fi
  [ "$status" -eq 0 ] || final_status=FAIL
  if [ "$summary_ready" = true ]; then
    [ "$CI_COLLECT_ALL" != true ] || finalization_log="$CI_RUN_DIR/collection.json"
    ci_record_stage "run terminal and cleanup facts (source=$source_code stop=$stop_code runtime=$runtime_code)" "$finalization_status" "0" "$finalization_log"
    ci_render_summary "$final_status" || summary_code=$?
  else
    summary_code=1
    echo "error: run summary state is incomplete at exit" >&2
  fi
  [ "$summary_code" -eq 0 ] || { [ "$status" -ne 0 ] || status=1; }

  if [ "$CI_COLLECT_ALL" = true ] && [ -n "${CI_RUN_DIR:-}" ] && [ -d "$CI_RUN_DIR" ]; then
    # Collection is an additional local record, never a formal receipt. The
    # caller must still observe this invocation's actual exit independently.
    python3 - "$CI_RUN_DIR/collection.json" "$CI_COLLECTION_REACHED_END" "$status" "$source_code" "$stop_code" "$runtime_code" "$runtime_attempted" true "$summary_code" "${CI_RUN_REACHED_END:-false}" <<'COLLECTION' || collection_code=$?
import json, sys
from pathlib import Path
path=Path(sys.argv[1])
source,stop,runtime=map(int,sys.argv[4:7])
summary=int(sys.argv[9])
attempted=sys.argv[7]=='true'
reached=sys.argv[10]=='true'
value={'schema':1,'mode':'collect-all','collection_complete':sys.argv[2]=='true' and reached and not any((source,stop,runtime,summary)),
       'exit_handler_status':int(sys.argv[3]),'cleanup':{'source_end_exit':source,'server_stop_exit':stop,'runtime_cleanup_exit':runtime if attempted else None,'runtime_cleanup_attempted':attempted,'keep_runtime':sys.argv[8]=='true'},
       'run_reached_end':reached,'summary_write_exit':summary,'invocation_exit':'caller-must-observe','evidence_class':'local-collection'}
path.write_text(json.dumps(value,indent=2)+'\n')
COLLECTION
    if [ "$collection_code" -ne 0 ]; then
      [ "$status" -ne 0 ] || status=1
      [ "$summary_ready" != true ] || ci_record_stage "collection record persistence" "FAIL" "0" "$CI_RUN_DIR/collection.json"
    fi
  fi
  if [ "$summary_ready" = true ]; then
    if [ "$collection_code" -ne 0 ] || [ "$summary_code" -ne 0 ]; then
      [ "$summary_code" -eq 0 ] || ci_record_stage "summary persistence" "FAIL" "0" "$CI_SUMMARY"
      ci_render_summary "FAIL" || true
    fi
    if ! ci_publish_coverage "$status" "$source_code" "$stop_code" "$summary_code" "$collection_code"; then
      echo "warning: coverage report unavailable or incomplete" >&2
      printf '\nCoverage report unavailable or incomplete. See the original logs.\n' >>"$CI_SUMMARY" || true
    fi
    if [ "$status" -eq 0 ]; then
      echo "PASS: $CI_SUMMARY"
    else
      echo "FAIL: $CI_SUMMARY"
    fi
  fi
  exit "$status"
}

require_runtime_var() {
  local name="$1"
  local value
  eval "value=\${$name:-}"
  if [ -z "$value" ]; then
    echo "missing required runtime variable: $name"
    return 1
  fi
  return 0
}

prepare_local_fixture() {
    local fixture_dir="$REPO_ROOT/docker/iceberg-rest"
    local local_fixture="$fixture_dir/runtime/local"
    "$REPO_ROOT/docker/fixture-inputs/provision.sh" --consumer iceberg-rest --compose-env "$local_fixture/compose.env" &&
    "$REPO_ROOT/docker/fixture-inputs/provision.sh" --consumer iceberg-rest-exclusive --compose-env "$local_fixture/compose-exclusive.env" &&
    docker compose --env-file "$local_fixture/compose.env" -p nr-fixture-shared -f "$fixture_dir/compose.yml" up -d --wait --no-recreate &&
    python3 "$fixture_dir/generate-config.py" --with-exclusive &&
    . "$local_fixture/env.sh"
}

validate_runtime_inputs() {
    require_runtime_var NOVAROCKS_COORDINATOR_ETC_DIR &&
    require_runtime_var NOVAROCKS_WORKER_ETC_DIR &&
    require_runtime_var NOVA_ENV_TRINO_PORT &&
    require_runtime_var NOVA_ENV_FE_HTTP_PORT &&
    [ "$NOVA_ENV_TRINO_PORT" = "$NOVA_ENV_FE_HTTP_PORT" ] &&
    require_runtime_var NOVAROCKS_ICEBERG_REST_URI &&
    require_runtime_var NOVAROCKS_ICEBERG_REST_MV_URI &&
    require_runtime_var NOVA_ENV_REST_ENV_FILE &&
    require_runtime_var AWS_S3_ENDPOINT
}

prepare_runtime() {
  local log_path="$CI_RUN_DIR/env.log"
  local start
  local code
  local duration

  start="$(ci_epoch)"
  {
    if [ "$SQL_CONFIG_EXPLICIT" = true ]; then
      [ -f "$SQL_CONFIG_PATH" ] && [ -r "$SQL_CONFIG_PATH" ] || {
        echo "Cannot read explicit SQL configuration"
        false
      }
    else
      prepare_local_fixture && require_runtime_var NOVAROCKS_SQL_TEST_CONFIG &&
        SQL_CONFIG_PATH="$NOVAROCKS_SQL_TEST_CONFIG"
    fi && validate_runtime_inputs
    code=$?
    if [ "$code" -eq 0 ]; then
      echo "PAIMON_TESTS=DISABLED (pending detailed connector design; fixtures are not prepared)"
      echo "NOVAROCKS_COORDINATOR_ETC_DIR=$NOVAROCKS_COORDINATOR_ETC_DIR"
      echo "NOVAROCKS_WORKER_ETC_DIR=$NOVAROCKS_WORKER_ETC_DIR"
      echo "NOVAROCKS_SQL_TEST_CONFIG=$SQL_CONFIG_PATH"
      echo "NOVA_ENV_RUNTIME_DIR=$NOVA_ENV_RUNTIME_DIR"
      echo "NOVA_ENV_FE_HTTP_PORT=$NOVA_ENV_FE_HTTP_PORT"
      echo "NOVA_ENV_TRINO_PORT=$NOVA_ENV_TRINO_PORT"
      echo "NOVAROCKS_ICEBERG_REST_URI=$NOVAROCKS_ICEBERG_REST_URI"
      echo "NOVAROCKS_SPARK_DEFAULTS=${NOVAROCKS_SPARK_DEFAULTS:-}"
      echo "NOVA_CI_CARGO_PROFILE=$NOVA_CI_CARGO_PROFILE"
      echo "SQL_CLUSTER_MODE=$SQL_CLUSTER_MODE"
      echo "SQL_CLUSTER_SIZE=$SQL_CLUSTER_SIZE"
    fi
    (exit "$code")
  } >"$log_path" 2>&1
  code=$?
  duration=$(($(ci_epoch) - start))

  if [ "$code" -ne 0 ]; then
    ci_record_stage "prepare runtime" "FAIL" "$duration" "$log_path"
    ci_mark_failure runtime-preparation "$log_path"
    ci_render_summary "FAIL"
    exit "$code"
  fi

  ci_set_runtime_context "$NOVAROCKS_COORDINATOR_ETC_DIR" "$SQL_CONFIG_PATH" "$NOVA_ENV_TRINO_PORT"
  ci_record_stage "prepare runtime" "PASS" "$duration" "$log_path"
  ci_render_summary "RUNNING"
}

# Describe at the actual command boundary; no second stage command registry.
ci_stage_native_command() {
  local name="$1"; shift
  if [ "${CI_DESCRIBE_STAGE:-false}" = true ]; then
    python3 "$SCRIPT_DIR/lib/invocation_record.py" describe-stage --name "$name" -- "$@"
    exit $?
  fi
  "$@"
}

run_fail_fast_stage() {
  local name="$1"
  local log_name="$2"
  shift 2

  if [ -n "${CI_SELECTED_STAGE:-}" ]; then
    [ "$CI_SELECTED_STAGE" = "$name" ] || return 0
    CI_STAGE_EXECUTED=true
    ci_stage_native_command "$name" "$@"
    exit $?
  fi
  CI_REPORT_STEP="$name"
  local log_path="$CI_RUN_DIR/$log_name"
  local start
  local code
  local duration

  start="$(ci_epoch)"
  ci_run_recorded_logged "$log_path" stage "$name" '{}' "$@"
  code=$?
  duration=$(($(ci_epoch) - start))

  if [ "$code" -ne 0 ]; then
    ci_record_stage "$name" "FAIL" "$duration" "$log_path"
    ci_mark_failure engineering-stage "$log_path"
    ci_render_summary "FAIL"
    exit "$code"
  fi

  ci_record_stage "$name" "PASS" "$duration" "$log_path"
  ci_render_summary "RUNNING"
}

ci_check_declarations() {
  CI_REPORT_STEP=declarations
  local command=("$SCRIPT_DIR/dev-verify.sh" check-declarations --prepared "$1" --inventory-dir "$CI_RUN_DIR/inventory")
  local record code=0 output="$CI_RUN_DIR/declarations.json" log="$CI_RUN_DIR/declarations.log"
  record="$(ci_invocation_start stage "native declarations" "${command[@]}")" || return $?
  "${command[@]}" >"$output" 2>"$log" || code=$?
  ci_invocation_finish "$record" "$code" "$log" '{}' || return $?
  if [ "$code" -ne 0 ]; then
    ci_record_stage "native declarations" FAIL 0 "$output"
    ci_mark_failure declarations "$log"
    return "$code"
  fi
  ci_record_stage "native declarations" PASS 0 "$output"
}

run_rust_batch_stage() {
  CI_REPORT_STEP=rust
  local log_path="$CI_RUN_DIR/rust-batch.log" start code duration
  start="$(ci_epoch)"
  printf '%s\n' "execution_index=$CI_RUN_DIR/rust/execution-index.json" >"$log_path"
  # test-run.py already owns exclusive raw logs and bounded display writers.
  # Preserve the inherited terminal here; another redirect/tee would either
  # swallow its real-time display or introduce a second blocking output owner.
  local record materials
  materials="$(python3 - "$CI_RUN_DIR/rust" <<'MATERIALS'
import json, sys
from pathlib import Path
root=Path(sys.argv[1])
print(json.dumps({"execution_index":str(root/'execution-index.json')}))
MATERIALS
)"
  record="$(ci_invocation_start stage "workspace nextest and doctests" python3 tools/ci/test-run.py batch --output "$CI_RUN_DIR/rust")" || return $?
  python3 tools/ci/test-run.py batch --output "$CI_RUN_DIR/rust"
  code=$?
  ci_invocation_finish "$record" "$code" "$log_path" "$materials" || return $?
  duration=$(($(ci_epoch) - start))
  printf 'wrapper_exit=%s\n' "$code" >>"$log_path"
  mkdir -p "$CI_RUN_DIR/collection" || return 1
  local facts="$CI_RUN_DIR/collection/rust.json"
  if ! (cd "$SCRIPT_DIR" && python3 -B -m verification.collection rust "$CI_RUN_DIR/rust" "$code" \
      --scope "$CI_SCOPE" --dispositions "$DISPOSITIONS_FILE" --run-id "${CI_RUN_DIR##*/}") >"$facts"; then
    ci_record_stage "workspace nextest and doctests" "FAIL" "$duration" "$log_path"
    ci_mark_failure rust-incomplete "$facts"
    return 1
  fi
  local allowance
  if [ "$code" -ne 0 ] && allowance="$(ci_quarantined_failures "$facts")"; then
    ci_record_stage "workspace nextest and doctests" "$allowance" "$duration" "$facts"
    code=0
  elif [ "$code" -ne 0 ]; then
    ci_record_stage "workspace nextest and doctests" "FAIL" "$duration" "$log_path"
    ci_mark_failure rust-exit "$log_path"
  else
    ci_record_stage "workspace nextest and doctests" "PASS" "$duration" "$log_path"
  fi
  ci_check_declarations "$CI_RUN_DIR/rust/inputs" || return $?
  CI_REPORT_STEP=rust
  if [ "$code" -ne 0 ]; then
    [ "$CI_COLLECT_ALL" = true ] || return "$code"
    CI_COLLECTION_RESULT=1
  fi
  return 0
}

ci_report_preparation() {
  local inputs="$1"
  (cd "$SCRIPT_DIR" && python3 -B -m verification.run_store report --repo "$REPO_ROOT" --output "$inputs" "${@:2}")
}

run_cargo_gates() {
  run_fail_fast_stage "Linux environment tests" "linux-environment-tests.log" \
    python3 -m unittest discover -s tools/dev/tests -p 'test_*.py'
  run_fail_fast_stage "Aliyun CI platform tests" "aliyun-ci-platform-tests.log" \
    bash -c 'cd tools/ci && python3 -m unittest discover -s aliyun_ci/tests -t . -p "test_*.py"'
  ci_set_default_build_jobs || return $?
  run_fail_fast_stage "CI build inputs" "build-inputs.log" \
    ci_validate_build_inputs "$NOVA_CI_CARGO_PROFILE"
  local main_target
  main_target="$(ci_target_directory main)" || return $?
  if [ -z "${CI_SELECTED_STAGE:-}" ]; then NOVA_CI_ARTIFACT_RECEIPT="$CI_RUN_DIR/rust/inputs/artifacts.json"; fi
  export NOVA_CI_ARTIFACT_RECEIPT
  run_fail_fast_stage "locked Cargo metadata" "cargo-metadata.log" \
    cargo metadata --locked --format-version 1
  run_fail_fast_stage "Cargo dependency policy" "cargo-deny.log" \
    cargo deny --locked check bans licenses sources
  run_fail_fast_stage "unused dependencies" "cargo-machete.log" \
    ci_check_unused_dependencies
  run_fail_fast_stage "unused dependencies tests" "cargo-machete-test.log" \
    bash tools/ci/tests/unused-dependencies-stage-test.sh
  run_fail_fast_stage "system scenario stage tests" "system-scenarios-stage-test.log" \
    tools/ci/tests/system-scenarios-stage-test.sh
  run_fail_fast_stage "verification composition tests" "verification-composition-tests.log" \
    bash -c 'for t in tools/ci/tests/verification-*-test.py; do python3 "$t" || exit $?; done'
  run_fail_fast_stage "local CI classification tests" "local-full-ci-classification-test.log" \
    bash tools/ci/tests/local-full-ci-classification-test.sh
  run_fail_fast_stage "disabled SQL suite tests" "paimon-tests-disabled-test.log" \
    bash tools/ci/tests/paimon-tests-disabled-test.sh
  run_fail_fast_stage "identity snapshot tests" "identity-snapshot-test.log"     bash -c 'python3 -B tools/ci/tests/identity-snapshot-test.py && python3 -B tools/ci/tests/cargo-artifacts-test.py'
  run_fail_fast_stage "invocation record tests" "invocation-record-test.log" python3 tools/ci/tests/invocation-record-test.py
  CI_STAGE_OUTPUT_ARGS=1 run_fail_fast_stage "Rust executor regression tests" "test-run-test.log" \
    env NOVA_CI_TEST_EVIDENCE_ROOT="$CI_RUN_DIR/executor-regression" \
    python3 tools/ci/tests/test-run-test.py
  run_fail_fast_stage "documented fixture configuration" "documented-fixture-configuration.log" \
    python3 docker/iceberg-rest/tests/test_fixture_config.py
  run_fail_fast_stage "shared benchmark fixture lifecycle" "shared-benchmark-fixture-lifecycle.log" \
    tests/sql/fixtures/benchmarks/tests/bootstrap-lifecycle-test.sh
  run_fail_fast_stage "shared benchmark fixture contract" "shared-benchmark-fixture-contract.log" \
    python3 tests/sql/fixtures/benchmarks/tests/fixture-contract-test.py
  run_fail_fast_stage "cargo fmt" "cargo-fmt.log" python3 tools/ci/fmt-workspace.py --check
  # Design: ADR-0194 (docs/adr/ADR-0194-strict-clippy-ci-baseline.md)
  run_fail_fast_stage "cargo clippy" "cargo-clippy.log" \
    ci_main_cargo clippy --all-targets -- -D warnings
  # The SQL error manifest is a generated whitelist that other tools consume as
  # fact: the sql-test runner include_str!s it and rejects any @expect_sql_code
  # missing from it. A stale manifest therefore does not surface as "this file
  # is out of date" -- it surfaces as an unrelated suite failing to load its
  # cases. Regenerating is the fix (`cargo run -p novarocks-error-manifest`).
  # The manifest path keeps the entry point explicit while Cargo resolves the
  # package through the repository workspace, profile, and committed lock.
  if [ "$SKIP_CARGO_TEST" = true ]; then
    local prepared="${NOVA_VERIFY_PREPARED:-$CI_RUN_DIR/rust/inputs}"
    if [ -n "${NOVA_VERIFY_PREPARED:-}" ]; then
      CI_STAGE_INPUT_ARGS=1 run_fail_fast_stage "joint tests and binaries preparation" "cargo-prepare.log" \
        ci_report_preparation "$prepared"
    else
      local prep_command=(python3 "$SCRIPT_DIR/test-run.py" prepare --output "$prepared")
      if [ -n "${NOVA_VERIFY_SOURCE_START:-}" ]; then
        prep_command+=(--source-start "$NOVA_VERIFY_SOURCE_START")
      fi
      CI_STAGE_OUTPUT_ARGS=4 run_fail_fast_stage "joint tests and binaries preparation" "cargo-prepare.log" "${prep_command[@]}"
    fi
    CI_STAGE_INPUT_ARGS=1 run_fail_fast_stage "main binary build information" "main-build-info.log"       ci_report_preparation "$prepared" --build-info
    local error_manifest
    error_manifest="$(ci_bound_binary novarocks-error-manifest)" || return $?
    run_fail_fast_stage "SQL error manifest freshness" "error-manifest-check.log"       "$error_manifest" --check
    ci_record_stage "workspace tests" "SKIP" "0" ""
    ci_record_stage "workspace doctests" "SKIP" "0" ""
    return 0
  fi
  # The batch can continue to doctest after an ordinary nextest assertion failure.
  run_rust_batch_stage

}

run_system_scenario_selection_stage() {
  [ "$SKIP_SYSTEM_SCENARIOS" != true ] || return 0
  local runner
  runner="$(ci_bound_binary novarocks-system-tests)" || return $?
  if [ "${CI_DESCRIBE_STAGE:-false}" != true ]; then mkdir -p "$CI_RUN_DIR/system"; fi
  SYSTEM_SCENARIO_SELECTION="$CI_RUN_DIR/system/selected.txt"
  CI_STAGE_OUTPUT_ARGS=2 run_fail_fast_stage "functional default scenario selection" "system-selection.log" \
    ci_select_system_scenarios "$runner" "$SYSTEM_SCENARIO_SELECTION"
}

run_system_scenarios_stage() {
  if [ "$SKIP_SYSTEM_SCENARIOS" = "true" ]; then
    ci_record_stage "system scenarios" "SKIP" "0" ""
    ci_record_system_scenario "<all>" "SKIP" "0" "" "-"
    ci_render_summary "RUNNING"
    return 0
  fi

  local runner binary
  runner="$(ci_bound_binary novarocks-system-tests)" || return $?
  binary="$(ci_bound_binary novarocks)" || return $?
  local start
  local code
  local duration

  [ -x "$runner" ] && [ -x "$binary" ] || return 1
  local collection_policy=fail-fast
  [ "$CI_COLLECT_ALL" != true ] || collection_policy=collect-all
  start="$(ci_epoch)"
  ci_run_system_scenarios \
    "$runner" \
    "$binary" \
    "$SYSTEM_SCENARIO_ROLE_TEMPLATE_DIR" \
    "$CI_RUN_DIR/system/artifacts" \
    "$SYSTEM_SCENARIO_CLUSTER_SIZE" \
    "$SYSTEM_SCENARIO_TIMEOUT_SECS" \
    "$SYSTEM_SCENARIO_SELECTION" \
    "$collection_policy"
  code=$?
  duration=$(($(ci_epoch) - start))

  if [ "$code" -ne 0 ]; then
    ci_record_stage "system scenarios" "FAIL" "$duration" ""
    ci_render_summary "FAIL"
    if [ "$CI_COLLECT_ALL" = true ] && [ "${CI_SYSTEM_COLLECTION_COMPLETE:-false}" = true ]; then
      CI_COLLECTION_RESULT=1
      return 0
    fi
    exit "$code"
  fi

  ci_record_stage "system scenarios" "PASS" "$duration" ""
  ci_render_summary "RUNNING"
}

resolve_suites() {
  local selection_group="$1"
  SUITES=()
  local suites_output

  if [ "$RUN_MODE" = "explicit" ]; then
    local suite
    for suite in "${REQUESTED_SUITES[@]}"; do
      if ! ci_suite_exists "$REPO_ROOT" "$suite"; then
        echo "error: correctness SQL suite does not exist: $suite; benchmark workloads use tools/benchmark/run-sql-benchmark.sh" >&2
        exit 2
      fi
      SUITES+=("$suite")
    done
    return 0
  fi

  if [ "$RUN_MODE" = "all-discovered" ]; then
    suites_output="$(ci_discover_sql_suites "$REPO_ROOT")" || return $?
    while IFS= read -r suite; do
      [ -n "$suite" ] || continue
      SUITES+=("$suite")
    done <<<"$suites_output"
    return 0
  fi

  local discovery=default
  if [ "$CI_SCOPE" = full ]; then discovery=all; fi
  if ! suites_output="$(ci_discover_sql_suites "$REPO_ROOT" "$discovery" "$selection_group")"; then
    echo "error: failed to discover SQL suites for tier '$CI_TIER'" >&2
    exit 2
  fi

  while IFS= read -r suite; do
    [ -n "$suite" ] || continue
    if ! ci_suite_exists "$REPO_ROOT" "$suite"; then
      echo "error: tier '$CI_TIER' correctness SQL suite does not exist: $suite" >&2
      exit 2
    fi
    SUITES+=("$suite")
  done <<<"$suites_output"
}

validate_explicit_suites_early() {
  local suite
  local log_path

  if [ "$RUN_MODE" != "explicit" ]; then
    return 0
  fi

  for suite in "${REQUESTED_SUITES[@]}"; do
    if ! ci_suite_exists "$REPO_ROOT" "$suite"; then
      log_path="$CI_RUN_DIR/validation.log"
      echo "error: correctness SQL suite does not exist: $suite; benchmark workloads use tools/benchmark/run-sql-benchmark.sh" | tee "$log_path" >&2
      ci_record_stage "validate SQL suites" "FAIL" "0" "$log_path"
      ci_mark_failure sql-validation "$log_path"
      ci_render_summary "FAIL"
      exit 2
    fi
    local disabled_reason
    disabled_reason="$(python3 - "$REPO_ROOT/tests/sql/correctness/$suite/suite.toml" <<'PY_DISABLED'
from pathlib import Path
import sys
import tomllib

manifest = Path(sys.argv[1])
if manifest.is_file():
    print(tomllib.loads(manifest.read_text()).get("disabled_reason", ""))
PY_DISABLED
)" || return $?
    if [ -n "$disabled_reason" ]; then
      echo "error: SQL suite $suite is disabled: $disabled_reason" >&2
      exit 2
    fi
  done
}

ci_classify_sql_results() {
  local suite="$1" results="$2" output code=0
  output="$(cd "$SCRIPT_DIR" && python3 -B -m verification.classification --results "$results" --dispositions "$DISPOSITIONS_FILE" --scope "$CI_SCOPE")" || code=$?
  CI_SQL_RESULT_STATUS=FAIL
  CI_SQL_ACCEPTS_CASE_FAILURE=false
  CI_SQL_RECORDED_EXIT_CODE=unknown
  if [ -n "${CI_RUN_DIR:-}" ] && [ -n "$output" ]; then
    printf '%s\n' "$output" >"$CI_RUN_DIR/$suite.classification.json" || return 2
    CI_CLASSIFICATION_WRITTEN=true
  fi
  [ -n "$output" ] || return 2
  local rows row_suite row_case row_status row_code
  rows="$(python3 -c 'import json,sys; d=json.load(sys.stdin); print("\n".join("|".join([r["suite"],r["case"],r["status"],str((r.get("failure") or {}).get("error_code") or "")]) for r in d["rows"]))' <<<"$output")"
  while IFS='|' read -r row_suite row_case row_status row_code; do
    [ -n "$row_suite" ] || continue
    [ "$row_status" = PASS ] || ci_record_sql_classification "$row_suite" "$row_case" "$row_status" "$row_code"
  done <<<"$rows"
  CI_SQL_RESULT_STATUS="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' <<<"$output")"
  CI_SQL_ACCEPTS_CASE_FAILURE="$(python3 -c 'import json,sys; d=json.load(sys.stdin); print("true" if d["status"]=="KNOWN_FAIL" or (d["status"]=="PASS" and d["excluded"]) else "false")' <<<"$output")"
  CI_SQL_RECORDED_EXIT_CODE="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("native_exit_code"))' <<<"$output")"
  return "$code"
}

ci_sql_native_exit_acceptable() {
  [ "$1" = "$CI_SQL_RECORDED_EXIT_CODE" ] || return 1
  [ "$1" -eq 0 ] || { [ "$1" -eq 1 ] && [ "$CI_SQL_ACCEPTS_CASE_FAILURE" = true ]; }
}

ci_run_recorded_external_sql() {
  local log="$1" suite="$2" materials="$3"
  shift 3
  local record code=0 cleanup_code=0
  CI_LAST_INVOCATION_RECORD=""
  record="$(ci_invocation_start sql-suite "$suite" "$@")" || return $?
  ci_run_bound_sql "$record" "$log" "$@" || code=$?
  ci_stop_external_sql_fixture || cleanup_code=$?
  if [ "$cleanup_code" -ne 0 ]; then
    printf 'External SQL fixture cleanup failed with status %s (runner exit %s).\n' "$cleanup_code" "$code" >>"$log"
  fi
  ci_invocation_finish "$record" "$code" "$log" "$materials" || return $?
  CI_LAST_INVOCATION_RECORD="${record%.started.json}.json"
  if [ "$code" -eq 0 ]; then code="$cleanup_code"; fi
  return "$code"
}

# V1 reuses suite log and decision paths on a repeated --suite. Keep the
# original result exclusive, and retain the mutable files before the next call.
ci_archive_sql() {
  local suite="$1" log="$2" classified="$3"
  local id="${CI_LAST_INVOCATION_RECORD:-}"
  id="${id##*/}"
  CI_SQL_ARCHIVE_LOG=""
  [ -n "$id" ] || return 0
  local directory="$CI_RUN_DIR/sql/by-invocation/${id%.json}"
  mkdir -p "$CI_RUN_DIR/sql/by-invocation" && mkdir "$directory" || return 1
  cp "$log" "$directory/run.log" || return 1
  CI_SQL_ARCHIVE_LOG="$directory/run.log"
  [ "$classified" = true ] || return 0
  cp "$CI_RUN_DIR/collection/sql/$suite.json" "$directory/collection.json" || return 1
  if [ "$CI_CLASSIFICATION_WRITTEN" = true ]; then
    cp "$CI_RUN_DIR/$suite.classification.json" "$directory/classification.json" || return 1
  fi
}

run_sql_suites() {
  local failed=0
  local suite
  local log_path
  local start
  local code
  local duration
  local -a suite_args runner_command
  local -a suite_query_timeout_args
  local -a suite_launch_profile_args
  local novarocks_bin
  local suite_cluster_mode
  local suite_cluster_size
  local selection_group=""

  novarocks_bin="$(ci_novarocks_binary_path "$NOVA_CI_CARGO_PROFILE")" || return $?
  local sql_runner
  sql_runner="$(ci_bound_binary novarocks-sql-test)" || return $?

  if [ "$RUN_MODE" = stable ] && [ "$CI_TIER" != full ]; then
    selection_group="$CI_TIER"
  fi
  local dispatch="$SCRIPT_DIR/lib/sql_dispatch.py" serial fixture reset sql_config
  sql_config="${SQL_CONFIG_PATH:-${NOVAROCKS_SQL_TEST_CONFIG:-}}"
  resolve_suites "$selection_group" || return $?
  if [ "$CI_SCOPE" != partial ]; then
    python3 -B "$dispatch" discover "$CI_RUN_DIR" "$CI_SCOPE" "${SUITES[@]}" || return $?
  fi
  if [ "${#SUITES[@]}" -eq 0 ]; then
    echo "error: no SQL suites selected" >&2
    exit 2
  fi

  printf '%s\n' "${SUITES[@]}" >"$CI_RUN_DIR/sql/selected.txt" || CI_REPORT_ISSUE=sql-selection
  for suite in "${SUITES[@]}"; do
    CI_REPORT_STEP=sql-preparation
    CI_REPORT_MEMBER="$suite"
    log_path="$CI_RUN_DIR/sql/${suite}.log"
    start="$(ci_epoch)"
    runner_command=(env)
    suite_query_timeout_args=()
    suite_launch_profile_args=()
    if [ -n "$SQL_CLUSTER_LAUNCH_PROFILE" ]; then
      suite_launch_profile_args=(--cluster-launch-profile "$SQL_CLUSTER_LAUNCH_PROFILE")
    fi
    if [ -n "${SQL_QUERY_TIMEOUT_SECONDS:-}" ]; then
      suite_query_timeout_args=(--query-timeout "$SQL_QUERY_TIMEOUT_SECONDS")
    fi
    suite_cluster_mode="$SQL_CLUSTER_MODE"
    suite_cluster_size="$SQL_CLUSTER_SIZE"
    novarocks_bin="$(ci_bound_binary novarocks)" || return $?
    sql_runner="$(ci_bound_binary novarocks-sql-test)" || return $?
    local results_file="${log_path%.log}.results.jsonl" sql_materials external_dir=""
    suite_args=(--config "$sql_config" --suite "$suite" --mode verify
      "${suite_query_timeout_args[@]}" "${suite_launch_profile_args[@]}")
    if [ "$CI_SCOPE" = full ] || [ "$RUN_MODE" = explicit ] || [ "$RUN_MODE" = all-discovered ]; then
      suite_args+=(--include-explicit)
    fi
    if [ -n "$selection_group" ]; then
      suite_args+=(--selection-group "$selection_group")
    fi
    reset=false
    local CI_INVOCATION_SPEC=""
    if [ "$CI_SCOPE" = partial ]; then
      ci_maybe_reset_exclusive_fixture "$RESET_EXCLUSIVE_FIXTURE" "$sql_runner" "$REPO_ROOT" \
        "${log_path%.log}.declarations.json" "${suite_args[@]}" || return $?
    else
      read -r serial fixture <"$CI_RUN_DIR/sql/$suite.flags" || return $?
      if [ "$serial" = serial ]; then suite_args+=(-j 1); fi
      runner_command+=(-u NOVA_SQL_RESET_BINDINGS
        NOVA_SQL_INPUT_ISSUES="$CI_RUN_DIR/sql/input-issues/$suite.json"
        NOVA_SQL_INPUT_SUITE="$suite")
      if [ "$RESET_EXCLUSIVE_FIXTURE" = true ] && [ "$fixture" = mv ]; then
        reset=true
        runner_command+=(NOVA_SQL_RESET_BINDINGS="$CI_RUN_DIR/sql/$suite.reset.json")
      fi
    fi
    if [ "$suite_cluster_mode" = "all-in-one" ]; then
      external_dir="${log_path%.log}.external"
      code=0
      ci_start_external_sql_fixture "$external_dir" "$sql_runner" \
        "$NOVAROCKS_COORDINATOR_ETC_DIR" "$NOVAROCKS_WORKER_ETC_DIR" \
        "${suite_args[@]}" --cluster-mode "$suite_cluster_mode" --cluster-size "$suite_cluster_size" || code=$?
      case "$code" in
        0)
          suite_args+=(--host 127.0.0.1 --trino-port "$CI_SERVER_PORT" --external-fixture-proof "$CI_EXTERNAL_PROOF")
          ;;
        *)
          ci_record_stage "all-in-one $suite" "FAIL" "$(($(ci_epoch) - start))" "$external_dir/prepare.log"
          ci_mark_failure sql-fixture-launch "$external_dir/prepare.log"
          return "$code"
          ;;
      esac
    fi
    if [ -z "${NOVAROCKS_SQL_TEST_FAILURE_ARTIFACT_DIR:-}" ]; then
      suite_args+=(--failure-artifact-dir "$CI_RUN_DIR/sql/failures")
    fi
    suite_args+=(--results-file "$results_file" --cluster-mode "$suite_cluster_mode" --cluster-size "$suite_cluster_size")
    sql_materials="$(python3 - "$results_file" "$external_dir" <<'MATERIALS'
import json, sys
materials = {"sql_results": sys.argv[1]}
if sys.argv[2]:
    materials["external_fixture"] = sys.argv[2]
print(json.dumps(materials))
MATERIALS
)"
    runner_command+=(NO_PROXY=127.0.0.1,localhost NOVAROCKS_SQL_TEST_CONFIG="$sql_config" \
      NOVAROCKS_BIN="$novarocks_bin" \
      NOVA_ENV_REST_ENV_FILE="$NOVA_ENV_REST_ENV_FILE" \
      NOVAROCKS_WORKSPACE_ROOT="$REPO_ROOT" \
      "$sql_runner" "${suite_args[@]}")
    if [ "$CI_SCOPE" != partial ]; then
      local preparation="$CI_RUN_DIR/sql/$suite.preparation.log"
      code=0
      {
        python3 -B "$dispatch" bind "$CI_RUN_DIR" "$suite" "$SQL_CONFIG_EXPLICIT" "${runner_command[@]}" &&
          ci_preflight_exclusive_reset "$reset" "$REPO_ROOT" "$CI_RUN_DIR/sql/$suite.reset.json" "${runner_command[@]}"
      } >"$preparation" 2>&1 || code=$?
      if [ "$code" -ne 0 ]; then
        ci_mark_failure sql-preparation "$preparation"
        return "$code"
      fi
      CI_INVOCATION_SPEC="$CI_RUN_DIR/sql/$suite.bound.json"
    fi
    code=0
    CI_REPORT_STEP=sql
    if [ "$suite_cluster_mode" = "all-in-one" ]; then
      ci_run_recorded_external_sql "$log_path" "$suite" "$sql_materials" "${runner_command[@]}" || code=$?
      if [ "$CI_EXTERNAL_STOP_FAILED" -ne 0 ]; then
        ci_archive_sql "$suite" "$log_path" false || CI_REPORT_ISSUE=sql-archive
        ci_record_stage "all-in-one $suite cleanup" "FAIL" "$(($(ci_epoch) - start))" "$log_path"
        ci_mark_failure sql-fixture-cleanup "$log_path"
        return "$code"
      fi
    else
      ci_run_recorded_logged "$log_path" sql-suite "$suite" "$sql_materials" "${runner_command[@]}" || code=$?
    fi
    duration=$(($(ci_epoch) - start))

    if [ "$CI_SCOPE" != partial ]; then
      python3 -B "$dispatch" dispatched "$CI_RUN_DIR" "${CI_LAST_INVOCATION_RECORD:-}" || return 1
    fi
    mkdir -p "$CI_RUN_DIR/collection/sql" || return 1
    local safe=true
    if ! (cd "$SCRIPT_DIR" && python3 -B -m verification.collection sql "$results_file" "$code" --scope "$CI_SCOPE" --invocation "${CI_LAST_INVOCATION_RECORD:-}" --run-id "${CI_RUN_DIR##*/}") >"$CI_RUN_DIR/collection/sql/$suite.json"; then
      safe=false
    fi
    local status classification_code=0
    CI_CLASSIFICATION_WRITTEN=false
    ci_classify_sql_results "$suite" "$results_file" || classification_code=$?
    status="$CI_SQL_RESULT_STATUS"
    # Preserve a raw invocation failure even if its selected case records pass.
    if ! ci_sql_native_exit_acceptable "$code"; then
      status=FAIL
      [ "$classification_code" -ne 0 ] || classification_code=1
    fi
    ci_archive_sql "$suite" "$log_path" true || CI_REPORT_ISSUE=sql-archive
    if [ -n "${CI_SQL_ARCHIVE_LOG:-}" ]; then log_path="$CI_SQL_ARCHIVE_LOG"; fi
    if [ "$safe" != true ]; then
      ci_record_sql_suite "$suite" "FAIL" "$duration" "$log_path" "$code"
      ci_mark_failure sql-incomplete "$CI_RUN_DIR/collection/sql/$suite.json"
      return 1
    fi
    ci_record_sql_suite "$suite" "$status" "$duration" "$log_path" "$code"
    if [ "$classification_code" -ne 0 ]; then
      ci_mark_failure sql-classification "$log_path"
      if [ "$CI_COLLECT_ALL" != true ] || [ "$classification_code" -ne 1 ] || [ "$code" -ne 1 ]; then return 1; fi
      CI_COLLECTION_RESULT=1
    fi
    ci_render_summary "RUNNING" || return 1
  done
  if [ "$CI_SCOPE" != partial ]; then
    python3 -B "$dispatch" dispatched "$CI_RUN_DIR" || return $?
  fi
  CI_REPORT_MEMBER=""
}

reclassify_existing_run() {
  local failed=0
  local any_logs=0
  local log_path
  local suite
  local status

  init_from_run_dir || return 1

  local results_file classification_code
  for results_file in "$CI_FROM_RUN_DIR"/sql/*.results.jsonl; do
    [ -f "$results_file" ] || continue
    any_logs=1
    suite="${results_file##*/}"; suite="${suite%.results.jsonl}"
    log_path="${results_file%.results.jsonl}.log"
    classification_code=0
    ci_classify_sql_results "$suite" "$results_file" || classification_code=$?
    status="$CI_SQL_RESULT_STATUS"
    ci_record_sql_suite "$suite" "$status" "0" "$log_path" "$CI_SQL_RECORDED_EXIT_CODE"
    if [ "$classification_code" -ne 0 ]; then failed=1; fi
  done

  if [ "$any_logs" -eq 0 ]; then
    failed=1
    ci_mark_failure missing-sql-results ""
  fi

  if [ "$failed" -ne 0 ]; then
    ci_render_summary "FAIL"
    echo "FAIL: $CI_SUMMARY"
    exit 1
  fi

  ci_render_summary "PASS" || return 1
  echo "PASS: $CI_SUMMARY"
}

# Development selection delegates to the same native stage commands. This
# dispatcher executes one declared stage and creates no parallel command map.
ci_execute_selected_stage() (
  ci_set_default_build_jobs || return $?
  CI_SELECTED_STAGE="$1"
  NOVA_CI_ARTIFACT_RECEIPT="$2"
  CI_RUN_DIR="$3"
  CI_SUMMARY="$CI_RUN_DIR/summary.md"
  CI_STAGE_EXECUTED=false
  CI_COMMIT_SHA="${CI_COMMIT_SHA:-$(git -C "$REPO_ROOT" rev-parse HEAD)}"
  SKIP_CARGO_TEST=true
  ci_init_summary_state
  case "$CI_SELECTED_STAGE" in
    'workspace nextest and doctests')
      local batch=(python3 "$SCRIPT_DIR/test-run.py" batch --output "$CI_RUN_DIR/rust-stage")
      if [ -n "${NOVA_VERIFY_PREPARED:-}" ]; then batch+=(--prepared "$NOVA_VERIFY_PREPARED"); fi
      ci_stage_native_command "$CI_SELECTED_STAGE" "${batch[@]}"
      return $? ;;
    resource-api:loom) ci_stage_native_command "$CI_SELECTED_STAGE" bash "$SCRIPT_DIR/resource-api-model-checks.sh"; return $? ;;
    control-runtime:loom) ci_stage_native_command "$CI_SELECTED_STAGE" bash "$SCRIPT_DIR/control-runtime-model-checks.sh" --loom --output "$CI_RUN_DIR/control-runtime-models"; return $? ;;
    memory-model:loom) ci_stage_native_command "$CI_SELECTED_STAGE" bash "$SCRIPT_DIR/memory-model-checks.sh" --loom; return $? ;;
    memory-model:miri) ci_stage_native_command "$CI_SELECTED_STAGE" bash "$SCRIPT_DIR/memory-model-checks.sh" --miri; return $? ;;
    'functional default scenario selection')
      run_system_scenario_selection_stage ;;
    *) run_cargo_gates ;;
  esac
  [ "$CI_STAGE_EXECUTED" = true ] || { echo "error: stage has no native command: $CI_SELECTED_STAGE" >&2; return 2; }
)

main() {
  if [ "${1:-}" = --describe-stage ]; then
    [ "$#" -eq 4 ] || { echo "usage: local-full-ci.sh --describe-stage <name> <artifact-receipt> <output>" >&2; return 2; }
    CI_DESCRIBE_STAGE=true
    ci_execute_selected_stage "$2" "$3" "$4"
    return $?
  fi
  if [ "${1:-}" = --run-stage ]; then
    [ "$#" -eq 4 ] || { echo "usage: local-full-ci.sh --run-stage <name> <artifact-receipt> <output>" >&2; return 2; }
    ci_execute_selected_stage "$2" "$3" "$4"
    return $?
  fi
  if [ "${1:-}" = --list-stages ]; then [ "$#" -eq 1 ] || return 2; ci_list_stages; return 0; fi
  parse_args "$@"
  cd "$REPO_ROOT" || exit 1

  if [ -n "$CI_FROM_RUN_DIR" ]; then
    reclassify_existing_run || return $?
    return 0
  fi

  trap cleanup EXIT
  init_run_dir || return $?
  CI_REPORT_STEP=sql-validation
  validate_explicit_suites_early

  if [ "$CARGO_ONLY" = "true" ]; then
    CI_REPORT_STEP=engineering
    run_cargo_gates || return $?
    CI_RUN_REACHED_END=true
    ci_render_summary "RUNNING"
    return 0
  fi

  CI_REPORT_STEP=runtime-preparation
  prepare_runtime || return $?
  CI_REPORT_STEP=engineering
  run_cargo_gates || return $?
  if [ "$CI_SCOPE" = full ]; then
    CI_REPORT_STEP=models
    local model_exit=0
    (cd "$SCRIPT_DIR" && python3 -B -m verification.models "$CI_RUN_DIR" "$CI_COLLECT_ALL") >"$CI_RUN_DIR/models.log" 2>&1 || model_exit=$?
    if [ "$model_exit" -ne 0 ]; then
      ci_record_stage "full regression models" FAIL 0 "$CI_RUN_DIR/models.log"
      ci_mark_failure models "$CI_RUN_DIR/models.log"
      if [ "$model_exit" != 10 ] || [ "$CI_COLLECT_ALL" != true ]; then return "$model_exit"; fi
      CI_COLLECTION_RESULT=1
    else
      ci_record_stage "full regression models" PASS 0 "$CI_RUN_DIR/models.log"
    fi
  fi
  # System Scenarios run before the SQL suites so a topology, readiness,
  # restart, fault or cleanup break surfaces before the much longer SQL tier.
  # Most default scenarios use local warehouses. Target replacement owns an
  # isolated REST/S3 fixture through its original fixture owner.
  CI_REPORT_STEP=system-selection
  run_system_scenario_selection_stage || return $?
  CI_REPORT_STEP=system
  run_system_scenarios_stage || return $?
  if [ "$SQL_CLUSTER_MODE" = "cross-process" ]; then
    ci_record_stage "standalone" "SKIP" "0" ""
    ci_render_summary "RUNNING"
  fi
  CI_REPORT_STEP=sql-selection
  run_sql_suites || return $?
  if [ "$CI_SCOPE" = full ]; then
    ci_record_stage "explicit System coverage" "INCOMPLETE" 0 ""
    CI_RUN_REACHED_END=true
    return 1
  fi

  CI_RUN_REACHED_END=true
  if [ "$CI_COLLECT_ALL" = true ]; then
    CI_COLLECTION_REACHED_END=true
    if [ "$CI_COLLECTION_RESULT" -ne 0 ]; then
      ci_render_summary "FAIL"
      echo "Collection stages finished with raw failures or classification obligations; final status follows cleanup: $CI_SUMMARY"
      return "$CI_COLLECTION_RESULT"
    fi
  fi
  # Every normal run publishes its final status only after actual source-end
  # and cleanup; read-only dispatch paths return before installing this trap.
  ci_render_summary "RUNNING"
  return 0
}

if [ "${1:-}" != "--source-only" ]; then
  main "$@"
fi
