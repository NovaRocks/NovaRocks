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

CI_INVOCATION_LIBRARY_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$CI_INVOCATION_LIBRARY_DIR/build_capabilities.sh"

# Persist the invocation before launching, retaining the wrapped command's exit.
ci_invocation_start() {
  local kind="$1" name="$2"; shift 2
  local spec_args=() unit_args=()
  [ "$kind" = sql-suite ] || unit_args=(--unit "$kind:$name")
  [ -z "${CI_INVOCATION_SPEC:-}" ] || spec_args=(--spec "$CI_INVOCATION_SPEC")
  python3 "$CI_INVOCATION_LIBRARY_DIR/invocation_record.py" start \
    --root "$CI_RUN_DIR" --repo "$REPO_ROOT" --kind "$kind" --name "$name" \
    "${unit_args[@]}" "${spec_args[@]}" -- "$@"
}

ci_invocation_finish() {
  local record="$1" code="$2" log="$3" materials="$4"
  python3 "$CI_INVOCATION_LIBRARY_DIR/invocation_record.py" finish \
    --record "$record" --code "$code" --log "$log" --materials "$materials" >/dev/null
}

ci_run_bound_sql() (
  local record="$1"; shift
  local invocation_id="${record##*/}"
  export NOVA_VERIFY_RUN_ID="${NOVA_VERIFY_RUN_ID:-${CI_RUN_DIR##*/}}"
  export NOVA_VERIFY_ATTEMPT_ID="${NOVA_VERIFY_ATTEMPT_ID:-${CI_RUN_DIR##*/}}"
  export NOVA_VERIFY_INVOCATION_ID="${invocation_id%.started.json}"
  ci_run_logged "$@"
)

ci_run_recorded_logged() {
  local log="$1" kind="$2" name="$3" materials="$4"; shift 4
  local record code=0
  CI_LAST_INVOCATION_RECORD=""
  record="$(ci_invocation_start "$kind" "$name" "$@")" || return $?
  if [ "$kind" = sql-suite ]; then
    ci_run_bound_sql "$record" "$log" "$@" || code=$?
  else
    ci_run_logged "$log" "$@" || code=$?
  fi
  ci_invocation_finish "$record" "$code" "$log" "$materials" || return $?
  CI_LAST_INVOCATION_RECORD="${record%.started.json}.json"
  return "$code"
}

ci_quarantined_failures() {
  python3 - "$1" <<'QUARANTINE'
import json, sys
facts = json.load(open(sys.argv[1]))
if not facts["all_failures_quarantined"]:
    sys.exit(1)
print("raw FAIL, quarantined " + ", ".join(facts["quarantine"]))
QUARANTINE
}

# 1FE+NBE System Scenario stage.
#
# This file selects, invokes and reports. It deliberately owns no cluster
# behaviour: configuration rendering, process spawn, readiness, topology
# barriers, restart, fault injection, artifact retention and cleanup all belong
# to `novarocks-cluster-harness`, reached through the
# `novarocks-system-test-runner` frontend. Do not reimplement any of that here.

# The registry owns default selection. Publish only the selected names.
ci_select_system_scenarios() {
  local runner="$1" selection="$2"
  if [ -z "${CI_SELECTED_STAGE:-}" ] && [ "${CI_SCOPE:-partial}" != partial ]; then
    python3 -B "$CI_INVOCATION_LIBRARY_DIR/system_dispatch.py" select "$CI_RUN_DIR" "$CI_SCOPE" "$runner" "$selection"
    return $?
  fi
  "$runner" --list-default >"$selection" || return $?
  [ -s "$selection" ] || { echo "error: scenario selection is empty" >&2; return 2; }
}

# Run every selected scenario serially, one `--only` invocation each, and
# record an independent summary row per scenario.
#
# Default: return on the first failure. Explicit collection may continue after
# fully observed, safely cleaned-up native failures; raw results remain unchanged.
# This function never exits the shell itself.
ci_run_system_scenarios() {
  local runner="$1"
  local binary="$2"
  local role_template_dir="$3"
  local artifact_root="$4"
  local cluster_size="$5"
  local timeout_secs="$6"
  local selection="${7:-}"
  local first_failure=0 collect=false
  CI_SYSTEM_COLLECTION_COMPLETE=false
  case "${8:-fail-fast}" in
    fail-fast) ;;
    collect-all) collect=true ;;
    *) echo "error: unknown scenario failure policy" >&2; return 2 ;;
  esac

  local scenarios=()
  local scenario
  local list_log="$CI_RUN_DIR/system/list.log"

  mkdir -p "$CI_RUN_DIR/system" "$artifact_root"

  local list_code=0
  if [ -n "$selection" ]; then
    cp "$selection" "$list_log" || return $?
  else
    ci_select_system_scenarios "$runner" "$list_log" || list_code=$?
  fi
  if [ "$list_code" -ne 0 ]; then
    ci_record_system_scenario "<registry>" "FAIL" "0" "$list_log" "-"
    ci_mark_failure system-discovery "$list_log"
    return "$list_code"
  fi

  while IFS= read -r scenario; do
    [ -n "$scenario" ] || continue
    scenarios+=("$scenario")
  done <"$list_log"

  if [ "${#scenarios[@]}" -eq 0 ]; then
    ci_record_system_scenario "<registry>" "FAIL" "0" "$list_log" "-"
    ci_mark_failure empty-system-selection "$list_log"
    return 1
  fi

  local dispatch="$CI_INVOCATION_LIBRARY_DIR/system_dispatch.py"
  local prepare_log="$CI_RUN_DIR/system/preflight.log"
  if ! python3 -B "$dispatch" prepare "$CI_RUN_DIR" "${CI_SCOPE:-partial}" "$list_log" \
      "$runner" "$binary" "$role_template_dir" "$cluster_size" "$timeout_secs" "$artifact_root" >"$prepare_log" 2>&1; then
    ci_record_system_scenario "<preflight>" "FAIL" "0" "$prepare_log" "-"
    ci_mark_failure system-preflight "$prepare_log"
    return 1
  fi

  local slug
  local log_path
  local artifact_dir
  local start
  local code
  local duration

  for scenario in "${scenarios[@]}"; do
    CI_REPORT_MEMBER="$scenario"
    slug="${scenario//\//-}"
    log_path="$CI_RUN_DIR/system/$slug.log"
    artifact_dir="$artifact_root/$slug"
    start="$(ci_epoch)"
    local collection_safe
    code=0
    collection_safe="$(python3 -B "$dispatch" invoke "$CI_RUN_DIR" "$REPO_ROOT" "$scenario" \
      "${DISPOSITIONS_FILE:-$CI_INVOCATION_LIBRARY_DIR/../baselines/dispositions.json}")" || code=$?
    duration=$(($(ci_epoch) - start))

    local allowance
    if [ "$code" -ne 0 ] && [ "$collection_safe" = true ] &&
       allowance="$(ci_quarantined_failures "$CI_RUN_DIR/collection/system/$slug.json")"; then
      ci_record_system_scenario "$scenario" "$allowance" "$duration" "$log_path" "$artifact_dir"
      continue
    fi
    if [ "$code" -ne 0 ]; then
      ci_record_system_scenario "$scenario" "FAIL" "$duration" "$log_path" "$artifact_dir"
      ci_mark_failure system-exit "$log_path"
      if [ "$collect" != true ] || [ "$collection_safe" != true ]; then return "$code"; fi
      [ "$first_failure" -ne 0 ] || first_failure="$code"
      continue
    fi

    if [ "$collection_safe" != true ]; then
      ci_record_system_scenario "$scenario" "FAIL" "$duration" "$log_path" "$artifact_dir"
      ci_mark_failure system-incomplete "$log_path"
      return 1
    fi
    ci_record_system_scenario "$scenario" "PASS" "$duration" "$log_path" "$artifact_dir"
    ci_render_summary "RUNNING"
  done

  python3 -B "$dispatch" finish "$CI_RUN_DIR" || return 1
  CI_REPORT_MEMBER=""
  CI_SYSTEM_COLLECTION_COMPLETE=true
  return "$first_failure"
}
