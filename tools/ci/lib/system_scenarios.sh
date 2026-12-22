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

ci_check_system_result() {
  (cd "$CI_INVOCATION_LIBRARY_DIR/.." && python3 -B -m verification.collection invocation "$1" "$2" \
    --run-id "${CI_RUN_DIR##*/}" --scope "${CI_SCOPE:-partial}" \
    --dispositions "${DISPOSITIONS_FILE:-$CI_INVOCATION_LIBRARY_DIR/../baselines/dispositions.json}")
}

ci_quarantined_failures() {
  python3 - "$1" <<'QUARANTINE'
import json, sys
facts = json.load(open(sys.argv[1]))
if not facts["all_failures_quarantined"]:
    sys.exit(1)
print("raw FAIL, quarantined " + ", ".join(
    unit + " (" + entry["reason"].replace("|", "/") + ")" for unit, entry in facts["quarantine"].items()))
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
  "$runner" --list-default >"$selection" || return $?
  [ -s "$selection" ] || { echo "error: scenario selection is empty" >&2; return 2; }
}

# Run every default registered scenario serially, one `--only` invocation each, and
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
    "$runner" --list-default >"$list_log" 2>&1 || list_code=$?
  fi
  if [ "$list_code" -ne 0 ]; then
    ci_record_system_scenario "<registry>" "FAIL" "0" "$list_log" "-"
    ci_mark_failure_tail "system scenario discovery failed" "$list_log"
    return "$list_code"
  fi

  while IFS= read -r scenario; do
    [ -n "$scenario" ] || continue
    scenarios+=("$scenario")
  done <"$list_log"

  if [ "${#scenarios[@]}" -eq 0 ]; then
    ci_record_system_scenario "<registry>" "FAIL" "0" "$list_log" "-"
    ci_mark_failure_tail "system scenario registry is empty" "$list_log"
    return 1
  fi

  python3 - "$CI_INVOCATION_LIBRARY_DIR" "$CI_RUN_DIR/selection.json" "${scenarios[@]}" <<'SELECTION'
import json, sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from identity_snapshot import atomic_json
path=Path(sys.argv[2])
value=json.loads(path.read_text()) if path.is_file() else {"schema":1,"units":[]}
for name in sys.argv[3:]:
    unit={"kind":"system-scenario","id":name,"mode":"default"}
    if unit not in value["units"]: value["units"].append(unit)
atomic_json(path,value)
SELECTION

  local slug
  local log_path
  local artifact_dir
  local start
  local code
  local duration

  for scenario in "${scenarios[@]}"; do
    slug="${scenario//\//-}"
    log_path="$CI_RUN_DIR/system/$slug.log"
    artifact_dir="$artifact_root/$slug"
    mkdir -p "$artifact_dir"

    start="$(ci_epoch)"
    local scenario_materials
    scenario_materials="$(python3 - "$artifact_dir" "$slug" <<'MATERIALS'
import json, sys
from pathlib import Path
invocation=Path(sys.argv[1])
root=invocation/sys.argv[2]
print(json.dumps({
    "system_invocation": str(invocation/'system-invocation.json'),
    "evidence": str(root/'scenario-evidence.json'),
    "effective_launch_config": str(root/'scenario-effective-launch-config.json'),
    "teardown": str(root/'scenario-teardown.json'),
}))
MATERIALS
)"
    local declaration_file="$CI_RUN_DIR/system/$slug.declaration.json" spec_file="$CI_RUN_DIR/system/$slug.inputs.json"
    local record
    "$runner" --list-declarations --only "$scenario" >"$declaration_file" || return $?
    python3 - "$declaration_file" "$spec_file" "$scenario" <<'INPUTS'
import json, sys
value=json.load(open(sys.argv[1]))
selected=[s for s in value['scenarios'] if s['name']==sys.argv[3]]
if len(selected)!=1: raise ValueError('scenario declaration must identify one selected scenario')
declaration=selected[0]['declaration']
with open(sys.argv[2], 'w') as stream:
    json.dump({'inputs':[], 'env_inputs':declaration['env_inputs'] or [], 'declaration':declaration, 'declared':declaration['env_inputs'] is not None},stream)
INPUTS
    local invocation_args=("$runner" --binary "$binary" --role-template-dir "$role_template_dir"
      --artifact-root "$artifact_dir" --cluster-size "$cluster_size" --timeout-secs "$timeout_secs" --only "$scenario")
    record="$(CI_INVOCATION_SPEC="$spec_file" ci_invocation_start system-scenario "$scenario" "${invocation_args[@]}")" || return $?
    code=0
    ci_run_logged "$log_path" "${invocation_args[@]}" || code=$?
    ci_invocation_finish "$record" "$code" "$log_path" "$scenario_materials" || return $?
    duration=$(($(ci_epoch) - start))
    local collection_safe=true
    mkdir -p "$CI_RUN_DIR/collection/system" || return 1
    if ! ci_check_system_result "${record%.started.json}.json" "$code" >"$CI_RUN_DIR/collection/system/$slug.json"; then
      collection_safe=false
    fi

    local allowance
    if [ "$code" -ne 0 ] && [ "$collection_safe" = true ] &&
       allowance="$(ci_quarantined_failures "$CI_RUN_DIR/collection/system/$slug.json")"; then
      ci_record_system_scenario "$scenario" "$allowance" "$duration" "$log_path" "$artifact_dir"
      continue
    fi
    if [ "$code" -ne 0 ]; then
      ci_record_system_scenario "$scenario" "FAIL" "$duration" "$log_path" "$artifact_dir"
      # The runner already printed the action history, process diagnostics and
      # an exact rerun command; preserve that tail verbatim rather than
      # rebuilding a second, weaker failure report here.
      ci_mark_failure_tail "system scenario $scenario failed" "$log_path"
      if [ "$collect" != true ] || [ "$collection_safe" != true ]; then return "$code"; fi
      [ "$first_failure" -ne 0 ] || first_failure="$code"
      continue
    fi

    if [ "$collection_safe" != true ]; then
      ci_record_system_scenario "$scenario" "FAIL" "$duration" "$log_path" "$artifact_dir"
      ci_mark_failure_tail "system scenario $scenario has incomplete collection facts" "$log_path"
      return 1
    fi
    ci_record_system_scenario "$scenario" "PASS" "$duration" "$log_path" "$artifact_dir"
    ci_render_summary "RUNNING"
  done

  CI_SYSTEM_COLLECTION_COMPLETE=true
  return "$first_failure"
}
