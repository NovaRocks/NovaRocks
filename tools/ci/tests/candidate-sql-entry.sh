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
# Called only by candidate-sql.py, with private generated inputs and a Docker double.
set -euo pipefail
destination=$1
declarations=$2
focus=$3
shift 3
source tools/ci/local-full-ci.sh --source-only
mktemp() {
  case "${2:-}" in
    "$REPO_ROOT"/logs/ci-full/*) mkdir "$destination" && printf '%s\n' "$destination" ;;
    *) command mktemp "$@" ;;
  esac
}
prepare_local_fixture() { :; }
run_cargo_gates() {
  # System and model stages are outside this SQL-only check.
  cp "$declarations" "$CI_RUN_DIR/declarations.json"
  echo 'Controlled SQL dispatch. No product results.' > "$CI_RUN_DIR/CONTROLLED"
}
run_system_scenario_selection_stage() {
  [ "$NOVAROCKS_SQL_TEST_CONFIG" = "$ORIGINAL_CONFIG" ] && [ "$SYSTEM_SCENARIO_CLUSTER_SIZE" = 3 ]
}
run_system_scenarios_stage() { run_system_scenario_selection_stage; }
if [ -n "$focus" ]; then
  # Target the reset/authorization branch without first executing other suites.
  ci_discover_sql_suites() { printf '%s\n' "$focus"; }
fi
python3() {
  case "${3:-}" in
    verification.models|verification.collection) echo '{}'; return 0 ;;
  esac
  command python3 "$@"
}
ci_run_bound_sql() {
  local record="$1" log="$2"
  shift 2
  printf '%s\n' "$@" > "$log"
  echo product-double >> "$OPERATIONS"
}
ci_classify_sql_results() {
  CI_SQL_RESULT_STATUS=PASS
  CI_SQL_RECORDED_EXIT_CODE=0
}
main "$@"
