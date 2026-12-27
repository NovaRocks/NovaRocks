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

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/build_capabilities.sh"


ci_discover_sql_suites() {
  local repo_root="$1"
  local selection_group="${3:-}"
  local -a selection_args=()
  selection_args=(--suite all)
  if [ "${2:-all}" = all ]; then
    selection_args+=(--include-explicit)
  fi
  if [ -n "$selection_group" ]; then
    selection_args+=(--selection-group "$selection_group")
  fi

  local runner
  runner="$(ci_bound_binary novarocks-sql-test)" || return $?
  "$runner" --list-suites "${selection_args[@]}"
}

ci_suite_exists() {
  local repo_root="$1"
  local suite="$2"

  case "$suite" in
    *[!A-Za-z0-9_.+-]*|""|"."|"..")
      return 1
      ;;
  esac

  [ -d "$repo_root/tests/sql/correctness/$suite/sql" ]
}

# Dedicated CI owns the exclusive project. The native member list uses the
# same selection as the following invocation, independently of launch batches.
ci_maybe_reset_exclusive_fixture() {
  local enabled="$1" runner="$2" root="$3" declarations="$4"
  shift 4
  [ "$enabled" = true ] || return 0
  "$runner" "$@" --list-declarations >"$declarations" || return $?
  local needs_reset
  needs_reset="$(python3 - "$declarations" <<'PY'
import json
import sys

with open(sys.argv[1]) as source:
    declarations = json.load(source)
if declarations["schema"] != 1:
    raise SystemExit("unsupported native SQL declarations schema")
print(any(case["conditions"].get("rest_isolation") == "mv"
          for suite in declarations["suites"] for case in suite["cases"]))
PY
)" || return $?
  [ "$needs_reset" = True ] || return 0

  ci_reset_exclusive_project "$root" "$root/docker/iceberg-rest/runtime/local/compose-exclusive.env"
}

# --reset-exclusive-fixture asserts that the caller holds the dedicated window.
# The native preflight checks the selected project before any Compose mutation.
ci_preflight_exclusive_reset() {
  local reset="$1" root="$2" binding="$3" compose_env
  shift 3
  [ "$reset" = true ] || return 0
  "$@" --check-run-inputs || return $?
  compose_env="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["exclusive"]["compose_env"])' "$binding")" || return $?
  ci_reset_exclusive_project "$root" "$compose_env"
}

# Services to start by name. The default scope has no Spark consumer and does
# not provision its image; naming nothing starts the whole project.
ci_fixture_services() {
  [ "${CI_SCOPE:-}" != default ] || echo rest rest-mv
}

ci_reset_exclusive_project() {
  local fixture_dir="$1/docker/iceberg-rest"
  local -a compose=(docker compose --env-file "$2"
    -p nr-fixture-exclusive -f "$fixture_dir/compose-exclusive.yml")
  "${compose[@]}" down -v && "${compose[@]}" up -d --wait $(ci_fixture_services)
}
