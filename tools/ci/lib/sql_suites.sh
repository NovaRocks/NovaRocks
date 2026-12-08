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
