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
set -euo pipefail
destination=$1
shift
source tools/ci/local-full-ci.sh --source-only
mktemp() {
  case "${2:-}" in
    "$REPO_ROOT"/logs/ci-full/*) mkdir "$destination" && printf '%s\n' "$destination" ;;
    *) command mktemp "$@" ;;
  esac
}
prepare_runtime() { :; }
run_cargo_gates() {
  cp "$CONTROLLED/declarations.json" "$CI_RUN_DIR/"
  cp -R "$CONTROLLED/inventory" "$CI_RUN_DIR/"
  echo 'Controlled System dispatch. No product results.' > "$CI_RUN_DIR/CONTROLLED"
}
ci_bound_binary() {
  case "$1" in
    novarocks-system-tests) echo "$CONTROLLED/runner" ;;
    novarocks) echo "$CONTROLLED/unused" ;;
    *) return 2 ;;
  esac
}
run_sql_suites() { [ "$FAULT" != sql ]; }
python3() {
  if [ "${3:-}" = verification.models ]; then
    [ "$FAULT" != model ]
    return
  fi
  command python3 "$@"
}
main "$@"
