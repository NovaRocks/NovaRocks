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


ci_now_utc() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

ci_epoch() {
  date +%s
}

ci_init_summary_state() {
  CI_STARTED_AT="$(ci_now_utc)"
  CI_STARTED_EPOCH="$(ci_epoch)"
  CI_STAGE_ROWS=""
  CI_SQL_ROWS=""
  CI_SYSTEM_ROWS=""
  CI_KNOWN_FAILURE_ROWS=""
  CI_FIRST_ERROR=""
  CI_FIRST_LOG=""
  CI_REPORT_STEP="initialization"
  CI_REPORT_MEMBER=""
  CI_REPORT_ISSUE=""
  CI_REPO_PATH=""
  CI_BRANCH_NAME=""
  CI_COMMIT_SHA=""
  CI_RUNTIME_CONFIG=""
  CI_SQL_CONFIG=""
  CI_TRINO_PORT=""
}

ci_set_repo_context() {
  CI_REPO_PATH="$1"
  CI_BRANCH_NAME="$2"
  CI_COMMIT_SHA="$3"
}

ci_set_runtime_context() {
  CI_RUNTIME_CONFIG="$1"
  CI_SQL_CONFIG="$2"
  CI_TRINO_PORT="$3"
}

ci_rel_log() {
  local log_path="$1"
  if [ -z "$log_path" ]; then
    printf "-"
    return 0
  fi

  case "$log_path" in
    "$CI_RUN_DIR"/*)
      printf "%s" "${log_path#"$CI_RUN_DIR"/}"
      ;;
    *)
      printf "%s" "external"
      ;;
  esac
}

ci_record_stage() {
  local name="$1"
  local status="$2"
  local duration="$3"
  local log_path="$4"
  local rel_log
  rel_log="$(ci_rel_log "$log_path")"
  CI_STAGE_ROWS="${CI_STAGE_ROWS}| ${name} | ${status} | ${duration}s | ${rel_log} |
"
}

ci_record_sql_suite() {
  local suite="$1"
  local suite_status="$2"
  local duration="$3"
  local log_path="$4"
  local rel_log
  rel_log="$(ci_rel_log "$log_path")"
  CI_SQL_ROWS="${CI_SQL_ROWS}| ${suite} | ${suite_status} | ${duration}s | ${rel_log} | ${5:-unknown} |
"
}

ci_record_system_scenario() {
  local scenario="$1"
  local status="$2"
  local duration="$3"
  local log_path="$4"
  local artifact_path="$5"
  local rel_log
  local rel_artifact
  rel_log="$(ci_rel_log "$log_path")"
  rel_artifact="$(ci_rel_log "$artifact_path")"
  CI_SYSTEM_ROWS="${CI_SYSTEM_ROWS}| ${scenario} | ${status} | ${duration}s | ${rel_log} | ${rel_artifact} |
"
}

ci_record_sql_classification() {
  local suite="$1"
  local case_name="$2"
  local status="$3"
  local error_code="$4"
  [[ "$error_code" =~ ^[A-Za-z0-9_.+-]+$ ]] || error_code="-"
  CI_KNOWN_FAILURE_ROWS="${CI_KNOWN_FAILURE_ROWS}| ${suite} | ${case_name} | ${status} | ${error_code} |
"
}

ci_mark_failure() {
  [ -z "$CI_FIRST_ERROR" ] || return 0
  CI_FIRST_ERROR="$1"
  CI_FIRST_LOG="$(ci_rel_log "$2")"
}

ci_render_summary() {
  local status="$1"
  local finished_at
  local finished_epoch
  local duration
  local system_size="${SYSTEM_SCENARIO_CLUSTER_SIZE:-unknown}"
  [[ "$system_size" =~ ^[0-9]+$ ]] || system_size=unknown

  finished_at="$(ci_now_utc)"
  finished_epoch="$(ci_epoch)"
  duration=$((finished_epoch - CI_STARTED_EPOCH))

  {
    if [ -n "${CI_FROM_RUN_DIR:-}" ]; then
      printf "# SQL-only reclassification\n\n"
      printf -- "- Original directory: %s\n- Original commit: %s\n- Original scope: %s\n" "$CI_FROM_RUN_DIR" "$CI_ORIGINAL_COMMIT" "${CI_ORIGINAL_SCOPE:-unknown}"
      printf -- "- Classification policy: default SQL (%s)\n" "$DISPOSITIONS_FILE"
    else
      printf "# NovaRocks manual verification\n\n"
      printf -- "- Scope: %s\n- Collect all: %s\n" "${CI_SCOPE:-partial}" "${CI_COLLECT_ALL:-false}"
      if [ "${CARGO_ONLY:-false}" != true ]; then
        printf -- "- SQL: %s, %s BE, profile %s; System: %s BE\n" "${SQL_CLUSTER_MODE:-unknown}" "${SQL_CLUSTER_SIZE:-unknown}" "${SQL_CLUSTER_LAUNCH_PROFILE:-native}" "$system_size"
      fi
      if [ "${CI_SCOPE:-}" = full ]; then
        printf -- "- SQL config explicitly supplied: %s\n" "${SQL_CONFIG_EXPLICIT:-false}"
        printf -- "- INCOMPLETE: explicit System selection\n"
      fi
    fi
    printf -- "- Status: %s\n" "$status"
    printf -- "- Started at: %s\n" "$CI_STARTED_AT"
    printf -- "- Finished at: %s\n" "$finished_at"
    printf -- "- Duration: %ss\n" "$duration"
    printf -- "- Commit: %s\n" "$CI_COMMIT_SHA"
    if [[ "$CI_TRINO_PORT" =~ ^[0-9]+$ ]]; then
      printf -- "- Trino port: %s\n" "$CI_TRINO_PORT"
    fi
    printf "\n"
    if [ -n "$CI_FIRST_ERROR" ]; then
      printf -- "- First reported error: %s (%s)\n\n" "$CI_FIRST_ERROR" "$CI_FIRST_LOG"
    fi

    if [ -z "${CI_FROM_RUN_DIR:-}" ]; then
      printf "## Stages\n\n"
      printf "| Stage | Status | Duration | Log |\n"
      printf "| --- | --- | --- | --- |\n"
      if [ -n "$CI_STAGE_ROWS" ]; then
        printf "%s" "$CI_STAGE_ROWS"
      fi
      printf "\n"

      printf "## System Scenarios\n\n"
      printf "| Scenario | Status | Duration | Log | Artifact |\n"
      printf "| --- | --- | --- | --- | --- |\n"
      if [ -n "$CI_SYSTEM_ROWS" ]; then
        printf "%s" "$CI_SYSTEM_ROWS"
      fi
      printf "\n"

    fi
    printf "## SQL Suites\n\n"
    printf "| Suite | Status | Duration | Log | Native exit |\n"
    printf "| --- | --- | --- | --- | --- |\n"
    if [ -n "$CI_SQL_ROWS" ]; then
      printf "%s" "$CI_SQL_ROWS"
    fi
    printf "\n"

    if [ -n "$CI_KNOWN_FAILURE_ROWS" ]; then
      printf "## SQL Failure Classification\n\n"
      printf "| Suite | Case | Status | Error Code |\n"
      printf "| --- | --- | --- | --- |\n"
      printf "%s" "$CI_KNOWN_FAILURE_ROWS"
      printf "\n"
    fi

  } >"$CI_SUMMARY"
}

# Run on the manual path only. Keep command lines, environment, diagnostics and
# configuration in their native files. Unknown inputs are never re-enumerated.
ci_record_request() {
  (cd "$SCRIPT_DIR" && python3 -B - "$CI_RUN_DIR" "$CI_STARTED_AT" "$CI_SCOPE" \
    "$CI_COLLECT_ALL" "$CARGO_ONLY" "$SKIP_SYSTEM_SCENARIOS" "$SKIP_CARGO_TEST" \
    "$ALL_DISCOVERED_REQUESTED" "$CI_TIER" "$SQL_CLUSTER_MODE" "$SQL_CLUSTER_SIZE" \
    "$SQL_CLUSTER_LAUNCH_PROFILE" "$SYSTEM_SCENARIO_CLUSTER_SIZE" "$RESET_EXCLUSIVE_FIXTURE" \
    "${SQL_CONFIG_EXPLICIT:-false}" \
    ${REQUESTED_SUITES[@]+"${REQUESTED_SUITES[@]}"} <<'REQUEST'
from pathlib import Path
import re
import sys
from verification.record import write_record

(root, start, scope, collect, cargo_only, skip_system, skip_tests, all_suites,
 tier, mode, size, profile, system_size, reset, sql_config, *suites) = sys.argv[1:]
write_record(Path(root) / 'request.json', dict(
    schema=1, started_at=start, scope=scope, collect_all=collect == 'true',
    connected=dict(sql=True, system=False), sql_config_explicit=sql_config == 'true',
    cargo_only=cargo_only == 'true', skip_system=skip_system == 'true',
    skip_cargo_test=skip_tests == 'true', all_discovered=all_suites == 'true',
    tier=tier, reset_exclusive_fixture=reset == 'true',
    suites=[name if re.fullmatch(r'[a-zA-Z0-9_.+-]+', name) else '<invalid>' for name in suites],
    topology=dict(sql_mode=mode, sql_size=int(size),
                  sql_profile=profile if profile in ("fault-scenario", "performance") else None,
                  system_size=int(system_size) if system_size.isdecimal() else None)))
REQUEST
  )
}

ci_record_outcome() {
  (cd "$SCRIPT_DIR" && python3 -B - "$CI_RUN_DIR" "$(ci_now_utc)" "$CI_REPORT_STEP" \
    "$CI_REPORT_MEMBER" "$CI_FIRST_ERROR" "$CI_FIRST_LOG" "$CI_REPORT_ISSUE" \
    "$CI_RUN_REACHED_END" "$CI_COLLECTION_REACHED_END" "$CI_SCOPE" "$CI_COLLECT_ALL" "$@" <<'OUTCOME'
from pathlib import Path
import sys
from verification.record import write_record

(root, end, step, member, first, log, issue, reached, collected, scope, collect,
 status, source, stop, summary, collection) = sys.argv[1:]
reason = step
if int(collection) or int(summary):
    reason = 'persistence'
elif int(stop) or int(source):
    reason = 'finalization'
elif reached == 'true':
    reason = ('explicit-coverage-unconnected' if scope == 'full' else
              'collection-finished' if collect == 'true' else 'finished')
write_record(Path(root) / 'outcome.json', dict(
    schema=1, ended_at=end, status=int(status), stop=reason, last_step=step,
    member=member or None, first_error=first or None, first_log=log or None,
    report_issue=issue or None, run_reached_end=reached == 'true',
    collection_reached_end=collected == 'true', summary_write_exit=int(summary),
    collection_write_exit=int(collection) if collect == 'true' else None,
    cleanup=dict(source_end_exit=int(source), server_stop_exit=int(stop)),
    invocation_exit='caller-must-observe'))
OUTCOME
  )
}

ci_publish_coverage() {
  local fragment combined
  if [ -n "$CI_REPORT_ISSUE" ]; then
    echo "warning: incomplete coverage input ($CI_REPORT_ISSUE)" >&2
    printf '\nIncomplete coverage input (%s).\n' "$CI_REPORT_ISSUE" >>"$CI_SUMMARY" || true
  fi
  ci_record_outcome "$@" || return 1
  fragment="$(cd "$SCRIPT_DIR" && python3 -B -m verification.regression_report "$CI_RUN_DIR")" || return 1
  combined="$(mktemp "$CI_RUN_DIR/.summary-XXXXXXXX")" || return 1
  # The required summary and original verdict are durable before enrichment.
  # Keep the original header first for --from and place coverage before tables.
  printf '%s\n' "$fragment" | python3 -B -c '
from pathlib import Path
import sys
header, separator, tables = Path(sys.argv[1]).read_text().partition("## ")
print(header + sys.stdin.read() + "\n" + separator + tables, end="")
' "$CI_SUMMARY" >"$combined" && mv "$combined" "$CI_SUMMARY"
}
