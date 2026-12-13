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

# A client of the selected, already-running Compose project.
spark_fixture_load() {
    local workspace env_file
    workspace="$(cd "${NOVAROCKS_WORKSPACE_ROOT:-$SCRIPT_DIR/../..}" && pwd)"
    env_file="${NOVA_ENV_REST_ENV_FILE:-$workspace/docker/iceberg-rest/runtime/local/env.sh}"
    if [[ ! -f "$env_file" ]]; then
        printf 'Spark fixture configuration does not exist: %s\n' "$env_file" >&2
        return 1
    fi
    # shellcheck disable=SC1090
    source "$env_file"
    : "${NOVA_ENV_COMPOSE_ENV:?missing selected Compose environment}"
    : "${NOVA_ENV_COMPOSE_PROJECT:?missing selected Compose project}"
    : "${NOVA_ENV_COMPOSE_FILE:?missing selected Compose file}"
    compose=(docker compose --env-file "$NOVA_ENV_COMPOSE_ENV" -p "$NOVA_ENV_COMPOSE_PROJECT" -f "$NOVA_ENV_COMPOSE_FILE")
    if [[ ! -f "${NOVAROCKS_SPARK_DEFAULTS:-}" ]]; then
        printf 'Spark defaults file does not exist: %s\n' "${NOVAROCKS_SPARK_DEFAULTS:-}" >&2
        return 1
    fi
    extra_defaults=()
    if [[ -n "${NOVAROCKS_SPARK_EXTRA_DEFAULTS:-}" ]]; then
        local input
        IFS=: read -r -a extra_defaults <<< "$NOVAROCKS_SPARK_EXTRA_DEFAULTS"
        for input in "${extra_defaults[@]}"; do
            if [[ ! -f "$input" ]]; then
                printf 'Spark extra defaults file does not exist: %s\n' "$input" >&2
                return 1
            fi
        done
    fi
}

spark_fixture_open_input() {
    if [[ ! -f "$1" ]]; then
        printf 'Spark input file does not exist: %s\n' "$1" >&2
        return 1
    fi
    spark_fixture_tmp="$("${compose[@]}" exec -T spark mktemp -d /tmp/novarocks-spark.XXXXXXXX)"
    if [[ ! "$spark_fixture_tmp" =~ ^/tmp/novarocks-spark\.[[:alnum:]]+$ ]]; then
        echo "Spark did not return its created input directory" >&2
        return 1
    fi
    trap spark_fixture_close_input EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    {
        cat "$NOVAROCKS_SPARK_DEFAULTS"
        if [[ -n "${NOVAROCKS_SPARK_EXTRA_DEFAULTS:-}" ]]; then
            local input
            for input in "${extra_defaults[@]}"; do
                printf '\n'
                cat "$input"
            done
        fi
    } | "${compose[@]}" exec -T spark /bin/bash -ec 'cat > "$1/spark-defaults.conf"' spark-input "$spark_fixture_tmp"
}

spark_fixture_close_input() {
    local primary=$? cleanup=0
    trap - EXIT INT TERM
    "${compose[@]}" exec -T spark rm -rf -- "$spark_fixture_tmp" || cleanup=$?
    if (( cleanup != 0 )); then
        printf 'Spark input directory cleanup failed with exit %s for %s\n' "$cleanup" "$spark_fixture_tmp" >&2
    fi
    (( primary == 0 )) || exit "$primary"
    exit "$cleanup"
}
