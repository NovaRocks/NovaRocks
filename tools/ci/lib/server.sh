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


CI_SERVER_PID=""
CI_SERVER_PORT=""
CI_SERVER_HTTP_PORT=""
CI_SERVER_INSTALLATION_ID=""
CI_SERVER_PROCESS_ID=""
CI_EXTERNAL_PREPARED=""
CI_EXTERNAL_PROOF=""
CI_EXTERNAL_RUN_CONTEXT=""
CI_EXTERNAL_ENV_FILE=""
CI_EXTERNAL_STOP_FAILED=0

ci_novarocks_binary_path() {
  local cargo_profile="${1:-dev}"

  ci_bound_binary novarocks
}

ci_start_all_in_one_server() {
  local coordinator_etc_dir="$1"
  local worker_etc_dir="$2"
  local log_path="$3"
  local timeout_seconds="$4"
  local cargo_profile="${5:-dev}"
  local binary_path marker
  local i

  [ -z "$CI_SERVER_PID" ] || return 1
  binary_path="$(ci_novarocks_binary_path "$cargo_profile")" || return

  (
    printf "+ NO_PROXY=127.0.0.1,localhost %q all-in-one --coordinator-etc-dir %q --worker-etc-dir %q\n" \
      "$binary_path" \
      "$coordinator_etc_dir" \
      "$worker_etc_dir"
    export NO_PROXY=127.0.0.1,localhost
    exec "$binary_path" all-in-one \
        --coordinator-etc-dir "$coordinator_etc_dir" \
        --worker-etc-dir "$worker_etc_dir"
  ) >"$log_path" 2>&1 &
  CI_SERVER_PID=$!

  i=0
  while [ "$i" -lt "$timeout_seconds" ]; do
    if marker="$(ci_read_all_in_one_ready "$log_path" "$CI_SERVER_PID")" \
        && kill -0 "$CI_SERVER_PID" 2>/dev/null; then
      read -r CI_SERVER_PORT CI_SERVER_HTTP_PORT CI_SERVER_INSTALLATION_ID CI_SERVER_PROCESS_ID <<<"$marker"
      return 0
    fi

    if ! kill -0 "$CI_SERVER_PID" 2>/dev/null; then
      wait "$CI_SERVER_PID" 2>/dev/null || true
      CI_SERVER_PID=""
      return 1
    fi

    sleep 1
    i=$((i + 1))
  done

  if kill -0 "$CI_SERVER_PID" 2>/dev/null; then
    ci_stop_all_in_one_server || return $?
  fi
  CI_SERVER_PID=""
  return 2
}

ci_read_all_in_one_ready() {
  python3 - "$1" "$2" <<'PYTHON'
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

log, expected_pid = Path(sys.argv[1]), sys.argv[2]
marker = "NOVAROCKS_READY "
roles = {}
common = {"role", "pid", "http_port", "node_id", "environment", "process_id"}
ports_by_role = {"coordinator": ("trino_port",), "worker": ("grpc_port", "control_grpc_port")}
uuid7 = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

with log.open(errors="replace") as handle:
    for line in handle:
        if not line.startswith(marker) or not line.endswith("\n"):
            continue
        fields = {}
        for token in line[len(marker):].split():
            key, separator, value = token.partition("=")
            if not separator or not value or key in fields:
                raise SystemExit(1)
            fields[key] = value
        role = fields.get("role")
        if fields.get("pid") != expected_pid:
            continue
        ports = ports_by_role.get(role)
        if ports is None or role in roles:
            raise SystemExit(1)
        required = common | set(ports)
        if role == "worker":
            required |= {"advertise_host", "control_endpoint"}
        if not required.issubset(fields) or not uuid7.fullmatch(fields["process_id"]):
            raise SystemExit(1)
        for key in (*ports, "http_port"):
            port = fields[key]
            if not re.fullmatch(r"[0-9]{1,5}", port) or not 0 < int(port) <= 65535:
                raise SystemExit(1)
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", fields["node_id"]):
            raise SystemExit(1)
        if not re.fullmatch(r"[a-z0-9_]+", fields["environment"]):
            raise SystemExit(1)
        if role == "worker":
            try:
                endpoint = urlsplit("//" + fields["control_endpoint"])
                if (not endpoint.port or not endpoint.hostname or endpoint.path or
                        endpoint.query or endpoint.fragment or endpoint.username is not None or
                        endpoint.hostname != fields["advertise_host"].strip("[]").lower()):
                    raise SystemExit(1)
            except ValueError:
                raise SystemExit(1)
        roles[role] = fields

if roles.keys() != ports_by_role.keys() or roles["coordinator"]["process_id"] == roles["worker"]["process_id"]:
    raise SystemExit(1)
coordinator = roles["coordinator"]
print(*(coordinator[key] for key in ("trino_port", "http_port", "node_id", "process_id")))
PYTHON
}

ci_stop_all_in_one_server() {
  local code=0
  if [ -n "$CI_SERVER_PID" ]; then
    if kill -0 "$CI_SERVER_PID" 2>/dev/null; then
      kill -TERM "$CI_SERVER_PID" 2>/dev/null || true
    fi
    wait "$CI_SERVER_PID" || code=$?
  fi
  CI_SERVER_PID=""
  CI_SERVER_PORT=""
  CI_SERVER_HTTP_PORT=""
  CI_SERVER_INSTALLATION_ID=""
  CI_SERVER_PROCESS_ID=""
  return "$code"
}

ci_external_sql_launch_proof() {
  local prepared="$1" proof="$2" host="$3" port="$4" pid="$5" http_port="$6" installation_id="$7" process_id="$8"
  python3 - "$prepared" "$proof" "$host" "$port" "$pid" "$http_port" "$installation_id" "$process_id" <<'PY'
import http.client
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit

prepared = Path(sys.argv[1]).resolve(strict=True)
proof = Path(sys.argv[2])
host, port, pid = sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
main_http_port, installation_id, process_id = int(sys.argv[6]), sys.argv[7], sys.argv[8]
run = json.loads(prepared.read_text())["run_context"]
remaining = run["deadline_unix_ms"] / 1000 - run["cleanup_grace_seconds"] - time.time()
deadline = time.monotonic() + min(15, remaining)
origin = ("http", host, port)
headers = {"X-Trino-User": "root"}
rows = []
path, method, body, ordinal = "/v1/statement", "POST", "SELECT node_id FROM system.runtime.nodes WHERE coordinator", 0
while True:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise SystemExit("launcher coordinator probe expired before its terminal page")
    os.kill(pid, 0)
    conn = http.client.HTTPConnection(host, port, timeout=remaining)
    try:
        conn.request(method, path, body=body, headers=headers)
        response = conn.getresponse()
        raw = response.read()
        proof.with_name(f"coordinator-page-{ordinal:04d}.json").write_bytes(raw)
        if response.status != 200:
            raise SystemExit(f"launcher coordinator probe returned HTTP {response.status}")
    finally:
        conn.close()
    page = json.loads(raw)
    if "error" in page:
        raise SystemExit("launcher coordinator probe returned a Trino statement error")
    rows.extend(page.get("data", []))
    next_uri = page.get("nextUri")
    if next_uri is None:
        break
    parsed = urlsplit(next_uri)
    if ((parsed.scheme, parsed.hostname, parsed.port if parsed.port is not None else 80) != origin
            or parsed.username or parsed.password or parsed.fragment):
        raise SystemExit("launcher coordinator probe changed endpoint")
    path, method, body = parsed.path + ("?" + parsed.query if parsed.query else ""), "GET", None
    ordinal += 1
if len(rows) != 1 or len(rows[0]) != 1 or not isinstance(rows[0][0], str) or not rows[0][0]:
    raise SystemExit("launcher coordinator probe did not return one node ID")
if rows[0][0] != installation_id:
    raise SystemExit("SQL coordinator installation ID differs from the READY node ID")
remaining = deadline - time.monotonic()
if remaining <= 0:
    raise SystemExit("launcher cluster identity probe expired")
conn = http.client.HTTPConnection(host, port, timeout=remaining)
try:
    conn.request("GET", "/novarocks/v1/cluster", headers=headers)
    response = conn.getresponse()
    raw = response.read()
    proof.with_name("coordinator-cluster.json").write_bytes(raw)
    if response.status != 200:
        raise SystemExit(f"launcher cluster identity probe returned HTTP {response.status}")
finally:
    conn.close()
cluster = json.loads(raw)
if cluster.get("schema_version") != 5:
    raise SystemExit("unsupported launcher cluster identity schema")
observed = cluster.get("coordinator")
if not isinstance(observed, dict) or observed.get("node_id") != installation_id or observed.get("process_id") != process_id:
    raise SystemExit("launcher cluster identity differs from the READY coordinator")
os.kill(pid, 0)
with proof.open("x") as output:
    json.dump(dict(version=1, scheme="http", prepared=str(prepared), host=host, port=port, pid=pid,
                   node_id=installation_id, main_http_port=main_http_port, process_id=process_id), output)
    output.write("\n")
PY
}

ci_external_role_directory() {
  python3 - "$1" "$2" <<'PYTHON'
import json
import sys

with open(sys.argv[1]) as source:
    prepared = json.load(source)
role = sys.argv[2]
if prepared.get("version") != 5 or role not in ("coordinator", "worker"):
    raise SystemExit("unsupported external fixture role preparation")
index = 0 if role == "worker" else None
[directory] = [item["etc_dir"] for item in prepared["roles"]
               if item["role"] == role and item["worker_index"] == index]
print(directory)
PYTHON
}

# A launcher owns one runner invocation and keeps the observed process until its exit.
ci_start_external_sql_fixture() {
  local directory="$1" runner="$2" coordinator_etc_dir="$3" worker_etc_dir="$4" fixture_env="$5"
  shift 5
  local generated_coordinator generated_worker startup_seconds code=0
  [ -z "$CI_SERVER_PID" ] && [ -z "$CI_EXTERNAL_PREPARED" ] || return 1
  (umask 077; mkdir "$directory") || return
  (
    unset NOVA_FIXTURE_RUN_CONTEXT NOVA_FIXTURE_RUN_STORAGE
    "$runner" "$@" --prepare-fixture-catalogs "$directory" --external-coordinator-etc-dir "$coordinator_etc_dir" --external-worker-etc-dir "$worker_etc_dir"
  ) >"$directory/prepare.log" 2>&1 || return $?
  CI_EXTERNAL_PREPARED="$directory/prepared.json"
  CI_EXTERNAL_ENV_FILE="$fixture_env"
  generated_coordinator="$(ci_external_role_directory "$CI_EXTERNAL_PREPARED" coordinator)" || return 1
  generated_worker="$(ci_external_role_directory "$CI_EXTERNAL_PREPARED" worker)" || return 1
  CI_EXTERNAL_RUN_CONTEXT="$(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["run_context"], separators=(",",":")))' "$CI_EXTERNAL_PREPARED")" || return
  (
    unset NOVA_FIXTURE_RUN_STORAGE
    export NOVA_FIXTURE_RUN_CONTEXT="$CI_EXTERNAL_RUN_CONTEXT"
    python3 "$REPO_ROOT/docker/iceberg-rest/fixture_run.py" sweep-start --env-file "$fixture_env"
  ) >"$directory/startup-sweep.log" 2>&1 || return 1
  startup_seconds="$(python3 - "$CI_EXTERNAL_PREPARED" <<'PY'
import json, sys, time
with open(sys.argv[1]) as source:
    run = json.load(source)["run_context"]
remaining = run["deadline_unix_ms"] / 1000 - run["cleanup_grace_seconds"] - time.time()
if remaining < 1:
    raise SystemExit("external fixture run expired before server launch")
print(min(60, int(remaining)))
PY
)" || return 1
  ci_start_all_in_one_server "$generated_coordinator" "$generated_worker" "$directory/server.log" "$startup_seconds" \
    "${NOVA_CI_CARGO_PROFILE:-dev}" || return 1
  ci_external_sql_launch_proof "$CI_EXTERNAL_PREPARED" "$directory/proof.json" 127.0.0.1 "$CI_SERVER_PORT" "$CI_SERVER_PID" \
    "$CI_SERVER_HTTP_PORT" "$CI_SERVER_INSTALLATION_ID" "$CI_SERVER_PROCESS_ID" \
    >"$directory/coordinator.log" 2>&1 || code=$?
  if [ "$code" -eq 0 ]; then
    CI_EXTERNAL_PROOF="$directory/proof.json"
  fi
  return "$code"
}

ci_stop_external_sql_fixture() {
  local pid="$CI_SERVER_PID" port="$CI_SERVER_PORT" code=0
  [ "$CI_EXTERNAL_STOP_FAILED" -eq 0 ] || return "$CI_EXTERNAL_STOP_FAILED"
  ci_stop_all_in_one_server || code=$?
  if [ -n "$CI_EXTERNAL_PREPARED" ]; then
    printf 'pid=%s\nport=%s\nwait_exit=%s\n' "$pid" "$port" "$code" >"${CI_EXTERNAL_PREPARED%/*}/server-exit.log"
  fi
  if [ "$code" -ne 0 ]; then
    CI_EXTERNAL_STOP_FAILED="$code"
    return "$code"
  fi
  if [ -n "$CI_EXTERNAL_RUN_CONTEXT" ]; then
    local cleanup_log="${CI_EXTERNAL_PREPARED%/*}/cleanup.log"
    (
      unset NOVA_FIXTURE_RUN_STORAGE
      export NOVA_FIXTURE_RUN_CONTEXT="$CI_EXTERNAL_RUN_CONTEXT"
      python3 "$REPO_ROOT/docker/iceberg-rest/fixture_run.py" cleanup-run --env-file "$CI_EXTERNAL_ENV_FILE"
    ) >"$cleanup_log" 2>"${CI_EXTERNAL_PREPARED%/*}/cleanup.stderr.log" || code=$?
    if [ "$code" -ne 0 ]; then
      CI_EXTERNAL_STOP_FAILED="$code"
      return "$code"
    fi
  fi
  CI_EXTERNAL_PREPARED=""
  CI_EXTERNAL_PROOF=""
  CI_EXTERNAL_RUN_CONTEXT=""
  CI_EXTERNAL_ENV_FILE=""
}
