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

"""Check selected guide queries and role configurations without running Markdown as shell."""

import argparse
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
USER_GUIDE = ROOT / "docs/guides/zh/user-guide"
GUIDE = USER_GUIDE / "getting-started/README.md"
FE = "http://127.0.0.1:18040"
HEADERS = {"X-Trino-User": "root", "Content-Type": "text/plain"}
DEPLOYMENT = USER_GUIDE / "deployment/README.md"
SIZING = USER_GUIDE / "deployment/sizing.md"
MIGRATION = USER_GUIDE / "migration/monthly-report.md"
REPORT = USER_GUIDE / "sql-statements/monthly-sales.md"
RESULTS = USER_GUIDE / "migration/results.md"
SKETCHES = USER_GUIDE / "functions/statistics.md"
POLICY = USER_GUIDE / "security/access.md"
GROUPS = USER_GUIDE / "administration/resources.md"
BUDGET_KEYS = {
    ("all", "novarocks.properties"): {"novarocks.runtime.mem-limit",
                                      "novarocks.runtime.coordination-runtime-worker-threads"},
    ("be", "novarocks.properties"): {"novarocks.runtime.cache.page-cache-capacity"},
    ("fe", "config.properties"): {"query.max-memory", "query.max-total-memory"},
    ("be", "config.properties"): {"memory.heap-headroom-per-node", "query.max-memory-per-node"},
}


def snippet(page, name, language):
    text = page.read_text(encoding="utf-8")
    marker = f"<!-- example:{name} -->"
    matches = list(re.finditer(
        rf"^{re.escape(marker)}\n\n?```{language}\n(.*?)^```$", text, re.M | re.S))
    if len(matches) != 1 or text.count(marker) != 1:
        raise ValueError(f"{page}: expected one {name} {language} block")
    match = matches[0]
    line = text.count("\n", 0, match.start(1)) + 1
    return f"{page}:{line} ({name})", match[1].strip()


def statement(page, name):
    location, value = snippet(page, name, "sql")
    # These fixtures are one read over literal VALUES, on a server with no lake.
    sql = value.removesuffix(";")
    if (not sql.startswith(("SELECT ", "WITH orders(", "WITH goals("))
            or "VALUES" not in sql or ";" in sql
            or re.search(r"--|/\*|\b(ALTER|CALL|CREATE|DELETE|DROP|EXECUTE|INSERT|MERGE(?!\s*\()|UPDATE|TRUNCATE)\b",
                         sql, re.I)):
        raise ValueError(f"{location}: expected one read-only VALUES query")
    return location, sql


def add_budget(run):
    locations = {}
    for (owner, filename), expected in BUDGET_KEYS.items():
        location, text = snippet(SIZING, f"budget {owner} {filename}", "properties")
        names = [line.partition("=")[0].strip() for line in text.splitlines()]
        if len(names) != len(expected) or set(names) != expected:
            raise AssertionError(f"{location}: expected {sorted(expected)}, got {names}")
        for role in ("fe", "be1", "be2", "be3"):
            if owner == "all" or role.startswith(owner):
                locations.setdefault(role, []).append(location)
                with (run / role / filename).open("a", encoding="utf-8") as output:
                    output.write(text + "\n")
    return locations


def block(text, owner, filename):
    # Treat the documented here-documents as data, never as executable shell.
    prefix = f'cat > "$RUN/{owner}/{filename}" <<'
    value, = re.findall(re.escape(prefix) + r"'?EOF'?\n(.*?)\nEOF\n", text, re.S)
    return value + "\n"


def prepare(run):
    quick = GUIDE.read_text()
    scale = DEPLOYMENT.read_text()
    secrets_file = block(quick, "$role", "secrets.toml")
    for i, role in enumerate(("fe", "be1", "be2", "be3")):
        folder = run / role
        folder.mkdir()
        (run / "data" / role).mkdir(parents=True)
        (folder / "secrets.toml").write_text(secrets_file)
        for filename in ("config.properties", "node.properties"):
            if i < 2:
                text = block(quick, role, filename)
            else:
                text = block(scale, "$role", filename)
                text = text.replace("$role", role).replace("$i", str(i)).replace(r"\$", "$")
            (folder / filename).write_text(text.replace("$RUN/", f"{run}/"))
        if i >= 2:
            ports = block(scale, "$role", "novarocks.properties")
            ports = re.sub(r"\$\(\((\d+)\+i\)\)", lambda m: str(int(m[1]) + i), ports)
            (folder / "novarocks.properties").write_text(ports)
    return statement(GUIDE, "first-query")[1]


def pages(sql, headers):
    url = FE + "/v1/statement"
    data = sql.encode()
    while url:
        with urlopen(Request(url, data=data, headers=headers), timeout=30) as response:
            page = json.load(response)
        yield page, response.headers
        url, data = page.get("nextUri"), None


def query(sql, *, source="SQL", columns=None):
    rows = []
    actual_columns = []
    for page, _ in pages(sql, HEADERS):
        if page.get("error"):
            raise AssertionError(f"{source}: expected success, got {page['error']}")
        if page.get("columns"):
            actual_columns = [(c["name"], c["type"]) for c in page["columns"]]
        rows.extend(page.get("data", []))
    if columns is not None and actual_columns != columns:
        raise AssertionError(f"{source}: expected columns {columns}, got {actual_columns}")
    return rows


def verify_display(page, header, expected, *, percent):
    # These two small, literal tables have no escaped pipes or inline markup.
    text = page.read_text(encoding="utf-8")
    marker = "<!-- example:sales-table -->"
    if text.count(marker) != 1:
        raise ValueError(f"{page}: expected one sales-table marker")
    start, table = text.split(marker)
    line = start.count("\n") + 3
    raw = table.removeprefix("\n\n").split("\n\n", 1)[0].splitlines()
    rows = [[s.strip() for s in row.strip("|").split("|")] for row in raw]
    if len(rows) != len(expected) + 2 or rows[0] != header:
        raise AssertionError(f"{page}:{line}: unexpected sales table header or row count: {rows}")
    if len(rows[1]) != len(header) or not all(re.fullmatch(r":?-+:?", cell) for cell in rows[1]):
        raise AssertionError(f"{page}:{line + 1}: invalid table separator: {rows[1]}")
    for offset, values in enumerate(expected, start=2):
        cells = ["NULL" if x is None else str(x) for x in values]
        if percent and values[-1] is not None:
            cells[-1] += "%"
        if rows[offset] != cells:
            raise AssertionError(f"{page}:{line + offset}: expected {cells}, got {rows[offset]}")


def verify_report():
    # The February ledger and goals are independent of the SQL and rendered tables.
    columns = [("id", "integer"), ("valid", "boolean"), ("amount", "integer"), ("running", "bigint")]
    ledger = [[1, True, 100, 100], [2, True, 200, 300], [3, True, 300, 600],
              [4, True, 50, 650], [5, True, None, 650]]
    totals = [["Africa", 0, 0, 0, 250, 0.0], ["Asia", 2, 0, 400, 500, 80.0],
              ["Europe", 1, 0, 200, 0, None], ["Oceania", 2, 1, None, 250, None]]
    verify_display(REPORT, ["region", "orders_seen", "invalid_amounts", "revenue", "goal", "pct"],
                   totals, percent=False)
    verify_display(MIGRATION, ["地区", "订单", "异常", "销售额", "目标", "达成率"], totals, percent=True)
    examples = [
        (MIGRATION, "report-source", columns, ledger),
        (MIGRATION, "report-target", columns, ledger),
        (REPORT, "report-totals",
         [("region", "varchar(7)"), ("orders_seen", "bigint"), ("invalid_amounts", "bigint"),
          ("revenue", "bigint"), ("goal", "integer"), ("pct", "double")],
         totals),
        (RESULTS, "topn-default", [("x", "integer")], [[1], [3]]),
        (RESULTS, "topn-last", [("x", "integer")], [[1], [3]]),
        (RESULTS, "topn-descending", [("x", "integer")], [[3], [1]]),
        (RESULTS, "json-scalar",
         [("from_text", "varchar(11)"), ("from_json", "varchar"), ("missing", "varchar(11)")],
         [["2", "2", None]]),
        (SKETCHES, "restore-sketches",
         [("visitors", "bigint"), ("slowest", "bigint"), ("fastest", "double"), ("members", "bigint")],
         [[2, 30, 10.0, 2]]),
    ]
    for page, name, columns, expected in examples:
        location, sql = statement(page, name)
        actual = query(sql, source=location, columns=columns)
        if actual != expected:
            raise AssertionError(f"{location}: expected {expected}, got {actual}")
    print("Verified sales displays, typed ledgers, totals, ordering, JSON and sketches")


def wait_for_workers(processes, count, *, user="root"):
    expected = [f"demo-be{i + 1}" for i in range(count)]
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Early exit from {process.args}: {process.returncode}")
        try:
            request = Request(FE + "/novarocks/v1/workers", headers={**HEADERS, "X-Trino-User": user})
            with urlopen(request, timeout=2) as res:
                ready = [w for w in json.load(res)["workers"]
                         if w["identity_verified"] and w["eligible"]]
                if (sorted(w["node_id"] for w in ready) == expected
                        and len({w["process_id"] for w in ready}) == count):
                    return
        except (URLError, TimeoutError):
            pass
        time.sleep(0.25)
    raise TimeoutError(f"Expected verified workers {expected}")


def preflight(binary, run, env, locations):
    for role, sources in locations.items():
        command = [binary, "run", "--etc-dir", role, "--print-config", "--format", "json"]
        result = subprocess.run(command, env=env, cwd=run, timeout=30, capture_output=True)
        if result.returncode != 0:
            raise RuntimeError(f"{sources}: preflight failed for {role} (exit {result.returncode})")
        report = json.loads(result.stdout)
        if report["outcome"] != "prepared" or report["schema_version"] != 2:
            raise RuntimeError(f"{sources}: unexpected configuration report for {role}")


def configure_access(run):
    policy_at, policy = snippet(POLICY, "session-permissions", "json")
    groups_at, groups = snippet(GROUPS, "resource-groups", "json")
    # Never interpret prose as a command or load paths from a policy example.
    for folder in ("fe", "be1", "be2", "be3"):
        rules = run / folder / "system.json"
        rules.write_text(policy)
        (run / folder / "access-control.properties").write_text(
            f"access-control.name=file\nsecurity.config-file={rules}\n")
    (run / "fe/resource-groups.json").write_text(groups)
    (run / "fe/resource-groups.properties").write_text(
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/resource-groups.json\n")
    print("Testing policies:", policy_at, groups_at, flush=True)
    return policy_at, groups_at


def verify_access():
    policy_at = snippet(POLICY, "session-permissions", "json")[0]
    group_at = snippet(GROUPS, "resource-groups", "json")[0]
    setting = "enable_dynamic_filtering=false"
    users = {user: {**HEADERS, "X-Trino-User": user} for user in ("alice", "bob")}
    def verify_request(user, sql, *, extra=None, denied=False, rows=None, setting_header=None):
        replies = list(pages(sql, {**users[user], **(extra or {})}))
        last = replies[-1][0]
        error = last.get("error", {}).get("errorName")
        actual = [row for page, _ in replies for row in page.get("data", [])]
        effects = [(name, value) for _, headers in replies
                   for name in ("X-Trino-Set-Session", "X-Trino-Clear-Session")
                   for value in headers.get_all(name, [])]
        expected = (("FAILED", "PERMISSION_DENIED", [], []) if denied else
                    ("FINISHED", None, rows or [], [setting_header] if setting_header else []))
        observed = (last["stats"]["state"], error, actual, effects)
        if observed != expected:
            raise AssertionError(f"{policy_at}: {user} {sql} {extra}: expected {expected}, got {observed}")
        return replies[0][0]["infoUri"]

    for user in users:
        denied = user == "bob"
        verify_request(user, "SET SESSION " + setting, denied=denied,
                       setting_header=("X-Trino-Set-Session", setting))
        verify_request(user, "WITH SESSION " + setting + " SELECT 1", denied=denied, rows=[[1]])
        verify_request(user, "SELECT 1", extra={"X-Trino-Session": setting}, denied=denied, rows=[[1]])
        verify_request(user, "RESET SESSION enable_dynamic_filtering",
                       setting_header=("X-Trino-Clear-Session", "enable_dynamic_filtering"))

    for owner, source, group in [("alice", "jdbc-demo", "interactive"), ("bob", "batch", "batch")]:
        info = verify_request(owner, "SELECT 1", extra={"X-Trino-Source": source}, rows=[[1]])
        for viewer, headers in users.items():
            try:
                with urlopen(Request(info, headers=headers), timeout=10) as response:
                    detail = json.load(response)
            except HTTPError as error:
                if error.code == 403 and viewer == "alice" and owner == "bob":
                    continue
                raise
            if viewer == "alice" and owner == "bob":
                raise AssertionError(f"{policy_at}: {viewer} could read {owner}'s query")
            actual = detail.get("resourceGroupId")
            if actual != ["global", group]:
                raise AssertionError(f"{group_at}: expected {source} in global.{group}, got {actual}")
    print("Verified session changes, query visibility and resource group selection")


def exercise(binary, run, sql, *, combined, access=False):
    children = []
    env = {"PATH": os.environ["PATH"], "HOME": str(run), "NO_PROXY": "127.0.0.1",
           "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": secrets.token_hex(32)}

    def launch(*args):
        children.append(subprocess.Popen([binary, *args], env=env, cwd=run))

    def verify(count):
        wait_for_workers(children, count, user="monitor" if access else "root")
        if access:
            return
        for request, expected in [("SELECT 1", [[1]]), (sql, [["Asia", 400], ["Europe", 200]])]:
            source = statement(GUIDE, "first-query")[0] if request == sql else request
            actual = query(request, source=source)
            if actual != expected:
                raise AssertionError(f"{source}: expected {expected!r}, got {actual!r}")
            print("all-in-one" if combined else "run", count, actual)

    try:
        if combined:
            launch("all-in-one", "--coordinator-etc-dir", "fe", "--worker-etc-dir", "be1")
        else:
            sources = {"fe": [GUIDE], "be1": [GUIDE], "be2": [DEPLOYMENT], "be3": [DEPLOYMENT]}
            if access:
                policy, groups = configure_access(run)
                for locations in sources.values():
                    locations.append(policy)
                sources["fe"].append(groups)
            preflight(binary, run, env, sources)
            with tempfile.TemporaryDirectory(dir=run) as temp:
                sample = Path(temp)
                prepare(sample)
                preflight(binary, sample, env, add_budget(sample))

            launch("run", "--etc-dir", "fe")
            launch("run", "--etc-dir", "be1")
        verify(1)
        if not combined:
            launch("run", "--etc-dir", "be2")
            launch("run", "--etc-dir", "be3")
            verify(3)
            if access:
                verify_access()
            else:
                verify_report()
    finally:
        for child in children:
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)
            try:
                child.wait(timeout=45)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        for child in children:
            if child.returncode != 0:
                raise RuntimeError(f"{child.args} exited with {child.returncode}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to the local NovaRocks server binary")
    binary = parser.parse_args().binary.resolve(strict=True)
    with tempfile.TemporaryDirectory() as directory:
        run = Path(directory)
        sql = prepare(run)
        exercise(binary, run, sql, combined=True)
        exercise(binary, run, sql, combined=False)
    with tempfile.TemporaryDirectory() as directory:
        run = Path(directory)
        sql = prepare(run)
        exercise(binary, run, sql, combined=False, access=True)
