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

import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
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
        rf"^{re.escape(marker)}\n\n```{language}\n(.*?)^```$", text, re.M | re.S))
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
            or re.search(r"--|/\*|\b(ALTER|CALL|CREATE|DELETE|DROP|EXECUTE|INSERT|MERGE|UPDATE|TRUNCATE)\b",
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


def needs_build(base):
    # PR checkout fetches the merge commit and its first parent.
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT).decode()

    paths = git("diff", "--no-renames", "--name-only", "-z", base, "HEAD").split("\0")
    generated = {USER_GUIDE / path for path in (
        "configuration/config-support.md", "configuration/keys.md", "configuration/session.md",
        "functions/index.md", "connectors/iceberg/table-property-index.md",
    )}
    inputs = {p.relative_to(ROOT).as_posix(): p
              for p in (GUIDE, DEPLOYMENT, SIZING, MIGRATION, REPORT)}

    def blocks(text):
        return re.findall(r"^<!-- example:.*?^```$|^[ \t]*cat > .*?^EOF$", text, re.M | re.S)

    for path in filter(None, paths):
        page = inputs.get(path)
        if page is None:
            if path.endswith(".md") and ROOT / path not in generated:
                continue
            return True
        if not page.exists():
            return True
        if git("diff", "--diff-filter=A", "--name-only", base, "HEAD", "--", path):
            return True
        if blocks(git("show", f"{base}:{path}")) != blocks(page.read_text(encoding="utf-8")):
            return True
    return False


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


def query(sql, *, source="SQL", columns=None, error=None):
    url = FE + "/v1/statement"
    data = sql.encode()
    rows = []
    actual_columns = []
    while url:
        with urlopen(Request(url, data=data, headers=HEADERS), timeout=30) as response:
            page = json.load(response)
        if page.get("error"):
            result = page["error"]
            if error and result["errorName"] == error and "regexp_like" in result["message"]:
                return []
            raise AssertionError(f"{source}: expected {error or 'success'}, got {result}")
        if page.get("columns"):
            actual_columns = [(c["name"], c["type"]) for c in page["columns"]]
        rows.extend(page.get("data", []))
        url, data = page.get("nextUri"), None
    if error:
        raise AssertionError(f"{source}: expected {error}, query succeeded")
    if columns is not None and actual_columns != columns:
        raise AssertionError(f"{source}: expected columns {columns}, got {actual_columns}")
    return rows


def verify_report():
    # The February ledger and goals are independent of the SQL and rendered tables.
    location, sql = statement(MIGRATION, "report-source")
    query(sql, source=location, error="FUNCTION_NOT_FOUND")
    examples = [
        (MIGRATION, "report-target",
         [("id", "integer"), ("valid", "boolean"), ("amount", "integer"), ("running", "bigint")],
         [[1, True, 100, 100], [2, True, 200, 300], [3, True, 300, 600],
          [4, True, 50, 650], [5, True, None, 650]]),
        (REPORT, "report-totals",
         [("region", "varchar(7)"), ("orders_seen", "bigint"), ("invalid_amounts", "bigint"),
          ("revenue", "bigint"), ("goal", "integer"), ("pct", "double")],
         [["Africa", 0, 0, 0, 250, 0.0], ["Asia", 2, 0, 400, 500, 80.0],
          ["Europe", 1, 0, 200, 0, None], ["Oceania", 2, 1, None, 250, None]]),
    ]
    for page, name, columns, expected in examples:
        location, sql = statement(page, name)
        actual = query(sql, source=location, columns=columns)
        if actual != expected:
            raise AssertionError(f"{location}: expected {expected}, got {actual}")
    print("Sales report: source rejection, typed ledger and totals passed")


def wait_for_workers(processes, count):
    expected = [f"demo-be{i + 1}" for i in range(count)]
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Early exit from {process.args}: {process.returncode}")
        try:
            request = Request(FE + "/novarocks/v1/workers", headers=HEADERS)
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


def exercise(binary, run, sql, *, combined):
    children = []
    env = {"PATH": os.environ["PATH"], "HOME": str(run), "NO_PROXY": "127.0.0.1",
           "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": secrets.token_hex(32)}

    def launch(*args):
        children.append(subprocess.Popen([binary, *args], env=env, cwd=run))

    def verify(count):
        wait_for_workers(children, count)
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
            preflight(binary, run, env, {"fe": GUIDE, "be1": GUIDE, "be2": DEPLOYMENT, "be3": DEPLOYMENT})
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
    if sys.argv[1] == "--changed-since":
        print("build=" + str(needs_build(sys.argv[2])).lower())
        sys.exit(0)
    binary = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory() as directory:
        run = Path(directory)
        sql = prepare(run)
        exercise(binary, run, sql, combined=True)
        exercise(binary, run, sql, combined=False)
