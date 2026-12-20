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

"""Exercise the published first-query example without evaluating Markdown as shell."""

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
GUIDE = ROOT / "docs/guides/zh/user-guide/getting-started/README.md"
FE = "http://127.0.0.1:18040"
HEADERS = {"X-Trino-User": "root", "Content-Type": "text/plain"}


def block(text, owner, filename):
    # Treat the documented here-documents as data, never as executable shell.
    prefix = f'cat > "$RUN/{owner}/{filename}" <<'
    value, = re.findall(re.escape(prefix) + r"'?EOF'?\n(.*?)\nEOF\n", text, re.S)
    return value + "\n"


def prepare(run):
    quick = GUIDE.read_text()
    scale = (GUIDE.parents[1] / "deployment/README.md").read_text()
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
    sql, = re.findall(r"^```sql\n(.*?);\n```", quick, re.M | re.S)
    return sql


def query(sql):
    url = FE + "/v1/statement"
    data = sql.encode()
    rows = []
    while url:
        with urlopen(Request(url, data=data, headers=HEADERS), timeout=30) as response:
            page = json.load(response)
        if page.get("error"):
            raise RuntimeError(page["error"])
        rows.extend(page.get("data", []))
        url, data = page.get("nextUri"), None
    return rows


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


def exercise(binary, run, sql, *, combined):
    children = []
    env = {"PATH": os.environ["PATH"], "HOME": str(run), "NO_PROXY": "127.0.0.1",
           "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": secrets.token_hex(32)}

    def launch(*args):
        children.append(subprocess.Popen([binary, *args], env=env, cwd=run))

    def verify(count):
        wait_for_workers(children, count)
        for statement, expected in [("SELECT 1", [[1]]), (sql, [["Asia", 400], ["Europe", 200]])]:
            actual = query(statement)
            if actual != expected:
                raise AssertionError(f"{statement}: {actual!r} != {expected!r}")
            print("all-in-one" if combined else "run", count, actual)

    try:
        if combined:
            launch("all-in-one", "--coordinator-etc-dir", "fe", "--worker-etc-dir", "be1")
        else:
            for role in ("fe", "be1", "be2", "be3"):
                output = subprocess.check_output(
                    [binary, "run", "--etc-dir", role, "--print-config", "--format", "json"],
                    env=env, cwd=run, timeout=30,
                )
                report = json.loads(output)
                if report["outcome"] != "prepared" or report["schema_version"] != 2:
                    raise RuntimeError(f"Unexpected configuration report for {role}")
            launch("run", "--etc-dir", "fe")
            launch("run", "--etc-dir", "be1")
        verify(1)
        if not combined:
            launch("run", "--etc-dir", "be2")
            launch("run", "--etc-dir", "be3")
            verify(3)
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
    binary = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory() as directory:
        run = Path(directory)
        sql = prepare(run)
        exercise(binary, run, sql, combined=True)
        exercise(binary, run, sql, combined=False)
