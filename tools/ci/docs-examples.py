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
GUIDE = ROOT / "docs/zh/user-guide/getting-started/README.md"
FE = "http://127.0.0.1:18040"
HEADERS = {"X-Trino-User": "root", "Content-Type": "text/plain"}


def prepare(run):
    text = GUIDE.read_text()
    # Extract only the five named data blocks. Never run commands from a page.
    for role in ("fe", "be1"):
        (run / role).mkdir()
        (run / "data" / role).mkdir(parents=True)
        for filename in ("secrets.toml", "config.properties", "node.properties"):
            owner = "$role" if filename == "secrets.toml" else role
            prefix = f'cat > "$RUN/{owner}/{filename}" <<'
            block, = re.findall(re.escape(prefix) + r"'?EOF'?\n(.*?)\nEOF\n", text, re.S)
            (run / role / filename).write_text(block.replace("$RUN/", f"{run}/") + "\n")
    sql, = re.findall(r"^```sql\n(.*?);\n```", text, re.M | re.S)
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


def wait_for_worker(processes):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Early exit from {process.args}: {process.returncode}")
        try:
            with urlopen(Request(FE + "/novarocks/v1/cluster", headers=HEADERS), timeout=2) as res:
                if json.load(res)["cluster"]["eligible_worker_count"] == 1:
                    return
        except (URLError, TimeoutError):
            pass
        time.sleep(0.25)
    raise TimeoutError("Expected one eligible worker")


def exercise(binary, run, commands, sql):
    children = []
    env = {"PATH": os.environ["PATH"], "HOME": str(run), "NO_PROXY": "127.0.0.1",
           "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": secrets.token_hex(32)}
    try:
        for args in commands:
            children.append(subprocess.Popen([binary, *args], env=env, cwd=run))
        wait_for_worker(children)
        for statement, expected in [("SELECT 1", [[1]]), (sql, [["Asia", 400], ["Europe", 200]])]:
            actual = query(statement)
            if actual != expected:
                raise AssertionError(f"{statement}: {actual!r} != {expected!r}")
            print(commands[0][0], actual)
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
        exercise(binary, run, [["all-in-one", "--coordinator-etc-dir", "fe",
                                "--worker-etc-dir", "be1"]], sql)
        exercise(binary, run, [["run", "--etc-dir", "fe"],
                               ["run", "--etc-dir", "be1"]], sql)
