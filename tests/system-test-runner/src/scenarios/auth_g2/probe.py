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

"""Run a phase with private inputs. Receipts exclude credentials and continuation URIs."""
import base64
import hashlib
import hmac
import importlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import threading
import traceback
from urllib.request import urlopen

from client import Client, check, wait_for
import stock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "auth_g1"))
import clients


def write(path, data):
    tmp = path.with_suffix(".pending")
    tmp.write_text(json.dumps(data))
    tmp.replace(path)


class Probe:
    def __init__(self, stage, files, root):
        self.stage, self.files, self.root = stage, Path(files), Path(root)
        self.schema = "default"
        self.observations = []
        self.failures = []
        self.receipt_lock = threading.Lock()
        self.receipt = self.root / (stage + ".json")

    def log(self, **entry):
        with self.receipt_lock:
            self.observations.append(entry)
            write(self.receipt, self.observations)

    def policy(self, system=None, catalog=None, wait=True):
        policies = {
            "system": {"system_information": [{"user": "novarocks-test", "allow": ["read"]}],
                       **(system or {})},
            "catalog": catalog or {},
        }
        for name, rules in policies.items():
            path = self.files / (name + ".json")
            doc = {"rules": rules}
            if path.exists() and path.read_text() == json.dumps(doc):
                continue
            write(path, doc)
            if hasattr(self, "stock"):
                stock.install(self.stock, name, path)
        self.log(policies=policies)
        if wait:
            time.sleep(.15)

    def groups(self, removed=None):
        users = {"loaders": "etl", "analysts": "alice", "auditors": "bob", "jobs": "scheduler"}
        if self.stage.startswith("g4-"):
            users["policy_readers"] = "policy_reader"
        lines = [f"{group}:{user}\n" for group, user in users.items() if user != removed]
        path = self.files / "groups"
        tmp = path.with_suffix(".new")
        tmp.write_text("".join(lines))
        tmp.replace(path)
        if hasattr(self, "stock"):
            stock.install(self.stock, "groups", path)
        self.log(groups=lines)
        for c in self.clients:
            for group, user in users.items():
                expected = [] if user == removed else [group]
                actor = c.as_user(user)
                wait_for(lambda: actor.sql("SELECT current_groups()") == [[expected]],
                         f"{c.engine} group refresh for {user}")

    def verify(self, client, case, *args):
        # Independent tables and fresh policy inputs let the other engine run
        # even when one comparison fails. Report all failures before teardown.
        self.policy()
        try:
            return case(self, client, *args)
        except AssertionError as exc:
            self.log(engine=client.engine, case=case.__name__, failure=str(exc))
            self.failures.append((client.engine, case.__name__))

    def metadata(self, table, schema="sales", kind="tables"):
        uri = f"{self.fixture['rest']}/v1/namespaces/{schema}/{kind}/{table}"
        with urlopen(uri, timeout=15) as r:
            return json.load(r)

    def view(self, name, owner, schema="g3"):
        reply = self.metadata(name, schema, "views")
        self.log(view=name, rest=reply)
        metadata = reply["metadata"]
        props = metadata.get("properties", {})
        key = "trino.run-as-owner"
        check(key not in props if owner is None else props.get(key) == owner,
              f"unexpected owner property for {name}")
        return reply

    def snapshot(self, table, schema="sales"):
        doc = self.metadata(table, schema)
        key = [doc["metadata-location"], doc["metadata"].get("current-snapshot-id")]
        self.log(table=table, schema=schema, snapshot=key)
        return key

    def prepare_changes(self, phase):
        script = Path(__file__).resolve().parents[4] / "sql/fixtures/iceberg-table-changes/prepare.sh"
        extra = self.files / "mv-rest.conf"
        extra.write_text("spark.sql.catalog.ice_rest.uri http://rest-mv:8181\n"
                         f"spark.sql.catalog.ice_rest.warehouse {self.fixture['warehouse']}\n")
        env = dict(os.environ, NOVA_ENV_REST_ENV_FILE=self.fixture["spark"],
                   NOVAROCKS_SPARK_EXTRA_DEFAULTS=str(extra))
        result = subprocess.run([script, phase, "sales", "orders"], env=env,
                                timeout=300, capture_output=True)
        self.log(spark=phase, code=result.returncode, warehouse=self.fixture["warehouse"])
        check(result.returncode == 0 and b"TRC10_FIXTURE_READY" in result.stdout, "Spark " + phase)

    def spark(self, scala):
        # Use the same isolated Spark service and REST warehouse as the TRC-10 snapshots.
        override = self.files / "mv-rest.conf"
        override.write_text("spark.sql.catalog.ice_rest.uri http://rest-mv:8181\n"
                            f"spark.sql.catalog.ice_rest.warehouse {self.fixture['warehouse']}\n")
        source = self.files / "inspect.scala"
        source.write_text("""
import scala.jdk.CollectionConverters._
import org.apache.iceberg.spark.Spark3Util
def load(name: String) = Spark3Util.loadIcebergTable(spark, "ice_rest.sales." + name)
try {
""" + scala + """
  println("G2_LAKE_OK")
} catch { case t: Throwable => println("G2_ERROR " + t.getClass.getName); System.exit(1) }
""")
        script = HERE.parents[4] / "docker/iceberg-rest/spark-shell.sh"
        env = dict(os.environ, NOVA_ENV_REST_ENV_FILE=self.fixture["spark"],
                   NOVAROCKS_SPARK_EXTRA_DEFAULTS=str(override))
        result = subprocess.run([script, source], env=env, capture_output=True, timeout=240)
        facts = [line for line in result.stdout.decode(errors="replace").splitlines()
                 if line.startswith("G2_")]
        diagnostics = [line[:200] for line in result.stdout.decode(errors="replace").splitlines()
                       if "error:" in line and "/" not in line and "=" not in line]
        self.log(spark=result.returncode, observed=facts, compiler=diagnostics)
        check(result.returncode == 0 and "G2_LAKE_OK" in facts, "independent Iceberg read")
        return facts

    def prepare(self):
        files = self.files
        clients.prepare(files)
        # Both loopback and the published JDBC host use the same test CA.
        config = files / "cert.conf"
        config.write_text(config.read_text().replace("DNS:auth.test", "DNS:auth.test,IP:127.0.0.1"))
        subprocess.run(["openssl", "x509", "-req", "-in", "server.csr", "-CA", "ca.pem",
                        "-CAkey", "ca.key", "-set_serial", "3", "-out", "leaf.pem",
                        "-days", "2", "-extfile", "cert.conf", "-extensions", "leaf"],
                       cwd=files, check=True, capture_output=True)
        (files / "server.pem").write_bytes((files / "leaf.pem").read_bytes() +
                                           (files / "key.pem").read_bytes())
        key = secrets.token_bytes(32)
        (files / "jwt.key").write_bytes(base64.b64encode(key))

        def encode(raw):
            return base64.urlsafe_b64encode(raw).rstrip(b"=")

        signing = encode(b'{"alg":"HS256"}') + b"." + encode(json.dumps({
            "sub": "alice", "exp": int(time.time()) + 3600}).encode())
        (files / "token").write_bytes(signing + b"." + encode(hmac.digest(key, signing, "sha256")))
        (files / "readonly.properties").write_text("access-control.name=read-only\n")
        plugin(files, "system", files / "system.json")
        self.policy(wait=False)

    def run(self):
        if self.stage == "cleanup":
            stock.cleanup(self.root)
            return
        self.fixture = json.loads((self.files / "fixture.json").read_text())
        if self.stage == "prepare":
            self.prepare()
            return
        module = importlib.import_module(self.fixture["case"].replace("policy-", "g4_").replace("-", "_"))
        if self.stage == "serve":
            module.serve(self)
            return
        self.roles = json.loads((self.root / (self.stage + "-roles.json")).read_text())
        first = self.roles[0]["ready"]
        self.nova = Client(self, "nova", first["http_port"], first["https_port"])
        self.policy()
        try:
            only_nova = self.stage in ("seed", "mv-seed", "other-file", "other-read-only",
                                       "mv-system", "sources", "view-restart",
                                       "view-mv-holds", "view-mv-held")
            only_nova |= self.stage in ("g4-state", "g4-rewrite", "g4-nested", "g4-branch") or self.stage.startswith("g4-resume-")
            self.clients = [self.nova] if only_nova else [self.nova, stock.start(self)]
            module.run(self)
            check(not self.failures, f"failed comparisons: {self.failures}")
        finally:
            stock.cleanup(self.root)


def plugin(files, name, source):
    (files / (name + ".properties")).write_text(
        f"access-control.name=file\nsecurity.config-file={source}\n"
        "security.json-pointer=/rules\nsecurity.refresh-period=100ms\n")


if __name__ == "__main__":
    probe = Probe(*sys.argv[1:])
    try:
        probe.run()
        probe.log(status="PASS")
    except Exception as exc:
        frames = [[Path(f.filename).name, f.lineno] for f in traceback.extract_tb(exc.__traceback__)]
        probe.log(status="FAIL", kind=type(exc).__name__, frames=frames,
                  reason=str(exc) if isinstance(exc, (AssertionError, RuntimeError)) else None)
        raise SystemExit(1) from None
