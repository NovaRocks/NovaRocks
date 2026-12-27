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

"""G5 SQL clients and independent REST observations. Never persist page capabilities."""
import importlib
import json
from pathlib import Path
import secrets
import shutil
import sys
import traceback
from urllib.parse import urlsplit

from https_client import Client as HttpsClient, login

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "auth_g2"))
from client import ALL, Client, check, table, wait_for
from g4_common import COLUMNS, ROWS
from mvs import lake, storage
from probe import Probe, write
import stock


class SecureClient(Client):
    def __init__(self, probe, engine, port, user="alice"):
        super().__init__(probe, engine, None, port, user, "password")
        self.http = HttpsClient(probe.files, port, user)

    def as_user(self, user, auth="password"):
        check(auth == "password", "unexpected authentication method")
        return SecureClient(self.probe, self.engine, self.secure, user)

    def request(self, method, url, body=None, headers=None, anonymous=False):
        parts = urlsplit(url)
        catalog = "lake" if self.nova else self.probe.catalog
        schema = self.probe.schema
        if self.user == "gateway_monitor":
            catalog, schema = "lake", "g5_probe"
        # Credential and requested user are independent for impersonation.
        fields = {} if anonymous else {
            "X-Trino-User": self.user,
            "X-Trino-Catalog": catalog, "X-Trino-Schema": schema}
        if not anonymous and self.http.password:
            fields["Authorization"] = login(self.probe.files, self.user)
        fields.update(headers or {})
        path = parts.path + (("?" + parts.query) if parts.query else "")
        code, response, data = self.http.request(method, path, body, fields, auth=False)
        result = json.loads(data) if data.lstrip().startswith(b"{") else {}
        if result.get("error"):
            self.error = result["error"]
        self.probe.log(engine=self.engine, actor=self.user, method=method, status=code,
                       query=result.get("id"), error=result.get("error", {}).get("errorName"),
                       data=result.get("data") if len(data) <= 16384 else None)
        changed = {k.lower(): v for k, v in response.items() if k.lower().startswith("x-trino-")}
        return code, result, changed


def rule(schema, name, user="alice", rights=("SELECT",), where=None, masks=None, **kwargs):
    item = table(name, user=user, schema=schema, rights=rights, **kwargs)
    if where is not None:
        item["filter"] = where
    for column, mask in (masks or {}).items():
        entry = {"name": column}
        if isinstance(mask, tuple):
            mask, user = mask
            entry["mask_environment"] = {"user": user}
        item["columns"].append(dict(entry, mask=mask))
    return item


def snapshot(metadata):
    return next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])


class Lake(Probe):
    def __init__(self, files, root, phase, name):
        super().__init__("protected", files, root)
        self.label = phase if not name else f"{name}-{phase}"
        self.receipt = self.root / f"{self.label}.json"
        self.namespaces = name or "g5_.*|sales"
        self.schema, self.catalog = name or "g5_probe", "lake"
        self.fixture = json.loads((self.files / "fixture.json").read_text())
        who = name or "primary"
        if phase == "recover" and "_to_" in who:
            who += "-successor"
        self.roles = json.loads((self.root / f"{who}-roles.json").read_text())
        self.nova = SecureClient(self, "nova", self.roles[0]["ready"]["https_port"])
        self.clients = [self.nova]

    def compare(self):
        private = self.files / "stock"
        private.mkdir()
        for name in ("server.pem", "passwords", "groups"):
            shutil.copyfile(self.files / name, private / name)
        (private / "deployment-secret").write_text(secrets.token_hex(32))
        ref = json.loads((self.files / "reference.json").read_text())
        image = ref["trino_image"]["image_id"]
        check(bool(image), "missing immutable stock image")
        write(private / "reference.json", {"image": image})
        for source, target in [("system", "system"), ("lake", "catalog")]:
            write(private / (target + ".json"),
                  {"rules": json.loads((self.files / (source + ".json")).read_text())})
        # Limit the read-only mount to the stock configuration. In particular
        # neither the CA key nor per-user plaintext passwords go into Docker.
        source = Probe(self.stage, private, self.root)
        source.fixture, source.log = self.fixture, self.log
        remote = stock.start(source)
        self.stock = source.stock
        self.clients.append(SecureClient(self, "trino", remote.secure))
        etl = self.nova.as_user("etl")
        etl.sql("CREATE SCHEMA lake.g5_probe")
        etl.sql("CREATE TABLE lake.g5_probe.rules (sys_id bigint, local_id bigint)")
        etl.sql("INSERT INTO lake.g5_probe.rules VALUES (0,0)")
        self.policy()
        for client in self.clients:
            client.expect("SELECT current_user, current_groups()", [["alice", ["analysts"]]])

    def policy(self, system=None, catalog=None):
        # Each source masks only its own column in the control row. A single
        # independent read must observe both new versions before the assertion.
        markers = []
        for key, local, rules, column in [("system", "system", system, "sys_id"),
                                          ("catalog", "lake", catalog, "local_id")]:
            marker = secrets.randbits(52)
            markers.append(marker)
            doc = dict(rules or {})
            control = rule("g5_probe", "rules", user="gateway_monitor",
                           masks={column: f"BIGINT '{marker}'"})
            doc["tables"] = [control, *doc.get("tables", []),
                             rule(self.namespaces, ".*", user="etl|alice|scheduler|bob", rights=ALL)]
            if local == "system":
                doc["system_information"] = [{"user": "monitor", "allow": ["read"]}]
                if "queries" in doc:
                    doc["queries"] = [dict(user="gateway_monitor", allow=["execute"]), *doc["queries"]]
            self.log(layer=local, rules=doc)
            write(self.files / (local + ".json"), doc)
            if hasattr(self, "stock"):
                path = self.files / "stock" / (key + ".json")
                write(path, {"rules": doc})
                stock.install(self.stock, key, path)
        for client in self.clients:
            probe = client.as_user("gateway_monitor")
            wait_for(lambda: probe.sql("SELECT sys_id,local_id FROM lake.g5_probe.rules") == [markers],
                     f"{client.engine} did not observe both revisions")
        self.log(revisions=markers)

    def orders(self, c, name="orders", partitioned=False):
        schema = f"{self.catalog}.{self.schema}"
        etl = c.as_user("etl")
        etl.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        options = ["format_version=3"] if c.nova else []
        if partitioned:
            options.append("partitioning=ARRAY['region']")
        suffix = " WITH (" + ",".join(options) + ")" if options else ""
        target = f"{schema}.{name}"
        etl.sql(f"CREATE TABLE {target} {COLUMNS}{suffix}")
        etl.sql(f"INSERT INTO {target} VALUES {ROWS}")
        return target

    def create_mv(self, c, statement, name):
        before = lake(self) if c.nova else {}
        c.as_user("etl").sql(statement)
        if not c.nova:
            return None
        new = lake(self).keys() - before.keys()
        states = [k.split("/")[1] for k in new if k.startswith("tables/__novarocks_mv_state_")]
        check(len(states) <= 1, "ambiguous state table")
        return storage(self, name), states[0] if states else None

    def bindings(self, name, pair, marked, *, published=None, source=None, freshness=1):
        s, t = pair
        result = self.metadata(s, self.schema)["metadata"]
        row = {"view": name, "properties": result["properties"],
               "result": {"snapshot": snapshot(result), "marked": marked, "uuid": result["table-uuid"]},
               "source": source, "freshness": freshness}
        if t:
            state = self.metadata(t, self.schema)["metadata"]
            row["state"] = {"snapshot": snapshot(state), "marked": marked, "uuid": state["table-uuid"]}
            row["published"] = published or row["state"]["snapshot"]["snapshot-id"]
        with (self.files / f"{self.label}-bindings.jsonl").open("a") as output:
            print(json.dumps(row), file=output)
        return tuple(row[k]["snapshot"]["snapshot-id"] for k in ("result", "state") if k in row)


def main():
    files, root, phase, *names = sys.argv[1:]
    if phase == "cleanup":
        stock.cleanup(Path(root))
        return
    p = Lake(files, root, phase, names[0] if names else None)
    if phase in ("default", "fixed"):
        getattr(importlib.import_module("objects"), phase)(p)
        return
    if names:
        module = importlib.import_module("policies" if "_to_" in p.schema else "views_mv")
        if phase == "refresh":
            print("G5_REFRESH", flush=True)
        getattr(module, phase)(p)
        return
    try:
        p.compare()
        importlib.import_module(phase).run(p)
        check(not p.failures, "cross-engine comparison failed")
    finally:
        stock.cleanup(p.root)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        frames = [[Path(f.filename).name, f.lineno] for f in traceback.extract_tb(error.__traceback__)]
        write(Path(sys.argv[2]) / ("failure-" + "-".join(sys.argv[3:]) + ".json"),
              {"failure": type(error).__name__, "frames": frames})
        raise SystemExit(1)
