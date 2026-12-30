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

"""Observe real Gateway API state and compare with independent FE history."""
import http.client
import json
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.parse import urlsplit

from edge import tls_edge
from https_client import Client, SQL, check, seed


# Phases a statement can show before it settles. Gateway counts only two.
LIVE = ("QUEUED", "WAITING_FOR_RESOURCES", "PLANNING", "STARTING", "RUNNING", "FINISHING")
COUNTED = ("QUEUED", "RUNNING")


def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=True).stdout.strip()


def wait(observe):
    # The owner enforces the original member deadline across all processes.
    while True:
        sample = observe()
        if sample:
            return sample
        time.sleep(.2)


class Gateway:
    def __init__(self, private, root):
        self.private, self.root = private, root
        self.marker = private / "gateway-owner"
        self.log = root / "gateway.jsonl"

    def record(self, **event):
        with self.log.open("a") as output:
            print(json.dumps(dict(at=time.time(), **event)), file=output)

    def cleanup(self):
        if not self.marker.exists():
            return
        label = "label=org.novarocks.gateway=" + self.marker.read_text()
        for kind, flags in (("container", ["-f", "-v"]), ("network", [])):
            query = [kind, "ls", "--filter", label, "-q"]
            if kind == "container":
                query.append("-a")
            for item in docker(*query).splitlines():
                docker(kind, "rm", *flags, item)
            check(not docker(*query), "unsettled Gateway resource")
        self.marker.unlink()

    def api(self, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("GET" if body is None else "POST", path,
                         None if body is None else json.dumps(body),
                         {"Content-Type": "application/json"})
            result = conn.getresponse()
            data = result.read()
            check(200 <= result.status < 300, f"Gateway API {path}: {result.status}")
            return json.loads(data) if data else None
        finally:
            conn.close()

    def add(self, name, endpoint, active=True):
        self.api("/gateway/backend/modify/add", dict(name=name, proxyTo=endpoint,
                                                    routingGroup="adhoc", active=active))
        backend = self.api("/api/public/backends/" + name)
        check(backend["proxyTo"] == endpoint and backend["active"] == active, "backend not installed")

    def state(self, name):
        return self.api(f"/api/public/backends/{name}/state")

    def healthy(self, name):
        wait(lambda: self.state(name)["trinoStatus"] == "HEALTHY")
        self.record(backend=name, status="HEALTHY")

    def start(self, mode, forwarded=True, *, oauth2=None):
        self.cleanup()
        refs = json.loads((self.private / "reference.json").read_text())["gateway_images"]
        gateway, postgres = [item["image_id"] for item in refs]
        check(refs[0]["version"] == "23", "Gateway version")
        net = "nr-gw-" + secrets.token_hex(8)
        self.marker.write_text(net)
        label = "org.novarocks.gateway=" + net
        docker("network", "create", "--label", label, net)
        base = ["run", "--pull=never", "--network", net, "--label", label]
        secret = secrets.token_hex(32)
        with (self.private / "gateway-secrets").open("a") as passwords:
            print(secret, file=passwords)
        db_file = self.private / "db.env"
        db_file.write_text(f"POSTGRES_PASSWORD={secret}\nPOSTGRES_USER=gateway\n")
        db = docker(*base, "-d", "--network-alias", "postgres", "--env-file", str(db_file), postgres)
        def ready():
            check(docker("inspect", "-f", "{{.State.Running}}", db) == "true", "PostgreSQL exited")
            return subprocess.run(["docker", "exec", db, "pg_isready", "-h", "127.0.0.1",
                                   "-U", "gateway"], capture_output=True).returncode == 0
        wait(ready)
        config = {
            "serverConfig": {"node.environment": "test", "http-server.http.port": 8080,
                             "http-server.process-forwarded": "true"},
            "routingRules": {"rulesEngineEnabled": False},
            "dataStore": {"jdbcUrl": "jdbc:postgresql://postgres:5432/gateway",
                          "user": "gateway", "password": secret, "driver": "org.postgresql.Driver"},
            "monitor": {"taskDelay": "3s", "checkInactiveBackends": True},
            "clusterStatsConfiguration": {"monitorType": mode},
            "backendState": {"username": "gateway_monitor", "ssl": True,
                             "password": (self.private / "gateway_monitor.password").read_text()},
        }
        if oauth2 is not None:
            self.database = db
            config["serverConfig"]["http-server.log.enabled"] = "false"
            config["routing"] = {"forwardedHeadersEnabled": True}
            if oauth2:
                config["routing"]["oauth2RoutingEnabled"] = True
            config["dataStore"]["oauth2RoutingRetention"] = "20m"
        if not forwarded:
            config["routing"] = {"forwardedHeadersEnabled": False}
        config_file = self.private / "gateway.yaml"
        config_file.write_text(json.dumps(config))
        # Install the ephemeral public CA in this isolated JVM only. Use the
        # pinned image JDK for both keytool and Gateway. No host trust changes.
        start = """set -eu
        java -version 2>&1 | grep 'version "25[."]'
        keytool -importcert -noprompt -alias nr -file /tmp/nr-ca.pem -keystore /tmp/nr.p12 -storepass changeit
        exec java -Djavax.net.ssl.trustStore=/tmp/nr.p12 -Djavax.net.ssl.trustStorePassword=changeit \
          -jar /usr/lib/trino-gateway/gateway-ha-jar-with-dependencies.jar /etc/trino-gateway/config.yaml
        """
        container = docker(*base, "-d", "--add-host", "auth.test:host-gateway",
                           "-p", "127.0.0.1::8080",
                           "-v", f"{config_file}:/etc/trino-gateway/config.yaml:ro",
                           "-v", f"{self.private}/ca.pem:/tmp/nr-ca.pem:ro",
                           gateway, "sh", "-ec", start)
        self.port = int(docker("port", container, "8080/tcp").rsplit(":", 1)[1])
        def awake():
            check(docker("inspect", "-f", "{{.State.Running}}", container) == "true", "Gateway exited")
            try:
                return self.api("/api/public/backends") == []
            except (OSError, http.client.HTTPException):
                return False
        wait(awake)
        self.record(mode=mode, process=container, database=db, forwarded=forwarded, images=refs)

    def client(self, stage, user="alice"):
        nodes = json.loads((self.root / f"{stage}-roles.json").read_text())
        return Client(self.private, nodes[0]["ready"]["https_port"], user)

    def detail(self, stage, qid, present=True):
        status, _, body = self.client(stage).request("GET", "/v1/query/" + qid)
        if not present:
            check(status == 410, f"query unexpectedly visible in {stage}: {status}")
            return
        check(status == 200, "query detail")
        value = json.loads(body)
        check(value["queryId"] == qid, "wrong original FE")
        return value["state"]

    def monitor_ids(self):
        rows = self.client("primary", "gateway_monitor").sql(
            """SELECT query_id, CAST("end" AS VARCHAR) FROM system.runtime.queries
            WHERE "user" = 'gateway_monitor' AND state='FINISHED' AND "end" IS NOT NULL
              AND lower(query) LIKE '%count(*) as count%from runtime.queries%'
              AND lower(query) NOT LIKE '%select query_id%' ORDER BY "end" DESC""")
        return dict(rows)

    def sample(self, qid, busy):
        before = self.monitor_ids()
        def poll():
            current = self.monitor_ids()
            new = [item for item in current if item not in before]
            state = self.state("blue")
            if not new or state["trinoStatus"] != "HEALTHY":
                return False
            n = state["runningQueryCount"] + state["queuedQueryCount"]
            if (n > 0) != busy:
                return False
            query = self.detail("primary", qid)
            check(query in (LIVE if busy else ("FINISHED",)), "wrong original state")
            if busy and query not in COUNTED:
                return False
            self.record(sample=new[0], ended=current[new[0]], query=qid, state=query, count=n)
            return True
        wait(poll)

    def permissions(self, stage):
        monitor = self.client(stage, "gateway_monitor")
        user = self.client(stage)
        page = user.submit(SQL)
        path = self.private / "system.json"
        original = path.read_text()
        rules = json.loads(original)
        rule = next(row for row in rules["queries"] if row["user"] == "gateway_monitor")
        def install(text):
            temp = path.with_suffix(".new")
            temp.write_text(text)
            temp.replace(path)
        def allowed():
            p = monitor.submit("SELECT 1")
            while "nextUri" in p:
                p = monitor.fetch(p)
            error = p.get("error", {}).get("errorName")
            check(error in (None, "PERMISSION_DENIED"), "unexpected monitor error")
            return error is None
        sql = ("SELECT state, COUNT(*) as count FROM system.runtime.queries "
               "WHERE user != 'gateway_monitor' AND date_diff('hour',created,now()) <= 1 GROUP BY state")
        def sees():
            return sum(int(n) for state, n in monitor.sql(sql) if state in COUNTED)
        try:
            check(sees() > 0, "monitor cannot see client")
            rule["allow"] = ["view"]
            install(json.dumps(rules))
            wait(lambda: not allowed())
            rule["allow"] = ["execute"]
            install(json.dumps(rules))
            wait(allowed)
            check(not sees(), "unexpected visible query")
            check(self.detail(stage, page["id"]) in LIVE, "client already ended")
            install(original)
            wait(sees)
            self.record(stage=stage, permissions=["both", "view", "execute", "restored"])
        finally:
            install(original)
            user.cancel(page)

    def switch(self):
        blue, green = self.client("primary"), self.client("green")
        for stage in ("primary", "green"):
            seed(self.client(stage, "etl"), 1024)
            check(self.client(stage).sql("SELECT count(*) FROM lake.demo.pages") == [[1024]], "seed")
            self.permissions(stage)
        self.start("INFO_API", forwarded=False)
        self.add("blue", blue.origin)
        self.healthy("blue")
        with tls_edge(self.private, self.port) as port:
            c = Client(self.private, port)
            page = c.submit("SELECT 1")
            check(urlsplit(page["infoUri"]).netloc == urlsplit(blue.origin).netloc, "forwarding not disabled")
            c.cancel(page)
        self.start("JDBC")
        self.add("blue", blue.origin)
        self.add("green", green.origin, False)
        self.healthy("blue")
        self.healthy("green")
        with tls_edge(self.private, self.port) as port:
            client = Client(self.private, port)
            origin = client.origin + "/lake"
            page = client.submit(SQL)
            qid = page["id"]
            self.detail("primary", qid)
            self.detail("green", qid, False)
            page = client.fetch(page, origin)
            self.api("/gateway/backend/activate/green", {})
            self.healthy("green")
            self.api("/gateway/backend/deactivate/blue", {})
            self.healthy("blue")
            other = client.submit("SELECT current_user")
            self.detail("green", other["id"])
            self.detail("primary", other["id"], False)
            check(drain(client, other, origin) == [["alice"]], "green result")
            self.sample(qid, True)
            n = pages = 0
            while True:
                check("error" not in page and page["infoUri"] == origin + "/v1/query/" + qid, "blue origin")
                if page.get("data"):
                    pages += 1
                    for who, k, text in page["data"]:
                        n += 1
                        check((who, k, text) == ("alice", n, "x"*65536), "blue data")
                if not page.get("nextUri"):
                    break
                page = client.fetch(page, origin)
            check(n == 1024 and pages > 1, "incomplete blue results")
            status, _, body = client.request("GET", "/lake/v1/query/" + qid)
            check(status == 200 and json.loads(body)["state"] == "FINISHED", "blue history")
            self.sample(qid, False)
            self.record(blue=qid, green=other["id"], pages=pages, rows=n)
        (self.private / "gateway.port").write_text(str(self.port))

    def after(self):
        self.port = int((self.private / "gateway.port").read_text())
        self.healthy("green")
        with tls_edge(self.private, self.port) as port:
            client = Client(self.private, port)
            page = client.submit("SELECT count(*) FROM lake.demo.pages")
            check(drain(client, page, client.origin + "/lake") == [[1024]], "green after blue exit")
            self.detail("green", page["id"])
            self.record(after=page["id"])


def drain(client, page, origin):
    rows = []
    while True:
        check("error" not in page, "routed request failed")
        rows.extend(page.get("data", []))
        if not page.get("nextUri"):
            return rows
        page = client.fetch(page, origin)


if __name__ == "__main__":
    gateway = Gateway(Path(sys.argv[1]), Path(sys.argv[2]))
    {"switch": gateway.switch, "after": gateway.after, "cleanup": gateway.cleanup}[sys.argv[3]]()
