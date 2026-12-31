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

"""Exercise actual SQL requests and compare the original 484 clients and server."""
import base64
from contextlib import contextmanager
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import sys
import threading
import time
import traceback
from urllib.parse import urlsplit

from idp import Server, read, token, write

METHODS = "http-server.authentication.type"
PREFIX = "http-server.authentication.oauth2."
PATH = "/v1/statement"
SQL = "SELECT current_user"
ORDERS = {"jwt-first": "JWT,OAUTH2,PASSWORD", "oauth-first": "OAUTH2,JWT,PASSWORD",
          "password-first": "PASSWORD,OAUTH2,JWT"}


def check(ok, message):
    if not ok:
        raise AssertionError(message)


def configure(directory, phase):
    endpoints = read(directory / "endpoints.json")
    issuer = endpoints["issuer"]
    properties = {METHODS: ORDERS.get(phase, "OAUTH2")}
    options = {"issuer": issuer, "client-id": "analytics", "client-secret": "$" + "{ENV:SQL_OAUTH_CLIENT_SECRET}",
               "principal-field": "email", "user-mapping.pattern": "^([^@]+)@example[.]com$",
               "scopes": "openid,email"}
    if not phase.startswith("discovery"):
        options.update({"oidc.discovery": "false", "auth-url": issuer + "/authorize",
                        "token-url": endpoints["token"], "jwks-url": issuer + "/jwks"})
        if not phase.startswith("local"):
            options["userinfo-url"] = issuer + "/userinfo"
        if phase == "static-logout":
            options["end-session-url"] = issuer + "/logout"
        if phase == "local-rotated":
            options["jwt-type"] = "at+jwt"
    if phase.startswith(("browser-", "refresh-")):
        options.update({"auth-url": endpoints["token"].removesuffix("/token") + "/authorize",
                        "token-url": endpoints["token"].replace("auth.test", "127.0.0.1"),
                        "domain-hint": "example.com"})
        if phase in ("browser-prefix", "refresh-root"):
            properties["http-server.process-forwarded"] = "ACCEPT"
        if phase == "browser-local" or phase.startswith("refresh-local"):
            del options["userinfo-url"]
        if phase in ("browser-plain", "refresh-plain", "refresh-restart"):
            options["scopes"] = "email"
        if phase.startswith("refresh-"):
            options["refresh-tokens"] = "false" if phase.endswith("-off") else "true"
            if phase == "refresh-job":
                # The job client reaches the provider through the private Docker network.
                options["token-url"] = endpoints["token"]
        if phase == "browser-timeout":
            options["challenge-timeout"] = "5s"
    if phase in ORDERS:
        properties["http-server.authentication.jwt.key-file"] = str(directory / "monitor.pem")
    properties.update({PREFIX + key: value for key, value in options.items()})
    write(directory / "properties.json", properties)
    write(directory / "control.json", dict(logout=phase == "discovery",
                                           transient=phase == "discovery-no-logout",
                                           key="second" if phase == "local-rotated" else "first"))


def docker(*args, required=True):
    return subprocess.run(["docker", *args], timeout=100, check=required, capture_output=True)


def cleanup(directory):
    if not (directory / "label").exists():
        return
    label = (directory / "label").read_text()
    query = ["ps", "--no-trunc", "-aq", "--filter", "label=" + label]
    for cid in docker(*query).stdout.decode().splitlines():
        docker("rm", "-f", "-v", cid, required=False)
    check(not docker(*query).stdout.strip(), "unreleased OAuth container")


def preview(directory):
    """Check selection before the issuer is contacted."""
    etc = directory / "preview"
    etc.mkdir()
    (etc / "node.properties").write_text(
        "node.environment=oauth_test\nnode.id=preview\nnode.internal-address=127.0.0.1\n"
        f"node.bind-ip=127.0.0.1\nnode.data-dir={directory}\n")
    (etc / "novarocks.properties").write_text("")
    fields = read(directory / "properties.json")
    fields.update({"coordinator": "true", "http-server.https.enabled": "true",
                   "http-server.https.keystore.path": str(directory / "server.pem"),
                   "internal-communication.shared-secret": (directory / "internal.secret").read_text()})
    env = dict(os.environ, SQL_OAUTH_CLIENT_SECRET=(directory / "server.secret").read_text())
    for supplied in (False, True):
        if supplied:
            fields[PREFIX + "end-session-url"] = fields[PREFIX + "issuer"] + "/logout"
        (etc / "config.properties").write_text("".join(f"{k}={v}\n" for k, v in fields.items()))
        result = subprocess.run([(directory / "binary").read_text(), "run", "--etc-dir", etc,
                                 "--print-config", "--format", "json"], env=env,
                                capture_output=True, timeout=30)
        check(result.returncode == int(supplied) and
              json.loads(result.stdout)["outcome"] == ("rejected" if supplied else "prepared"),
              "static-only logout setting")
        if supplied:
            check((PREFIX + "end-session-url").encode() in result.stdout + result.stderr,
                  "unused static property diagnosis")
        check((directory / "server.secret").read_bytes() not in result.stdout + result.stderr,
              "OAuth client secret in preview")


def connect(directory, port):
    tls = ssl.create_default_context(cafile=str(directory / "ca.pem"))
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    conn.connect()
    conn.sock = tls.wrap_socket(conn.sock, server_hostname="auth.test")
    return conn


def request(directory, port, method, path, body=b"", headers=None):
    conn = connect(directory, port)
    try:
        fields = dict(headers or {})
        if not any(k.lower() == "host" for k in fields):
            fields["Host"] = f"auth.test:{port}"
        conn.request(method, path, body, fields)
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


def stock(probe):
    """Use a separate table on the private REST network and the bound 484 image."""
    directory, lake = probe.directory, probe.lake
    mount = directory / ("stock-" + probe.phase)
    mount.mkdir()
    for name in ("server.pem", "ca.pem", "groups", "rules.json", "internal.secret", "server.secret"):
        (mount / name).write_bytes((directory / name).read_bytes())
    (mount / "lake.properties").write_text(f"""connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://rest-mv:8181
iceberg.rest-catalog.warehouse={lake['warehouse']}
fs.s3.enabled=true
s3.endpoint=http://minio:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key={lake['access']}
s3.aws-secret-key={lake['secret']}
""")
    properties = read(directory / "properties.json")
    if probe.phase == "ui-oauth":
        properties.update({PREFIX + "issuer": properties[PREFIX + "issuer"].replace("127.0.0.1", "auth.test"),
                           PREFIX + "jwks-url": properties[PREFIX + "jwks-url"].replace("127.0.0.1", "auth.test"),
                           PREFIX + "userinfo-url": properties[PREFIX + "userinfo-url"].replace("127.0.0.1", "auth.test"),
                           PREFIX + "token-url": probe.endpoint, "http-server.process-forwarded": "true"})
    elif probe.phase == "ui-jwt":
        (mount / "first.pem").write_bytes((directory / "first.pem").read_bytes())
        properties["http-server.authentication.jwt.key-file"] = "/probe/first.pem"
        properties["http-server.process-forwarded"] = "true"
    elif probe.phase == "session-authorization":
        for name in ("monitor.pem", "resources.json"):
            source = directory if name == "monitor.pem" else probe.root
            (mount / name).write_bytes((source / name).read_bytes())
        properties["http-server.authentication.jwt.key-file"] = "/probe/monitor.pem"
    else:
        issuer = properties[PREFIX + "issuer"].replace("127.0.0.1", "auth.test")
        properties.update({PREFIX + "issuer": issuer, PREFIX + "oidc.discovery": "false",
                           PREFIX + "auth-url": issuer + "/authorize", PREFIX + "jwks-url": issuer + "/jwks",
                           PREFIX + "token-url": probe.endpoint, PREFIX + "userinfo-url": issuer + "/userinfo"})
    properties.update({"internal-communication.shared-secret": "$" + "{ENV:INTERNAL_SECRET}",
                       "http-server.https.enabled": "true", "http-server.https.port": "8443",
                       "http-server.https.keystore.path": "/probe/server.pem",
                       "http-server.authentication.allow-insecure-over-http": "false",
                       "web-ui.enabled": "true" if probe.phase in ("ui-jwt", "ui-oauth") else "false"})
    if probe.phase == "browser-root" or probe.phase.startswith("refresh-"):
        properties[PREFIX + "auth-url"] = probe.authorize
        properties["http-server.process-forwarded"] = "true"
        if probe.phase.startswith("refresh-local"):
            del properties[PREFIX + "userinfo-url"]
    (mount / "extra").write_text("\n" + "".join(f"{k}={v}\n" for k, v in properties.items()))
    # Trino runs as its image user. Only the bind mount needs to be readable
    # by that UID. Its parent remains private to the scenario on the host.
    mount.chmod(0o755)
    for path in mount.iterdir():
        path.chmod(0o444)
    boot = """cp -R /etc/trino /tmp/oauth
cd /tmp/oauth
rm -rf catalog
mkdir catalog
cp /probe/lake.properties catalog/lake.properties
cat /probe/extra >> config.properties
printf 'group-provider.name=file\\nfile.group-file=/probe/groups\\n' > group-provider.properties
printf 'access-control.name=file\\nsecurity.config-file=/probe/rules.json\\n' > access-control.properties
export INTERNAL_SECRET=$(cat /probe/internal.secret)
export SQL_OAUTH_CLIENT_SECRET=$(cat /probe/server.secret)
cd /usr/lib/trino
exec bin/launcher run --etc-dir /tmp/oauth"""
    if probe.phase in ("browser-root", "ui-oauth") or probe.phase.startswith("refresh-"):
        boot = boot.replace("cd /tmp/oauth", """cd /tmp/oauth
keytool -importcert -noprompt -alias provider -file /probe/ca.pem -keystore /tmp/provider.jks -storepass changeit
printf '\\n-Djavax.net.ssl.trustStore=/tmp/provider.jks\\n-Djavax.net.ssl.trustStorePassword=changeit\\n' >> jvm.config""")
    if probe.phase == "session-authorization":
        boot = boot.replace("cd /tmp/oauth", """cd /tmp/oauth
printf 'resource-groups.configuration-manager=file\\nresource-groups.config-file=/probe/resources.json\\n' > resource-groups.properties""")
    cid = docker(*probe.run_args, "--log-driver=none", "-d", "-p", "127.0.0.1::8443", "--entrypoint", "/bin/bash",
                 "--mount", f"type=bind,src={mount},dst=/probe,readonly",
                 probe.image, "-ec", boot).stdout.decode().strip()
    port = int(docker("port", cid, "8443/tcp").stdout.decode().splitlines()[0].split(":")[-1])
    while docker("inspect", "-f", "{{.State.Running}}", cid).stdout.strip() == b"true":
        try:
            status, _, data = request(directory, port, "GET", "/v1/info")
            if status == 200 and json.loads(data)["starting"] is False:
                check(json.loads(data)["nodeVersion"]["version"] == "484", "Trino server version")
                return port
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(0.5)
    raise RuntimeError("Trino reference server did not start")


# A TLS endpoint observed by real clients. The upstream is fixed and redirects
# are left to the driver. Never retain client headers, bodies or challenge URLs.
class Edge(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def forward(self):
        probe = self.server.probe
        size = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(size)
        secret = (probe.directory / "nightly.secret").read_bytes()
        if (secret in self.raw_requestline + self.headers.as_bytes() + body
                or self.headers.get("Authorization", "").startswith("Basic ")):
            probe.leaked = True
            self.send_error(400)
            return
        skip = {"connection", "transfer-encoding", "content-length", "accept-encoding"}
        headers = {key: value for key, value in self.headers.items() if key.lower() not in skip}
        headers["Accept-Encoding"] = "identity"
        flow = probe.flow
        observe = probe.observe(self.command, self.path, headers, body) if probe.observe else None
        upstream = flow.before(self.command, self.path, headers) if flow else self.path
        status, response, data = request(probe.directory, probe.port, self.command, upstream,
                                         body, headers)
        if flow:
            flow.after(self.command, self.path, status, response, data)
        if observe:
            observe(status, response, data)
        item = dict(method=self.command, status=status, user="X-Trino-User" in self.headers,
                    original="X-Trino-Original-User" in self.headers,
                    bearer=self.headers.get("Authorization", "").startswith("Bearer "))
        if self.command == "POST" and status == 200:
            page = json.loads(data)
            item["state"] = page["stats"]["state"]
            item["has_id"] = bool(page.get("id"))
        probe.calls.append(item)
        self.send_response(status)
        for key, value in response.items():
            if key.lower() not in skip:
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    do_GET = do_POST = do_HEAD = do_DELETE = do_PUT = forward


@contextmanager
def edge(probe):
    with Server(("127.0.0.1" if probe.phase.startswith("ui-jwt") else "", 0), Edge) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(probe.directory / "server.pem")
        server.socket = context.wrap_socket(server.socket, server_side=True)
        server.probe = probe
        server.event = lambda action, status: probe.calls.append(dict(method="error", status=status))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"https://auth.test:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


# Java source mode keeps the test on the exact driver selected by the runner.
JDBC = """
import java.nio.file.*;
import java.sql.*;
import java.util.Properties;
class OAuthProbe {
    public static void main(String[] args) throws Exception {
        var p = new Properties();
        try (var input = Files.newInputStream(Path.of("/probe/driver.properties"))) {
            p.load(input);
        }
        try (var c = DriverManager.getConnection("jdbc:trino://" + args[0], p);
             var s = c.createStatement(); var r = s.executeQuery("SELECT current_user")) {
            if (!r.next() || !"etl".equals(r.getString(1)) || r.next()) {
                throw new AssertionError("Unexpected mapped user");
            }
            System.out.println("JDBC_OK");
        }
    }
}
"""


class Probe:
    def __init__(self, directory, root, phase, port, report):
        self.directory, self.root = directory, root
        self.phase, self.port = phase, port
        self.report = report
        reference = read(directory / "reference.json")
        image, driver = reference["trino_image"], reference["trino_jdbc_driver"]
        self.image = image["image_id"]
        self.jar = Path(driver["path"])
        check(image["version"] == "484" and self.image.startswith("sha256:"), "bound image")
        check(hashlib.sha256(self.jar.read_bytes()).hexdigest() == driver["sha256"], "bound driver")
        self.lake = read(directory / "lake.json")
        self.endpoint = read(directory / "endpoints.json")["token"]
        self.run_args = ["run", "--pull=never", "--network", self.lake["network"],
                         "--label", (directory / "label").read_text(), "--add-host", "auth.test:host-gateway"]
        self.etl = (directory / "opaque").read_text()
        self.monitor = (directory / "monitor.jwt").read_text()
        self.calls = []
        self.flow = None
        self.observe = None
        self.leaked = False
        self.nova = True

    def events(self):
        return [json.loads(line) for line in (self.root / "provider.jsonl").read_text().splitlines()]

    def request(self, method, path=PATH, bearer=None, sql="", headers=None):
        fields = dict(headers or {})
        if bearer:
            fields["Authorization"] = "Bearer " + bearer
        return request(self.directory, self.port, method, path, sql.encode(), fields)

    def abandon_poll(self, path):
        conn = connect(self.directory, self.port)
        try:
            conn.request("GET", path, headers={"Host": f"auth.test:{self.port}"})
            conn.sock.settimeout(1)
            try:
                conn.getresponse()
            except TimeoutError:
                return
            raise AssertionError("expected pending poll before disconnect")
        finally:
            conn.close()

    def challenge(self):
        status, headers, _ = self.request("POST", sql=SQL)
        check(status == 401, "anonymous SQL accepted")
        challenges = headers.get_all("WWW-Authenticate", [])
        order = ["PASSWORD" if value.startswith("Basic ") else
                 "OAUTH2" if "x_token_endpoint" in value else "JWT" for value in challenges]
        check(order == ORDERS.get(self.phase, "OAUTH2").split(","), "challenge order")
        oauth = challenges[order.index("OAUTH2")]
        fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', oauth))
        expected = {"x_token_endpoint", "scope", "x_redirect_server", "x_token_server"}
        check(oauth.startswith("Bearer ") and set(fields) == expected, "OAuth challenge shape")
        check(fields["x_token_endpoint"] == self.endpoint and
              set(fields["scope"].split()) == {"email", "openid"}, "issuer hint")
        self.report["challenge"] = order

    def pages(self, sql, bearer, denied=False):
        fields = {"X-Trino-User": "other", "X-Trino-Original-User": "other"} if denied else {}
        code, _, data = self.request("POST", bearer=bearer, sql=sql, headers=fields)
        check(code == 200, "statement response")
        page = json.loads(data)
        identifier = page["id"]
        first = page["stats"]["state"]
        rows = []
        while True:
            rows.extend(page.get("data") or [])
            if not page.get("nextUri"):
                break
            next_page = urlsplit(page["nextUri"])
            path = next_page.path + ("?" + next_page.query if next_page.query else "")
            code, _, data = self.request("GET", path, bearer)
            check(code == 200, "cursor response")
            page = json.loads(data)
        if denied:
            check(first == ("FAILED" if self.nova else "QUEUED"), "proxy refusal stage")
            check(page["stats"]["state"] == "FAILED" and
                  page["error"]["errorName"] == "PERMISSION_DENIED", "proxy refusal")
            status, _, _ = self.request("GET", "/v1/query/" + identifier, self.monitor)
            check(status == (410 if self.nova else 200), "registration of denied statement")
            self.report["denied"] = dict(first=first, final="FAILED", detail=status)
        else:
            check(not page.get("error"), "unexpected SQL failure")
        return rows

    def run_client(self, origin, driver, case, sql=SQL):
        private = self.directory
        preset = case in ("preissued", "omitted-user")
        fixed = case in ("fixed", "conflict")
        endpoint = self.endpoint + ("?fixed=1" if case == "fixed" else "/conflict")
        scope = case == "scope"
        missing_hint = self.phase == "jwt-first" and not fixed and not preset
        rejected = case in ("omitted-user", "conflict", "rejected") or missing_hint
        job = (private / "nightly.secret").read_text()
        if driver == "cli":
            args = ["--server", origin, "--truststore-path", "/probe/ca.pem", "--output-format",
                    "CSV", "--execute", sql]
            if case != "omitted-user":
                args += ["--user", "etl"]
            if preset:
                (private / "cli.properties").write_text("access-token=" + self.etl + "\n")
                command = "export TRINO_CONFIG=/probe/cli.properties"
            else:
                command = 'export TRINO_OAUTH2_CLIENT_SECRET="$(cat /probe/nightly.secret)"'
                args += ["--oauth2-client-id", "nightly", "--oauth2-client-secret"]
                if fixed:
                    args += ["--oauth2-token-endpoint", endpoint]
                if scope:
                    args += ["--oauth2-scope", "warehouse"]
            # Keep generated credentials out of argv and Docker's environment metadata.
            args = ["-ec", command + '; exec /usr/bin/trino "$@"', "trino", *args]
            mounts = ["ca.pem", "cli.properties" if preset else "nightly.secret"]
            entry = "/bin/sh"
        else:
            settings = dict(SSL="true", SSLTrustStorePath="/probe/ca.pem",
                            validateConnection="true" if preset else "false")
            if preset:
                settings["accessToken"] = self.etl
            else:
                settings.update(user="etl", oauth2ClientId="nightly", oauth2ClientSecret=job)
                if fixed:
                    settings["oauth2TokenEndpoint"] = endpoint
                if scope:
                    settings["oauth2Scope"] = "warehouse"
            (private / "driver.properties").write_text("".join(f"{k}={v}\n" for k, v in settings.items()))
            (private / "OAuthProbe.java").write_text(JDBC)
            mounts = ["ca.pem", "driver.properties", "OAuthProbe.java"]
            entry = "java"
            args = ["--class-path", "/probe/driver.jar", "/probe/OAuthProbe.java", urlsplit(origin).netloc]
        binds = [arg for name in mounts
                 for arg in ("--mount", f"type=bind,src={private / name},dst=/probe/{name},readonly")]
        if driver == "jdbc":
            binds += ["--mount", f"type=bind,src={self.jar},dst=/probe/driver.jar,readonly"]
        baseline = len(self.events())
        self.calls = []
        mode = read(private / "control.json")
        write(private / "control.json", dict(mode, reject=case == "rejected"))
        try:
            proc = docker(*self.run_args, "--rm", "--user", str(os.getuid()), *binds, "--entrypoint",
                          entry, self.image, *args, required=False)
        finally:
            write(private / "control.json", mode)
        calls = self.calls
        grants = [e for e in self.events()[baseline:] if e["action"] == "token"]
        receipt = dict(driver=driver, case=case, exit=proc.returncode, calls=calls, grants=grants)
        self.report.setdefault("clients", []).append(receipt)
        check(not self.leaked and all(c["method"] != "error" for c in calls), "edge failed")
        check((proc.returncode != 0) == rejected, "official client outcome")
        if not rejected and case != "insert":
            expected = b'"etl"' if driver == "cli" else b"JDBC_OK"
            check(proc.stdout.strip() == expected, "mapped client result")
            receipt["identity"] = "etl"
        if driver == "jdbc" and preset:
            heads = [c for c in calls if c["method"] == "HEAD"]
            check(len(heads) == 1 and heads[0]["status"] == 200 and not heads[0]["user"]
                  and not heads[0]["original"], "JDBC connection validation")
        posts = [c for c in calls if c["method"] == "POST"]
        statuses = ([200] if preset else [401] if missing_hint or case == "conflict" else
                    [401, 401] if case == "rejected" else [401, 200])
        check([c["status"] for c in posts] == statuses, "client POST sequence")
        check([c["bearer"] for c in posts] == ([True] if preset else [False, True][:len(statuses)]),
              "client authentication sequence")
        if case == "omitted-user":
            check(posts[0]["user"] and posts[0]["original"] and
                  posts[0]["state"] == ("FAILED" if self.nova else "QUEUED"), "CLI default user")
        if driver == "jdbc" and preset:
            check(not posts[0]["user"] and not posts[0]["original"], "JDBC inferred identity")
        if preset or missing_hint or case == "conflict":
            check(not grants, "unexpected client grant")
        else:
            expected = ["warehouse"] if scope else [] if self.phase == "jwt-first" else ["email", "openid"]
            check(len(grants) == 1 and grants[0]["scope"] == expected and grants[0]["fixed"] == fixed,
                  "token grant scope and endpoint")

    def official(self, cases):
        with edge(self) as origin:
            for driver in ("cli", "jdbc"):
                for case in cases:
                    if case != "omitted-user" or driver == "cli":
                        self.run_client(origin, driver, case)


    def write_once(self):
        schema = "candidate" if self.nova else "reference"
        table = f"lake.{schema}.orders"
        self.pages(f"CREATE SCHEMA lake.{schema}", self.monitor)
        self.pages(f"CREATE TABLE {table} (id bigint, region varchar, amount bigint)", self.monitor)
        insert = f"INSERT INTO {table} VALUES (103, 'east', 40)"
        status, _, _ = self.request("HEAD", bearer=self.etl, headers={
            "X-Trino-Original-User": "other", "X-Trino-User": "other"})
        check(status == (403 if self.nova else 200), "proxy validation status")
        self.report["proxy_head"] = status
        self.pages(insert, self.etl, denied=True)
        check(not self.pages(f"SELECT * FROM {table}", self.monitor), "denied write applied")
        status, _, _ = self.request("POST", sql=insert)
        check(status == 401, "anonymous write challenge")
        status, _, _ = self.request("POST", bearer=(self.directory / "missing").read_text(), sql=insert)
        check(status == 401, "missing principal")
        marker = insert.replace("'", "''")
        history = f"SELECT count(*) FROM system.runtime.queries WHERE query = '{marker}'"

        def registrations():
            return int(self.pages(history, self.monitor)[0][0])

        before = registrations()
        check(before == int(not self.nova), "anonymous SQL registration")
        with edge(self) as origin:
            self.run_client(origin, "cli", "insert", insert)
        check(registrations() == before + 1, "duplicate SQL registration")
        rows = self.pages(f"SELECT * FROM {table}", self.monitor)
        check(len(rows) == 1 and [str(v) for v in rows[0]] == ["103", "east", "40"], "one write")
        self.report["insert"] = dict(registrations=1, rows=rows)

    def compare(self):
        self.challenge()
        rows = self.pages("SELECT current_user, current_groups()", self.etl)
        check(rows == [["etl", ["loaders"]]], "mapped SQL identity and groups")
        self.report["identity"] = rows
        self.official(["preissued", "default", "scope", "fixed", "conflict", "rejected", "omitted-user"])
        self.write_once()

    def local(self):
        rotated = self.phase == "local-rotated"
        current = "second" if rotated else "first"
        other = "first" if rotated else "second"
        typ = "AT+JWT" if rotated else "JWT"
        now = int(time.time())
        tests = [
            ("normal", current, {}, 200),
            ("missing-audience", current, dict(aud=None), 200),
            ("empty-audience", current, dict(aud=[]), 200),
            ("different-audience", current, dict(aud=["warehouse"]), 401),
            ("missing-email", current, dict(email=None), 401),
            ("uncertain-clock", current, dict(exp=now - 5), 200),
            ("expired", current, dict(exp=now - 600), 401),
            ("wrong-type", current, dict(typ="unexpected"), 401),
            ("no-type", current, dict(typ=None), 401 if rotated else 200),
            ("unpublished-key", other, {}, 401),
        ]
        for label, name, values, expected in tests:
            value = token(self.directory, name, **{"typ": typ, **values})
            status, _, _ = self.request("HEAD", bearer=value)
            self.report[label] = status
            check(status == expected, label)
        check(self.pages(SQL, token(self.directory, current, typ=typ)) == [["etl"]], "local mapping")

    def run(self):
        if self.phase == "session-authorization":
            from session_authorization import exercise
            for engine in ("novarocks", "trino"):
                if engine == "trino":
                    self.port = stock(self)
                    self.nova = False
                with edge(self) as origin:
                    exercise(self, origin, self.report.setdefault(engine, {}))
        elif self.phase.startswith("refresh-"):
            from refresh import exercise
            self.authorize = read(self.directory / "properties.json")[PREFIX + "auth-url"]
            self.endpoint = read(self.directory / "properties.json")[PREFIX + "token-url"]
            with edge(self) as origin:
                exercise(self, origin)
            self.endpoint = read(self.directory / "endpoints.json")["token"]
            self.port = stock(self)
            self.nova = False
            self.report = self.report.setdefault("reference", {})
            with edge(self) as origin:
                exercise(self, origin)
        elif self.phase.startswith("browser-"):
            from browser import exercise
            if self.phase == "browser-root":
                version = docker(*self.run_args, "--rm", "--entrypoint", "/usr/bin/trino",
                                 self.image, "--version").stdout
                check(b"484" in version, "Trino CLI version")
                self.report["cli_version"] = "484"
            self.authorize = read(self.directory / "properties.json")[PREFIX + "auth-url"]
            self.endpoint = read(self.directory / "properties.json")[PREFIX + "token-url"]
            with edge(self) as origin:
                exercise(self, origin, JDBC)
            if self.phase == "browser-root":
                self.endpoint = read(self.directory / "endpoints.json")["token"]
                self.port = stock(self)
                self.nova = False
                self.report = self.report.setdefault("reference", {})
                with edge(self) as origin:
                    exercise(self, origin, JDBC)
        elif self.phase == "discovery":
            preview(self.directory)
            version = docker(*self.run_args, "--rm", "--entrypoint", "/usr/bin/trino",
                             self.image, "--version").stdout
            check(b"484" in version, "Trino CLI version")
            self.report["cli_version"] = "484"
            self.compare()
            self.port = stock(self)
            self.nova = False
            self.report = self.report.setdefault("reference", {})
            self.compare()
        elif self.phase.startswith("local"):
            self.local()
        else:
            self.challenge()
            check(self.pages(SQL, self.etl) == [["etl"]], "mapped user")
            if self.phase in ORDERS:
                self.official(["default", "fixed"])
                basic = base64.b64encode(b"alice:" + (self.directory / "password").read_bytes()).decode()
                status, _, _ = self.request("HEAD", headers={"Authorization": "Basic " + basic})
                check(status == 200, "independent password method")
            if self.phase == "discovery-no-logout":
                sequence = [e["status"] for e in self.events() if e["action"] == "discovery"]
                check(sequence[-2:] == [503, 200], "discovery retry")
                mode = read(self.directory / "control.json")
                write(self.directory / "control.json", dict(mode, unavailable=True))
                try:
                    status, _, _ = self.request("HEAD", bearer=token(self.directory, "first"))
                    check(status == 401, "UserInfo failure switched to local validation")
                finally:
                    write(self.directory / "control.json", mode)
        check(not any(e["action"] in ("logout", "handler-error", "unexpected") for e in self.events()),
              "unexpected issuer request")


def main(directory, root, action, phase, port):
    os.umask(0o077)
    report = dict(phase=phase, action=action, passed=False)
    try:
        if phase.startswith("ui-oauth") and action in ("configure", "probe"):
            from web_ui_oauth2 import configure as settings, exercise
            if action == "configure":
                settings(directory, phase)
            else:
                try:
                    exercise(Probe(directory, root, phase, int(port), report))
                finally:
                    cleanup(directory)
        elif phase.startswith("ui-jwt") and action in ("configure", "probe"):
            from web_ui_jwt import configure as settings, verify
            if action == "configure":
                settings(directory, phase)
            else:
                try:
                    verify(directory, root, phase, int(port), report)
                finally:
                    cleanup(directory)
        elif action == "configure" and phase == "session-authorization":
            from session_authorization import configure as configure_session
            configure_session(directory, root)
        elif action == "configure":
            configure(directory, phase)
        elif action == "probe":
            try:
                Probe(directory, root, phase, int(port), report).run()
            finally:
                cleanup(directory)
        elif action == "cleanup":
            cleanup(directory)
        else:
            raise ValueError("unknown OAuth phase")
        report["passed"] = True
    except Exception as error:
        report["failure"] = str(error) if type(error) is AssertionError else type(error).__name__
        report["lines"] = [frame.lineno for frame in traceback.extract_tb(error.__traceback__)
                           if Path(frame.filename).parent == Path(__file__).parent]
        raise SystemExit(1) from None
    finally:
        write(root / f"oauth-{phase}.json", report)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:])
