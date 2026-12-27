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

"""Pinned TLS probes shared by the protected deployments and their edge."""
import base64
import http.client
import json
import ssl
from urllib.parse import urlsplit

SQL = "SELECT current_user, id, rpad('', 65536, 'x') FROM lake.demo.pages ORDER BY id"


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def login(private, user):
    value = user.encode() + b":" + (private / f"{user}.password").read_bytes()
    return "Basic " + base64.b64encode(value).decode()


def connect(private, port, name="auth.test", node=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.connect()
        if name:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            if node is None:
                context.load_verify_locations(cafile=str(private / "ca.pem"))
            else:
                context.load_verify_locations(cadata=(private / f"{node}-root.der").read_bytes())
                context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
            conn.sock = context.wrap_socket(conn.sock, server_hostname=name)
        return conn
    except Exception:
        conn.close()
        raise


class Client:
    def __init__(self, private, port, user="alice", scheme="https", password=True):
        self.private, self.port, self.user = private, port, user
        self.scheme, self.password = scheme, password
        self.origin = f"{scheme}://auth.test:{port}"

    def request(self, method, path, body=None, headers=(), auth=True):
        conn = connect(self.private, self.port, "auth.test" if self.scheme == "https" else None)
        try:
            conn.putrequest(method, path, skip_host=True)
            conn.putheader("Host", f"auth.test:{self.port}")
            if auth:
                conn.putheader("X-Trino-User", self.user)
                if self.password:
                    conn.putheader("Authorization", login(self.private, self.user))
            for key, value in headers.items() if isinstance(headers, dict) else headers:
                conn.putheader(key, value)
            if isinstance(body, str):
                body = body.encode()
            if body is not None:
                conn.putheader("Content-Length", str(len(body)))
            conn.endheaders(body)
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    def submit(self, statement, headers=()):
        status, _, data = self.request("POST", "/v1/statement", statement, headers)
        check(status == 200, f"POST status {status}")
        return json.loads(data)

    def fetch(self, page, origin=None, heartbeat=False):
        uri = page["nextUri"]
        check(uri.startswith((origin or self.origin) + "/v1/statement/"), "cursor origin")
        path = urlsplit(uri).path
        if heartbeat:
            check(self.request("HEAD", path, auth=False)[0] == 200, "heartbeat")
        status, _, data = self.request("GET", path, auth=False)
        check(status == 200, f"cursor returned {status}")
        following = json.loads(data)
        check(page["id"] == following["id"], "query identity")
        return following

    def sql(self, statement, headers=(), error=None):
        page = self.submit(statement, headers)
        rows = []
        while True:
            rows.extend(page.get("data", []))
            if not page.get("nextUri"):
                check(page.get("error", {}).get("errorName") == error, "unexpected SQL outcome")
                return rows
            page = self.fetch(page)

    def cancel(self, page):
        path = urlsplit(page["nextUri"]).path
        check(self.request("DELETE", path, auth=False)[0] == 204, "cancel cursor")


def seed(client, rows=64):
    client.sql("CREATE SCHEMA IF NOT EXISTS lake.demo")
    client.sql("CREATE TABLE lake.demo.pages (id BIGINT)")
    for start in range(1, rows + 1, 1024):
        values = ",".join(f"({i})" for i in range(start, min(start + 1024, rows + 1)))
        client.sql("INSERT INTO lake.demo.pages VALUES " + values)


def pages(client, prefix="", reader=None, headers=()):
    origin = client.origin + prefix
    first = page = client.submit(SQL, headers)
    rows = count = 0
    while True:
        check("error" not in page, "page failure")
        check(page["infoUri"] == origin + "/v1/query/" + first["id"], "info origin")
        if page.get("data"):
            count += 1
            for who, number, payload in page["data"]:
                rows += 1
                check((who, int(number), payload) == (client.user, rows, "x" * 65536), "page row")
        if not page.get("nextUri"):
            break
        page = (reader or client).fetch(page, origin, heartbeat=True)
    check(rows == 64 and count > 1, "multi-page terminal")
    status, _, raw = client.request("GET", urlsplit(first["infoUri"]).path)
    check(status == 200, "history")
    detail = json.loads(raw)
    check(detail["queryId"] == first["id"], "history identity")
    return dict(origin=origin, user=client.user, query=first["id"], pages=count, rows=rows, terminal=True)


def errors(private, root):
    import os
    import secrets
    import shutil
    import subprocess

    binary = (private / "binary").read_text()
    metadata = json.loads((private / "fixture.json").read_text())
    template = Path(metadata["template"])
    env = dict(os.environ, NR_PUBLIC_PEM=str(private / "server.pem"),
               NR_PASSWORDS=str(private / "passwords"), NR_GROUPS=str(private / "groups"),
               NR_SYSTEM_RULES=str(private / "system.json"), NR_LAKE_RULES=str(private / "lake.json"),
               NR_REST_URI=metadata["rest"], NR_WAREHOUSE=metadata["warehouse"],
               NR_S3_ENDPOINT=metadata["s3"], NR_S3_KEY=metadata["access"], NR_S3_SECRET=metadata["secret"],
               NR_DISCOVERY_URI="https://127.0.0.1:8443", NR_NODE_ADDRESS="127-0-0-1.ip",
               NR_BIND_IP="127.0.0.1", NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET=secrets.token_hex(32))
    sensitive = [env[key].encode() for key in ("NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET", "NR_S3_SECRET")]
    sensitive.extend(p.read_bytes() for p in private.glob("*.password"))
    results = []
    for role in ("fe", "be"):
        etc = shutil.copytree(template / role, private / ("invalid-" + role))
        env.update(NR_NODE_ID="validation-" + role, NR_DATA_DIR=str(etc / "data"))
        for filename, key, value in (
                ("password-authenticator.properties", "password-authenticator.name", "unsupported"),
                ("config.properties", "http-server.authentication.type", "UNRECOGNIZED"),
                ("config.properties", "http-server.https.keystore.path", str(private / "missing.pem"))):
            file = etc / filename
            saved = file.read_text()
            check(any(line.startswith(key + "=") for line in saved.splitlines()), "unknown fixture key")
            try:
                file.write_text("".join(f"{key}={value}\n" if line.startswith(key + "=") else line
                                        for line in saved.splitlines(keepends=True)))
                for preview in (True, False):
                    args = [binary, "run", "--etc-dir", str(etc)]
                    if preview:
                        args.extend(["--print-config", "--format", "json"])
                    result = subprocess.run(args, env=env, capture_output=True, timeout=30)
                    output = result.stdout + result.stderr
                    check(all(secret not in output for secret in sensitive), "secret in diagnostics")
                    check(result.returncode > 0, "invalid settings accepted")
                    if preview:
                        check(json.loads(result.stdout)["outcome"] == "rejected", "preview accepted")
                    check(any(token.encode() in output for token in (filename, key, value)),
                          "unrelated failure")
                    results.append(dict(role=role, file=filename, key=key, preview=preview,
                                        exit=result.returncode))
            finally:
                file.write_text(saved)
    (root / "configuration-errors.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    from pathlib import Path
    import sys
    private, root, stage = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
    name = "primary" if stage == "errors" else stage
    roles = json.loads((root / f"{name}-roles.json").read_text())
    fe = Client(private, roles[0]["ready"]["https_port"])
    check(fe.sql("SELECT current_user") == [["alice"]], "protected request")
    check(fe.request("GET", "/metrics")[0] == 403, "unauthorized management read")
    if stage == "errors":
        errors(private, root)
