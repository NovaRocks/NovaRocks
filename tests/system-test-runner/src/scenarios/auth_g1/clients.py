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

"""Run the declared 484 clients in a dedicated bridge with no host networking."""
import base64
import csv
import errno
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import sys
import time
import urllib.parse
import uuid

SQL = ("SELECT current_user, sequential_number, rpad('', 65536, 'x') "
       "FROM TABLE(sequence(1, 64)) ORDER BY sequential_number")


def check(condition, label):
    if not condition:
        raise RuntimeError(label)


def prepare(directory):
    password = secrets.token_hex(24)
    (directory / "password").write_text(password)
    with (directory / "passwords").open("w") as output:
        for user in ("alice", "bob"):
            salt = secrets.token_bytes(16)
            digest = hashlib.pbkdf2_hmac("sha1", password.encode(), salt, 10000)
            print(f"{user}:10000:{salt.hex()}:{digest.hex()}", file=output)
    (directory / "groups").write_text("analysts:alice,bob,root\n")
    (directory / "cert.conf").write_text("""[req]
distinguished_name=subject
[subject]
[ca]
basicConstraints=critical,CA:TRUE
keyUsage=critical,keyCertSign,cRLSign
[leaf]
basicConstraints=critical,CA:FALSE
extendedKeyUsage=serverAuth
subjectAltName=DNS:auth.test
""")

    def openssl(*arguments):
        subprocess.run(["openssl", *arguments], cwd=directory, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key",
            "-days", "2", "-subj", "/CN=G1 local CA", "-out", "ca.pem",
            "-config", "cert.conf", "-extensions", "ca")
    for index in (1, 2):
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-keyout", "key.pem",
                "-subj", "/CN=auth.test", "-out", "server.csr", "-config", "cert.conf")
        openssl("x509", "-req", "-days", "2", "-in", "server.csr", "-CA", "ca.pem",
                "-CAkey", "ca.key", "-set_serial", str(index), "-out", "leaf.pem",
                "-extfile", "cert.conf", "-extensions", "leaf")
        name = "server.pem" if index == 1 else "replacement.pem"
        (directory / name).write_bytes((directory / "leaf.pem").read_bytes() +
                                       (directory / "key.pem").read_bytes())


def configuration(directory, binary):
    """Check both role previews without keeping private deployment inputs."""
    support = subprocess.run([binary, "--config-support"], capture_output=True,
                             check=True, timeout=30).stdout.decode()
    for key in ("http-server.authentication.type", "management.user",
                "http-server.http.enabled", "http-server.https.enabled"):
        check(f"`{key}` | `config.properties` | coordinator, worker | supported |" in support,
              "configuration support")
    etc = directory / "role"
    etc.mkdir()
    (etc / "novarocks.properties").write_text("")
    (etc / "node.properties").write_text(
        "node.environment=auth_test\nnode.id=preview\nnode.internal-address=127.0.0.1\n"
        "node.bind-ip=127.0.0.1\n" + f"node.data-dir={directory}\n")
    (etc / "password-authenticator.properties").write_text("password-authenticator.name=ldap\n")
    (etc / "selected.properties").write_text(
        "password-authenticator.name=file\nfile.password-file=passwords\n")
    (etc / "group-provider.properties").write_text(
        f"group-provider.name=file\nfile.group-file={directory}/groups\n")
    secret = secrets.token_hex(24)
    credentials = [secret.encode(), (directory / "password").read_bytes(),
                   *(directory / "passwords").read_bytes().splitlines()]
    results = {}
    for coordinator in (True, False):
        common = f"coordinator={str(coordinator).lower()}\ninternal-communication.shared-secret={secret}\n"
        if not coordinator:
            common += "discovery.uri=http://127.0.0.1:8080\n"
        password = "http-server.authentication.type=PASSWORD\n"
        restrict = "http-server.authentication.allow-insecure-over-http=false\n"
        tls = "http-server.https.enabled=true\nhttp-server.https.keystore.path=server.pem\n"
        selected = password + "password-authenticator.config-files=etc/selected.properties\n"
        cases = [
            ("defaults", "", True),
            ("no-primary", "http-server.http.enabled=false\n", False),
            ("unsupported-plugin", password, False),
            ("password-only", selected + restrict, not coordinator),
            ("proxy", selected + restrict + "http-server.process-forwarded=ACCEPT\n", True),
            ("separate-roots", selected + tls, True),
            ("port-conflict", tls + "http-server.https.port=8080\nhttp-server.http.port=8080\n", False),
        ]
        for name, settings, accepted in cases:
            (etc / "config.properties").write_text(common + settings)
            result = subprocess.run([binary, "run", "--etc-dir", etc, "--print-config",
                                     "--format", "json"], capture_output=True, timeout=30)
            check(all(item not in result.stdout + result.stderr for item in credentials),
                  "private material in role preview")
            report = json.loads(result.stdout)
            role = "fe" if coordinator else "be"
            check(result.returncode == (0 if accepted else 1)
                  and report["outcome"] == ("prepared" if accepted else "rejected"), f"preview {role} {name}")
            results[role + "/" + name] = report["outcome"]
    return results


def upload(directory, port, disabled):
    context = ssl.create_default_context(cafile=str(directory / "ca.pem"))
    basic = base64.b64encode(b"alice:" + (directory / "password").read_bytes()).decode()

    def connection():
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        conn.connect()
        conn.sock = context.wrap_socket(conn.sock, server_hostname="auth.test")
        return conn

    def submit(pause):
        conn = connection()
        try:
            conn.putrequest("POST", "/v1/statement", skip_host=True)
            conn.putheader("Host", f"auth.test:{port}")
            conn.putheader("Authorization", "Basic " + basic)
            conn.putheader("X-Trino-User", "alice")
            conn.putheader("Content-Length", "8")
            conn.endheaders(b"SE")
            if pause:
                time.sleep(3)
                if not disabled:
                    check(conn.sock.recv(1) == b"", "stalled upload was not closed")
                    return
            for chunk in (b"LE", b"CT", b" 1"):
                if not pause:
                    time.sleep(0.85)
                conn.send(chunk)
            response = conn.getresponse()
            check(response.status == 200, "progressing upload")
            cancel = urllib.parse.urlsplit(json.loads(response.read())["nextUri"]).path
            conn.request("DELETE", cancel)
            check(conn.getresponse().status == 204, "release uploaded statement")
        finally:
            conn.close()

    submit(True)
    submit(False)


def auth_wait(directory, endpoints, connect, request, authorization):
    """Hold a real group reload until the original cursor and public route make progress."""
    group_file = directory / "groups"
    saved = group_file.read_bytes()
    replacement = directory / "group-update"

    def replace(content):
        replacement.write_bytes(content)
        replacement.replace(group_file)

    port = endpoints[0]
    submitted = connect(port, "auth.test")
    try:
        submitted.request("POST", "/v1/statement", "SELECT 1",
                          {"Host": f"auth.test:{port}", "Authorization": authorization})
        response = submitted.getresponse()
        check(response.status == 200, "before group reload")
        link = urllib.parse.urlsplit(json.loads(response.read())["nextUri"]).path
    finally:
        submitted.close()

    for target in endpoints:
        name = "auth.test" if target == port else "127.0.0.1"
        waiting = writer = None
        try:
            os.mkfifo(replacement, 0o600)
            replacement.replace(group_file)
            time.sleep(1.1)
            waiting = connect(target, name)
            waiting.request("GET", "/metrics", headers={"Authorization": authorization})
            deadline = time.monotonic() + 8
            while writer is None:
                try:
                    writer = os.open(group_file, os.O_WRONLY | os.O_NONBLOCK)
                except OSError as error:
                    if error.errno != errno.ENXIO or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
            check(request(target, name, "/v1/info") == 200, "public probe during authentication")
            check(request(port, "auth.test", link, "HEAD") == 200, "pending heartbeat")
            waiting.close()
        finally:
            replace(saved)
            if writer is not None:
                try:
                    os.write(writer, saved)
                finally:
                    os.close(writer)
            if waiting is not None:
                waiting.close()
        check(request(target, name, "/metrics", authenticated=True) == 200, "after disconnect")

    try:
        replace(b"invalid-group-record")
        time.sleep(1.1)
        check(request(port, "auth.test", "/v1/statement", "HEAD", True) == 503, "expired groups")
        check(request(port, "auth.test", link, "DELETE") == 204, "pending cancellation")
    finally:
        replace(saved)
    check(request(port, "auth.test", "/v1/statement", "HEAD", True) == 200, "group recovery")


def direct_tls(directory, port, report):
    endpoints = json.loads((directory / "endpoints.json").read_text())
    password = (directory / "password").read_text()
    authorization = "Basic " + base64.b64encode(("alice:" + password).encode()).decode()

    def connect(target, name, version=ssl.TLSVersion.TLSv1_3):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        if name == "auth.test":
            context.load_verify_locations(cafile=str(directory / "ca.pem"))
        else:
            context.load_verify_locations(cadata=(directory / "node.der").read_bytes())
            context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
        context.minimum_version = context.maximum_version = version
        context.set_alpn_protocols(["http/1.1"])
        connection = http.client.HTTPConnection("127.0.0.1", target, timeout=10)
        connection.connect()
        try:
            connection.sock = context.wrap_socket(connection.sock, server_hostname=name)
            check(connection.sock.selected_alpn_protocol() in (None, "http/1.1"), "ALPN")
            return connection
        except Exception:
            connection.close()
            raise

    def handshake(target, name, version=ssl.TLSVersion.TLSv1_3):
        connection = connect(target, name, version)
        try:
            return hashlib.sha256(connection.sock.getpeercert(binary_form=True)).hexdigest()
        finally:
            connection.close()

    def request(target, name, path, method="GET", authenticated=False):
        connection = connect(target, name)
        try:
            headers = {"Host": f"{name}:{target}"}
            if authenticated:
                headers["Authorization"] = authorization
            connection.request(method, path, headers=headers)
            response = connection.getresponse()
            response.read()
            if response.status == 401:
                check('Basic realm="Trino"' in response.headers.get("WWW-Authenticate", ""), "challenge")
            return response.status
        finally:
            connection.close()

    auth_wait(directory, endpoints, connect, request, authorization)
    report["authentication"] = "public info and heartbeat during reload, disconnect, 503 and recovery"
    upload(directory, port, False)
    report["upload"] = "idle closed, progress preserved"
    first = handshake(port, "auth.test")
    check(first == handshake(port, "auth.test", ssl.TLSVersion.TLSv1_2), "TLS 1.2")
    nodes = {}
    for target in endpoints:
        digest = handshake(target, "127.0.0.1")
        check(digest != first and digest == handshake(target, "127-0-0-1.ip"), "automatic name")
        nodes[target] = digest
        check(request(target, "127.0.0.1", "/v1/info") == 200, "public info")
        for method in ("GET", "HEAD"):
            check(request(target, "127.0.0.1", "/metrics", method) == 401, "metrics authorization")
            check(request(target, "127.0.0.1", "/metrics", method, True) == 200, "metrics identity")
    worker = connect(endpoints[1], "127.0.0.1")
    try:
        worker.request("GET", "/metrics", headers={"Authorization": authorization})
        response = worker.getresponse()
        response.read()
        check(response.status == 200 and worker.sock is not None, "BE keepalive")
        time.sleep(3)
        check(worker.sock.recv(1) == b"", "BE idle connection was not closed")
    finally:
        worker.close()
    check(request(endpoints[1], "127.0.0.1", "/metrics", authenticated=True) == 200, "BE resume")
    report["worker_idle"] = "closed, reconnected"
    try:
        handshake(port, "wrong.test")
    except ssl.SSLError:
        pass
    else:
        raise RuntimeError("wrong SNI accepted")
    source = directory / "server.pem"
    (directory / "replacement.pem").replace(source)
    deadline = time.monotonic() + 15
    while (second := handshake(port, "auth.test")) == first:
        check(time.monotonic() < deadline, "PEM rotation")
        time.sleep(0.25)
    saved = source.read_bytes()
    try:
        source.write_bytes(b"invalid replacement")
        time.sleep(2.2)
        check(handshake(port, "auth.test") == second, "bad refresh replaced active identity")
    finally:
        source.write_bytes(saved)
    report.update(tls=["1.2", "1.3"], nodes=nodes, rotation=[first, second])


def pages(directory, mode, port, public_port, receipt):
    secure = mode != "insecure"
    prefix = "/lake" if mode == "proxy" else ""
    expected = f"{'https' if secure else 'http'}://auth.test:{public_port}{prefix}"
    context = ssl.create_default_context(cafile=str(directory / "ca.pem"))
    password = (directory / "password").read_text()
    basic = base64.b64encode(("alice:" + password).encode()).decode()

    def request(method, path, headers=None, sql=None):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        try:
            conn.connect()
            if secure:
                conn.sock = context.wrap_socket(conn.sock, server_hostname="auth.test")
            conn.request(method, path, sql, {"Host": f"auth.test:{public_port}", **(headers or {})})
            response = conn.getresponse()
            return response.status, response.headers, response.read()
        finally:
            conn.close()

    path = "/v1/statement"
    login = {"X-Trino-User": "alice"}
    status, headers, _ = request("HEAD", path)
    check(status == 401, "anonymous HEAD")
    check(request("POST", path, sql="SELECT 1")[0] == 401, "anonymous POST")
    if mode != "proxy":
        check(request("POST", "/novarocks/v1/announce", sql="")[0] == 401, "anonymous announcement")
        check(request("POST", "/novarocks/v1/announce", {"Authorization": "Basic " + basic},
                      sql="")[0] == 401, "SQL login used as a worker")
    if mode == "insecure":
        check(request("HEAD", path, {"X-Forwarded-Proto": "https"})[0] == 406, "forwarding rejected")
    if secure:
        check('Basic realm="Trino"' in headers.get("WWW-Authenticate", ""), "challenge")
        check(request("HEAD", path, login)[0] == 401, "password required")
        login["Authorization"] = "Basic " + basic
    else:
        check(request("HEAD", path, {"Authorization": "Basic " + basic})[0] == 401,
              "cleartext password")
    check(request("HEAD", path, login)[0] == 200, "authenticated HEAD")
    status, _, raw = request("POST", path, login, "SELECT 1")
    check(status == 200, "cancellable query")
    cancel = urllib.parse.urlsplit(json.loads(raw)["nextUri"]).path
    check(request("DELETE", cancel)[0] == 204, "cursor cancellation")
    if secure:
        invalid = {**login, "Authorization": "Basic " + base64.b64encode(b"alice:incorrect").decode()}
        check(request("POST", path, invalid, "SELECT 1")[0] == 401, "invalid password")
    if mode == "proxy":
        login.update({"Forwarded": "host=foreign.test;proto=http", "X-Forwarded-Prefix": "/foreign"})
    status, _, raw = request("POST", path, login, SQL)
    check(status == 200, "submit")
    rows = count = 0
    page = json.loads(raw)
    info = expected + "/v1/query/" + page["id"]
    while True:
        check("error" not in page and page["infoUri"] == info, "query and infoUri")
        if page.get("data"):
            count += 1
            for user, number, payload in page["data"]:
                rows += 1
                check((user, int(number), payload) == ("alice", rows, "x" * 65536), "row")
        if not page.get("nextUri"):
            break
        uri = page["nextUri"]
        check(uri.startswith(expected + "/v1/statement/executing/"), "nextUri")
        link = urllib.parse.urlsplit(uri).path
        check(request("HEAD", link)[0] == 200, "heartbeat")
        status, _, raw = request("GET", link)
        check(status == 200, "fetch")
        page = json.loads(raw)
        if page.get("data"):
            check(request("GET", link)[2] == raw, "replay")
    check(count > 1 and rows == 64, "multi-page terminal")
    check(request("GET", urllib.parse.urlsplit(info).path, login)[0] == 200, "history")
    receipt.update(origin=expected, pages=count, rows=rows, terminal=True)


def forwarded(directory, port):
    basic = base64.b64encode(b"alice:" + (directory / "password").read_bytes()).decode()
    cases = [
        ([("X-Forwarded-Proto", "https, http"), ("X-Forwarded-Host", "first.test, next.test"),
          ("X-Forwarded-Host", "ignored.test"), ("X-Forwarded-Port", "9443, 80")],
         "https://first.test:9443"),
        ([("Forwarded", 'for=client;host="auth.test:8443", host=next.test'),
          ("X-Forwarded-Proto", "https"), ("X-Forwarded-Host", "ignored.test"),
          ("X-Forwarded-Port", "8444")], "https://auth.test:8443"),
        ([("Forwarded", "for=client;proto=https"), ("Forwarded", "proto=http"),
          ("X-Forwarded-Host", "auth.test:9443"), ("X-Forwarded-Proto", "http")],
         "https://auth.test:9443"),
        ([("X-Forwarded-Proto", "https"), ("X-Forwarded-Host", "bad/host")], None),
    ]
    for headers, expected in cases:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            prefix = "/lake" + "/deep" * 1024
            conn.putrequest("POST", "/v1/statement")
            conn.putheader("Content-Length", "8")
            conn.putheader("Authorization", "Basic " + basic)
            conn.putheader("X-Forwarded-Prefix", prefix)
            for key, value in headers:
                conn.putheader(key, value)
            conn.endheaders(b"SELECT 1")
            response = conn.getresponse()
            raw = response.read()
            if expected is None:
                check(response.status == 400, "invalid authority")
                continue
            check(response.status == 200, "forwarding precedence")
            page = json.loads(raw)
            check(page["infoUri"] == expected + prefix + "/v1/query/" + page["id"], "forwarded authority")
            check(page["nextUri"].startswith(expected + prefix + "/v1/statement/"), "forwarded cursor")
            path = urllib.parse.urlsplit(page["nextUri"]).path.removeprefix(prefix)
            conn.request("DELETE", path)
            check(conn.getresponse().status == 204, "release forwarded cursor")
        finally:
            conn.close()
    return len(cases)


def clients(directory, root, mode, port, image, driver, report):
    network = "nr-auth-" + uuid.uuid4().hex
    active = []
    public_port = port
    record = root / f"{mode}.json"

    def save():
        record.write_text(json.dumps(report, indent=2))

    def docker(*args, required=True):
        return subprocess.run(["docker", *args], capture_output=True, check=required, timeout=90)

    def run(entry, *args, mounts=()):
        name = network + "-" + str(len(active))
        active.append(name)
        save()
        bound = [v for source, dest in mounts for v in
                 ("--mount", f"type=bind,src={source},dst=/probe/{dest},readonly")]
        result = docker("run", "--name", name, "--pull=never", "--network", network,
                        "--user", str(os.getuid()),
                        *([] if mode == "proxy" else ["--add-host", "auth.test:host-gateway"]),
                        *bound, "--entrypoint", entry, image, *args, required=False)
        report["exits"].append(result.returncode)
        save()
        check(result.returncode == 0, "client exit")
        return result.stdout.decode().strip()

    report.update(network=network, clients=active, exits=[], cleanup=False,
                  expected_host="auth.test", ca_sha256=hashlib.sha256((directory / "ca.pem").read_bytes()).hexdigest(),
                  jdbc_sha256=hashlib.sha256(Path(driver).read_bytes()).hexdigest(), image=image)
    save()
    try:
        docker("network", "create", network)
        if mode == "proxy":
            report["forwarded_cases"] = forwarded(directory, port)
            upstream = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            try:
                upstream.request("POST", "/v1/statement", "SELECT 1", {"X-Trino-User": "alice"})
                check(upstream.getresponse().status == 403, "untrusted cleartext POST")
            finally:
                upstream.close()
            subprocess.run(["openssl", "pkcs12", "-export", "-in", "server.pem",
                            "-passout", "file:password", "-out", "edge.p12"],
                           cwd=directory, check=True, capture_output=True)
            name = network + "-edge"
            active.append(name)
            save()
            edge = Path(__file__).with_name("TrustedEdge.java").resolve()
            mounts = [(edge, edge.name), (directory / "edge.p12", "edge.p12"),
                      (directory / "password", "password")]
            bound = [arg for src, dest in mounts for arg in
                     ("--mount", f"type=bind,src={src},dst=/probe/{dest},readonly")]
            docker("run", "--name", name, "-d", "--network", network, "--pull=never",
                   "--network-alias", "auth.test", "--add-host", "fe.test:host-gateway",
                   "--publish", "127.0.0.1::8443", "--user", str(os.getuid()), *bound,
                   "--entrypoint", "java", image, "/probe/TrustedEdge.java", str(port))
            deadline = time.monotonic() + 60
            while b"EDGE_READY" not in docker("logs", name).stdout:
                check(time.monotonic() < deadline, "edge startup deadline")
                check(docker("inspect", "-f", "{{.State.Running}}", name).stdout.strip() == b"true",
                      "TLS edge startup")
                time.sleep(0.25)
            port = int(docker("port", name, "8443/tcp").stdout.strip().split(b":")[-1])
            public_port = 8443
            report["edge"] = "auth.test:8443/lake"
        if mode == "direct":
            direct_tls(directory, port, report)
        pages(directory, mode, port, public_port, report)
        save()
        secure = mode != "insecure"
        url = f"{'https' if secure else 'http'}://auth.test:{public_port}"
        version = run("/usr/bin/trino", "--version")
        check("484" in version, "CLI version")
        report["cli_version"] = version
        if not secure:
            output = run("/usr/bin/trino", "--server", url, "--user", "alice",
                         "--output-format", "CSV", "--execute", SQL)
            records = list(csv.reader(io.StringIO(output)))
            check(len(records) == 64 and all(row == ["alice", str(i), "x" * 65536]
                  for i, row in enumerate(records, 1)), "CLI rows")
            report["cli_rows"] = len(records)
        source = Path(__file__).with_name("IdentityProbe.java").resolve()
        mounts = [(source, source.name), (driver, "driver.jar"),
                  (directory / "ca.pem", "ca.pem"), (directory / "password", "password")]

        def jdbc(credentials, validate, rows):
            return run("java", "--class-path", "/probe/driver.jar", "/probe/IdentityProbe.java",
                       url, "bob", credentials, validate, SQL, str(rows), mounts=mounts)

        validate = str(secure).lower()
        marker = jdbc("password" if secure else "none", validate, 64)
        check(marker == f"JDBC_OK user=bob rows=64 validate={validate}", "JDBC result")
        report["jdbc"] = marker
        check(jdbc("none", "true", 0) == "JDBC_REJECTED validation", "JDBC anonymous validation")
        if not secure:
            check(jdbc("password", "false", 0) == "JDBC_REJECTED cleartext", "JDBC cleartext")
        report["status"] = "PASS"
    finally:
        for name in active:
            docker("rm", "-f", name, required=False)
        docker("network", "rm", network, required=False)
        remaining = docker("ps", "-a", "--filter", "name=" + network, "--format", "{{.Names}}")
        networks = docker("network", "ls", "--filter", "name=" + network, "--format", "{{.Name}}")
        report["cleanup"] = not remaining.stdout.strip() and not networks.stdout.strip()
        save()
        check(report["cleanup"], "resources still present")


def main():
    action, directory, root, *args = sys.argv[1:]
    directory, root = Path(directory), Path(root)
    os.umask(0o077)
    report = {"status": "FAIL"}
    try:
        if action == "no-idle":
            upload(directory, json.loads((directory / "endpoints.json").read_text())[0], True)
            report["status"] = "PASS"
        elif action == "prepare":
            prepare(directory)
            report["status"] = "PASS"
        else:
            if action == "insecure":
                report["configuration"] = configuration(directory, args[0])
            clients(directory, root, action, int(args[1]), args[2], args[3], report)
    except Exception as error:
        report["failure"] = str(error) if type(error) is RuntimeError else type(error).__name__
        import traceback
        report["source_lines"] = [frame.lineno for frame in traceback.extract_tb(error.__traceback__)
                                  if frame.filename == __file__]
        raise SystemExit(1) from None
    finally:
        (root / f"{action}.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
