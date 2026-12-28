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

"""Run the pinned CLI and JDBC as isolated clients, without exposing credentials."""
import csv
from hashlib import sha256
import io
import json
import os
import select
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import time
import traceback
from urllib.parse import urlsplit

from https_client import Client, SQL, check, connect, login, pages, seed


def docker(*args, required=True):
    return subprocess.run(["docker", *args], capture_output=True, check=required, timeout=90)


def cleanup(name):
    label = f"label=org.novarocks.auth-g5={name}"
    for kind in ("container", "network"):
        args = [kind, "ls", "--no-trunc", "-q", "--filter", label]
        if kind == "container":
            args.append("-a")
        for value in docker(*args).stdout.decode().splitlines():
            flags = ["-f", "-v"] if kind == "container" else []
            docker(kind, "rm", *flags, value)
        check(not docker(*args).stdout.strip(), "isolated client resource remained")


def official(private, network, client, report):
    references = json.loads((private / "reference.json").read_text())
    image = references["trino_image"]
    driver = references["trino_jdbc_driver"]
    check(image["version"] == "484" and image["image_id"].startswith("sha256:"), "bound client")
    jar = Path(driver["path"])
    check(sha256(jar.read_bytes()).hexdigest() == driver["sha256"], "driver identity")
    java = Path(__file__).resolve().parents[1] / "auth_g1" / "IdentityProbe.java"
    secure = client.scheme == "https"
    label = f"org.novarocks.auth-g5={network}"
    docker("network", "create", "--label", label, network)

    def run(user, entry, args, success=True):
        mounts = [(private / (user + ".password"), "password"), (private / "ca.pem", "ca.pem"),
                  (java, "IdentityProbe.java"), (jar, "driver.jar")]
        binds = [v for path, name in mounts
                 for v in ("--mount", f"type=bind,src={path},dst=/probe/{name},readonly")]
        result = docker("run", "--rm", "--label", label, "--pull=never", "--network", network,
                        "--add-host", "auth.test:host-gateway", "--user", str(os.getuid()),
                        *binds, "--entrypoint", entry, image["image_id"], *args, required=False)
        check((result.returncode == 0) == success, "official client exit")
        report["exits"].append(result.returncode)
        return result.stdout.decode().strip() if success else result.stderr.decode().lower()

    report["exits"] = []
    check("484" in run("alice", "/usr/bin/trino", ["--version"]), "CLI version")
    for user in ("alice", "bob"):
        args = ["--server", client.origin, "--user", user, "--output-format", "CSV", "--execute", SQL]
        if secure:
            args += ["--truststore-path", "/probe/ca.pem"]
        # Bind the password file to the isolated client. Do not pass password values to Docker.
        password_cli = ["-ec", 'export TRINO_PASSWORD="$(cat /probe/password)"; '
                         'exec /usr/bin/trino --password "$@"', "trino", *args]
        output = (run(user, "/bin/sh", password_cli) if client.password
                  else run(user, "/usr/bin/trino", args))
        rows = list(csv.reader(io.StringIO(output)))
        check(len(rows) == 64 and all(row == [user, str(i), "x" * 65536]
              for i, row in enumerate(rows, 1)), "CLI data")
        jdbc = ["--class-path", "/probe/driver.jar", "/probe/IdentityProbe.java", client.origin, user]
        validate = str(client.password).lower()
        method = "password" if client.password else "none"
        marker = run(user, "java", [*jdbc, method, validate, SQL, "64"])
        check(marker == f"JDBC_OK user={user} rows=64 validate={validate}", "JDBC data")
        report[user] = {"cli_rows": len(rows), "jdbc": marker}
        check(run(user, "java", [*jdbc, "none", "true", SQL, "0"]) == "JDBC_REJECTED validation",
              "JDBC anonymous validation")
        if not secure:
            # Give the rejection cases their own empty listen queue. No
            # connection may arrive, even if the driver subsequently fails.
            with socket.socket() as listener:
                listener.bind(("0.0.0.0", 0))
                listener.listen()
                target = f"http://auth.test:{listener.getsockname()[1]}"
                def substitute(args):
                    return [target if arg == client.origin else arg for arg in args]
                error = run(user, "/bin/sh", substitute(password_cli), success=False)
                check("ssl" in error or "tls" in error, "CLI rejected a password on HTTP")
                check(run(user, "java", [*substitute(jdbc), "password", "false", SQL, "0"])
                      == "JDBC_REJECTED cleartext", "JDBC refused a password on HTTP")
                check(not select.select([listener], [], [], 0)[0], "cleartext connection attempted")
                report[user]["cleartext_connections"] = 0


def tls(private, roles):
    def peer(port, host, node):
        connection = connect(private, port, host, node)
        try:
            return sha256(connection.sock.getpeercert(binary_form=True)).hexdigest()
        finally:
            connection.close()

    identities = []
    for role in roles:
        ready = role["ready"]
        check(not ready.get("http_port"), "plain listener must be absent")
        port = ready["https_port"]
        public = peer(port, "auth.test", None)
        node = peer(port, "127.0.0.1", "primary")
        check(node != public and peer(port, "127-0-0-1.ip", "primary") == node, "SNI routing")
        try:
            peer(port, "auth.test", "primary")
        except ssl.SSLCertVerificationError:
            pass
        else:
            raise AssertionError("wrong trust accepted")
        # The dual-certificate resolver rejects unrecognised SNI before
        # presenting a certificate, independently of client verification.
        try:
            peer(port, "wrong.test", None)
        except ssl.SSLError:
            pass
        else:
            raise AssertionError("wrong SNI accepted")
        identities.append({"port": port, "public": public, "node": node})
    return identities


def settings(client, forced):
    statement = "SELECT 1 /*𐐀*/"
    sql = statement.ljust(4095)
    check(int(client.sql(sql)[0][0]) == 1, "UTF-16 query limit")
    client.sql(sql + " ", error="QUERY_TEXT_TOO_LARGE")
    for zone, headers in [
        ("Asia/Tokyo", {}),
        ("UTC", {"X-Trino-Time-Zone": "UTC"}),
        ("Europe/Paris", {"X-Trino-Time-Zone": "Europe/Paris"}),
        ("America/Los_Angeles", {"X-Trino-Time-Zone": "Europe/Paris",
                                 "X-Trino-Session": "time_zone_id=America%2FLos_Angeles"})]:
        expected = "Asia/Shanghai" if forced else zone
        # Without this capability Trino 484 delivers every timestamp with
        # exactly three fractional digits instead of its declared precision.
        rows = client.sql("SELECT TIMESTAMP '2024-01-01 00:00:00' AT LOCAL",
                          {**headers, "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME"})
        check(rows == [[f"2024-01-01 00:00:00 {expected}"]], "effective time zone")


def idle(private, client, disabled):
    # Reuse the G1 partial-body and progressing upload assertions without its
    # development-only control sessions. Give the probe a private file handle.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "auth_g1"))
    import clients
    path = private / "password"
    path.write_bytes((private / "alice.password").read_bytes())
    try:
        clients.upload(private, client.port, disabled)
    finally:
        path.unlink()
    if disabled:
        connection = connect(private, client.port)
        try:
            connection.sock.settimeout(40)
            connection.sock.sendall(b"GET /v1/info HTTP/1.1\r\nHost: auth.test\r\n")
            start = time.monotonic()
            first = connection.sock.recv(128)
            check((not first or b"408" in first) and time.monotonic() - start >= 29,
                  "header deadline")
        finally:
            connection.close()
    else:
        with socket.create_connection(("127.0.0.1", client.port), timeout=10) as stream:
            start = time.monotonic()
            check(stream.recv(1) == b"" and time.monotonic() - start >= 1, "TLS handshake idle")


def abandoned(client, pending, start):
    while True:
        status, _, data = client.request("GET", urlsplit(pending["infoUri"]).path)
        check(status == 200, "idle query history")
        state = json.loads(data)
        check(state["queryId"] == pending["id"], "idle history ID")
        if state["state"] == "FAILED":
            elapsed = time.monotonic() - start
            check(elapsed >= 40 and state["errorCode"]["name"] == "ABANDONED_QUERY",
                  "idle query deadline")
            cursor = urlsplit(pending["nextUri"]).path
            check(client.request("GET", cursor, auth=False)[0] == 404, "idle cursor released")
            return {"id": pending["id"], "seconds": elapsed, "error": state["errorCode"]["name"]}
        check(state["state"] == "QUEUED", "idle query state")
        time.sleep(0.2)


def refresh(private, roles):
    # Each node owns its own cache. Check a valid credential twice on every
    # listener, then remove only Alice, keeping independent management intact.
    readers = [Client(private, role["ready"]["https_port"]) for role in roles]
    history = []

    def observe(expected):
        codes = [reader.request("GET", "/metrics")[0] for reader in readers]
        check(codes == [expected] * 4, "role-local credential state")
        history.append(codes)

    def replace(path, data):
        temporary = path.with_suffix(".tmp")
        temporary.write_bytes(data)
        temporary.replace(path)

    passwords = private / "closed-passwords"
    original = passwords.read_bytes()
    observe(403)
    observe(403)
    try:
        replace(passwords, b"".join(line for line in original.splitlines(keepends=True)
                                    if not line.startswith(b"alice:")))
        time.sleep(1.1)
        observe(401)
    finally:
        replace(passwords, original)
    time.sleep(1.1)
    observe(403)
    groups = private / "closed-groups"
    original = groups.read_bytes()
    try:
        replace(groups, b"invalid-group-record")
        time.sleep(1.1)
        check(readers[0].request("HEAD", "/v1/statement")[0] == 503, "group source unavailable")
    finally:
        replace(groups, original)
    check(readers[0].request("HEAD", "/v1/statement")[0] == 200, "group recovery")
    return {"password_metrics": history, "groups_head": [503, 200]}


def registration_check(private, client, observe_idle):
    # Count only Alice's history so the monitor never observes its own probe.
    monitor = Client(private, client.port, "gateway_monitor")
    def history():
        return monitor.sql('SELECT query_id FROM system.runtime.queries '
                           'WHERE "user" = \'alice\' ORDER BY query_id')
    before = history()
    check(client.request("HEAD", "/v1/statement")[0] == 200, "HEAD login")
    connection = connect(private, client.port)
    try:
        connection.putrequest("POST", "/v1/statement", skip_host=True)
        connection.putheader("Host", f"auth.test:{client.port}")
        connection.putheader("Authorization", login(private, client.user))
        connection.putheader("X-Trino-User", client.user)
        connection.putheader("Content-Length", "8")
        connection.endheaders(b"SE")
        if observe_idle:
            start = time.monotonic()
            connection.sock.settimeout(230)
            check(not connection.sock.recv(1), "idle upload received a reply")
            elapsed = time.monotonic() - start
            check(elapsed >= 199, "default upload idle closed early")
    finally:
        connection.close()
    check(history() == before, "HEAD or incomplete upload registered a statement")
    return {"previous": before, "idle_seconds": elapsed if observe_idle else None}


def probe(private, root, stage, network):
    roles = json.loads((root / f"{stage}-roles.json").read_text())
    fe = roles[0]["ready"]
    normal = stage not in ("http", "named")
    plain = stage == "http"
    port = fe["http_port" if plain else "https_port"]
    client = Client(private, port, scheme="http" if plain else "https", password=normal)
    result = {}
    if stage == "primary":
        result["tls"] = tls(private, roles)
        seed(Client(private, port, "etl"))
        check(client.request("POST", "/novarocks/v1/announce", "")[0] == 401,
              "worker identity required")
    path = "/v1/statement"
    check(client.request("HEAD", path, auth=False)[0] == 401, "anonymous validation")
    check(client.request("HEAD", path)[0] == 200, "authenticated validation")
    if normal:
        for headers in ({"X-Trino-User": "alice"}, {"Authorization": "Basic YWxpY2U6d3Jvbmc="}):
            check(client.request("POST", path, "SELECT 1", headers, auth=False)[0] == 401,
                  "password required")
    if stage in ("primary", "mixed"):
        result["registration"] = registration_check(private, client, stage == "primary")
    result["protocol"] = pages(client)
    if stage in ("primary", "http", "named"):
        official(private, network, client, result)
    if stage in ("mixed", "closed"):
        clear = Client(private, fe["http_port"], scheme="http", password=False)
        settings(client, stage == "closed")
        if stage == "closed":
            result["file_refresh"] = refresh(private, roles)
            start = time.monotonic()
            pending = client.submit("SELECT 42")
        idle(private, client, stage == "closed")
        if stage == "mixed":
            result["plain"] = pages(clear)
        else:
            result["abandoned"] = abandoned(client, pending, start)
            query = result["protocol"]["query"]
            for method, target, body in [("POST", path, "SELECT 1"), ("HEAD", path, None),
                                         ("DELETE", "/v1/query/" + query, None),
                                         ("GET", "/metrics", None)]:
                check(clear.request(method, target, body, auth=(method != "HEAD"))[0] == 403,
                      f"closed HTTP {method}")
    (root / f"{stage}-clients.json").write_text(json.dumps(result, indent=2))


def failure(root, stage, error):
    # The caller discards both streams. Name the failed check and its position
    # only: other exception text may quote client arguments or responses.
    frames = [f"{Path(f.filename).name}:{f.lineno} {f.name}"
              for f in traceback.extract_tb(error.__traceback__)]
    label = str(error) if type(error) is AssertionError else None
    (root / f"{stage}-failure.json").write_text(json.dumps(
        {"error": type(error).__name__, "check": label, "frames": frames}, indent=2))


if __name__ == "__main__":
    private, root = Path(sys.argv[1]), Path(sys.argv[2])
    if sys.argv[3] == "cleanup":
        cleanup(sys.argv[4])
    else:
        try:
            probe(private, root, sys.argv[3], sys.argv[4])
        except Exception as error:
            failure(root, sys.argv[3], error)
            raise
