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

"""Per-run issuer. Test controls are private files, never HTTP routes."""
import base64
import importlib.util
import json
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


def read(path):
    return json.loads(path.read_text())


def write(path, data):
    pending = path.with_suffix(".pending")
    pending.write_text(json.dumps(data))
    pending.replace(path)


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def openssl(private, *args, data=None):
    return subprocess.run(["openssl", *args], input=data, cwd=private, check=True,
                          timeout=15, capture_output=True).stdout


def key(private, name):
    pem = name + ".key"
    openssl(private, "genrsa", "-out", pem, "2048")
    openssl(private, "rsa", "-in", pem, "-pubout", "-out", name + ".pem")
    modulus = openssl(private, "rsa", "-in", pem, "-modulus", "-noout").decode().split("=")[1]
    return dict(kty="RSA", use="sig", alg="RS256", kid=name, n=encode(bytes.fromhex(modulus)), e="AQAB")


def token(private, name, user="etl", typ="JWT", **values):
    claims = dict(sub=user, email=f"{user}@example.com", aud="analytics",
                  iss=read(private / "endpoints.json")["issuer"], exp=int(time.time()) + 3600)
    claims.update(values)
    header = dict(alg="RS256", kid=name, typ=typ)

    def part(fields):
        return encode(json.dumps({k: v for k, v in fields.items() if v is not None}).encode())

    message = part(header) + "." + part(claims)
    signature = openssl(private, "dgst", "-sha256", "-sign", name + ".key", data=message.encode())
    return message + "." + encode(signature)


def prepare(private):
    spec = importlib.util.spec_from_file_location(
        "g1", Path(__file__).resolve().parents[1] / "auth_g1" / "clients.py")
    g1 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(g1)
    g1.prepare(private)
    for name in ("nightly.secret", "server.secret", "internal.secret", "opaque", "missing"):
        (private / name).write_text(secrets.token_hex(32))
    (private / "groups").write_text("loaders:etl\nobservers:monitor\n")
    write(private / "rules.json", {"impersonation": [], "system_information": [
        {"user": "monitor", "allow": ["read"]}]})
    (private / "access.properties").write_text(
        f"access-control.name=file\nsecurity.config-file={private}/rules.json\n")
    write(private / "control.json", {})
    write(private / "keys.json", {k: key(private, k) for k in ("monitor", "first", "second")})
    (private / "monitor.jwt").write_text(token(private, "monitor", user="monitor"))
    (private / "monitor-at.jwt").write_text(token(private, "monitor", user="monitor", typ="at+jwt"))
    (private / "label").write_text("org.novarocks.oauth=" + secrets.token_hex(16))


class Server(ThreadingHTTPServer):
    daemon_threads = False

    def handle_error(self, request, client_address):
        self.event("handler-error", 500)


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(15)

    def reply(self, action, status, payload, **facts):
        raw = json.dumps(payload).encode()
        self.server.event(action, status, **facts)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        private = self.server.private
        route = urlsplit(self.path).path
        mode = read(private / "control.json")
        endpoints = read(private / "endpoints.json")
        issuer = endpoints["issuer"]
        if route == "/.well-known/openid-configuration":
            if mode.get("transient") and not self.server.retried.is_set():
                self.server.retried.set()
                return self.reply("discovery", 503, {})
            doc = dict(issuer=issuer, authorization_endpoint=issuer + "/authorize",
                       token_endpoint=endpoints["token"], jwks_uri=issuer + "/jwks",
                       userinfo_endpoint=issuer + "/userinfo", response_types_supported=["code"],
                       subject_types_supported=["public"], id_token_signing_alg_values_supported=["RS256"])
            if mode.get("logout"):
                doc["end_session_endpoint"] = issuer + "/logout"
            return self.reply("discovery", 200, doc, logout=bool(mode.get("logout")))
        if route == "/jwks":
            keys = read(private / "keys.json")
            current = mode.get("key", "first")
            return self.reply("jwks", 200, {"keys": [keys["monitor"], keys[current]]}, key=current)
        if route == "/userinfo":
            auth = self.headers.get("Authorization", "")
            if auth == "Bearer " + (private / "monitor.jwt").read_text():
                return self.reply("userinfo", 200, dict(sub="monitor", email="monitor@example.com"))
            if mode.get("unavailable"):
                return self.reply("userinfo", 503, {})
            if auth == "Bearer " + (private / "opaque").read_text():
                return self.reply("userinfo", 200, dict(sub="nightly", email="etl@example.com"))
            if auth == "Bearer " + (private / "missing").read_text():
                return self.reply("userinfo", 200, dict(sub="nightly"))
            return self.reply("userinfo", 401, {"error": "invalid_token"})
        self.reply("logout" if route == "/logout" else "unexpected", 404, {})

    def do_POST(self):
        private = self.server.private
        route = urlsplit(self.path)
        if route.path != "/token" or not isinstance(self.connection, ssl.SSLSocket):
            return self.reply("unexpected", 404, {})
        fields = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        if (fields.get("grant_type") != ["client_credentials"]
                or fields.get("client_id") != ["nightly"]
                or fields.get("client_secret") != [(private / "nightly.secret").read_text()]):
            return self.reply("token", 401, {"error": "invalid_client"})
        scopes = sorted(fields.get("scope", [""])[0].split())
        if not set(scopes) <= {"email", "openid", "warehouse"}:
            return self.reply("token", 400, {"error": "invalid_scope"})
        rejected = read(private / "control.json").get("reject")
        result = secrets.token_hex(24) if rejected else (private / "opaque").read_text()
        self.reply("token", 200, dict(access_token=result, token_type="Bearer", expires_in=3600),
                   scope=scopes, fixed=route.query == "fixed=1")


def main(private, root):
    os.umask(0o077)
    lock = threading.Lock()

    def record(action, status, **facts):
        with lock, (root / "provider.jsonl").open("a") as log:
            print(json.dumps(dict(action=action, status=status, **facts)), file=log)

    # The candidate uses loopback. The isolated reference container reaches the
    # same test provider through its host gateway. Client credentials require TLS.
    with Server(("", 0), Provider) as metadata, Server(("", 0), Provider) as job:
        for server in (metadata, job):
            server.private = private
            server.event = record
            server.retried = threading.Event()
        write(private / "endpoints.json", dict(issuer=f"http://127.0.0.1:{metadata.server_port}",
                                              token=f"https://auth.test:{job.server_port}/token"))
        prepare(private)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(private / "server.pem")
        job.socket = ctx.wrap_socket(job.socket, server_side=True)
        worker = threading.Thread(target=job.serve_forever)
        worker.start()
        try:
            print("OAUTH_READY", flush=True)
            metadata.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            job.shutdown()
            worker.join()


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]), Path(sys.argv[2]))
    except Exception as error:
        raise SystemExit(type(error).__name__) from None
