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
import hashlib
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
from urllib.parse import parse_qs, urlencode, urlsplit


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
    # The FE connects over loopback, while the reference container uses DNS.
    conf = (private / "cert.conf").read_text().replace("DNS:auth.test", "DNS:auth.test,IP:127.0.0.1")
    (private / "issuer.conf").write_text(conf)
    openssl(private, "x509", "-req", "-days", "2", "-in", "server.csr", "-CA", "ca.pem",
            "-CAkey", "ca.key", "-set_serial", "3", "-out", "issuer.pem",
            "-extfile", "issuer.conf", "-extensions", "leaf")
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

    def authorize(self, mode):
        params = parse_qs(urlsplit(self.path).query)
        callback = mode.get("callback")
        if "callbacks" in mode:
            target = params.get("redirect_uri", [None])[0]
            callback = target if target in mode["callbacks"] else None
            mode = dict(mode, callback=callback)
        oidc = mode.get("oidc")
        if (not callback or not isinstance(self.connection, ssl.SSLSocket)
                or params.get("redirect_uri") != [callback] or params.get("client_id") != ["analytics"]
                or params.get("response_type") != ["code"] or not params.get("state")
                or set(params.get("scope", [""])[0].split()) != ({"email", "openid"} if oidc else {"email"})
                or bool(params.get("nonce")) != oidc or params.get("domain_hint") != ["example.com"]
                or params.get("prompt") != ["select_account"]):
            return self.reply("authorize", 400, {"error": "invalid_request"})
        case = mode["case"]
        if case == "close":
            return self.reply("authorize", 200, {"pending": True})
        params_out = dict(state=params["state"][0])
        if case == "deny":
            params_out["error"] = "access_denied"
        else:
            code = secrets.token_urlsafe(24)
            with self.server.lock:
                self.server.codes[code] = (mode, params.get("nonce", [None])[0])
            params_out["code"] = code
        self.server.event("authorize", 302, oidc=oidc)
        self.send_response(302)
        self.send_header("Location", callback + "?" + urlencode(params_out))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def exchange(self, fields):
        private = self.server.private
        app = b"analytics:" + (private / "server.secret").read_bytes()
        if self.headers.get("Authorization") != "Basic " + base64.b64encode(app).decode():
            return self.reply("exchange", 401, {"error": "invalid_client"})
        with self.server.lock:
            grant = self.server.codes.pop(fields.get("code", [""])[0], None)
        if not grant or fields.get("redirect_uri") != [grant[0]["callback"]]:
            return self.reply("exchange", 400, {"error": "invalid_grant"})
        mode, nonce = grant
        if mode["case"] == "exchange-failed":
            return self.reply("exchange", 400, {"error": "invalid_grant"}, matched=True)
        if "lifetime" in mode:
            refresh = None if mode["case"] == "no-refresh" else secrets.token_urlsafe(32)
            return self.issue(mode, refresh, nonce=nonce)
        missing = mode["case"] == "missing"
        if mode["local"]:
            access = token(private, "first", email=None if missing else "etl@example.com")
        else:
            access = (private / ("missing" if missing else "opaque")).read_text()
        payload = dict(access_token=access, token_type="Bearer", expires_in=3600)
        if nonce:
            digest = encode(hashlib.sha256(access.encode()).digest()[:16])
            payload["id_token"] = token(private, "first", user="nightly", iss=mode["issuer"],
                                        iat=int(time.time()), nonce=nonce, at_hash=digest)
        self.reply("exchange", 200, payload, oidc=bool(nonce), matched=True)

    def issue(self, mode, refresh, nonce=None, scope=None):
        """Keep all per-login material inside this test provider."""
        private = self.server.private
        renewing = scope is not None
        lifetime = mode.get("renewed_lifetime", 3600) if renewing else mode["lifetime"]
        expires = int(time.time()) + lifetime
        missing = mode["case"] == "missing"
        if mode["local"]:
            access = token(private, "first", email=None if missing else "etl@example.com",
                           iss=mode["issuer"], exp=expires)
        else:
            access = secrets.token_urlsafe(32) + "a" * mode.get("padding", 0)
        with self.server.lock:
            if not mode["local"]:
                self.server.access[access] = dict(expires=expires, missing=missing, reads=0, user=mode.get("user", "etl"), renewed=renewing)
            if refresh:
                self.server.grants.add(refresh)
        payload = dict(access_token=access, token_type="Bearer", expires_in=lifetime)
        if refresh:
            payload["refresh_token"] = refresh
        if mode["oidc"]:
            digest = encode(hashlib.sha256(access.encode()).digest()[:16])
            payload["id_token"] = token(private, "first", user="nightly", iss=mode["issuer"],
                                        iat=int(time.time()), nonce=nonce, at_hash=digest,
                                        extra="x" * mode["padding"] if mode.get("padding") else None)
        if mode.get("missing_id"):
            payload.pop("id_token", None)
        if renewing and mode.get("renewal") == "invalid-token":
            payload["access_token"] = secrets.token_urlsafe(32)
        self.reply("refresh" if renewing else "exchange", 200, payload, matched=True,
                   oidc=mode["oidc"], expires=expires, issued_refresh=bool(refresh), scope=scope)

    def renew(self, fields, mode):
        app = b"analytics:" + (self.server.private / "server.secret").read_bytes()
        if self.headers.get("Authorization") != "Basic " + base64.b64encode(app).decode():
            return self.reply("refresh", 401, {"error": "invalid_client"})
        scope = sorted(fields.get("scope", [""])[0].split())
        expected = ["email", "openid"] if mode["oidc"] else ["email"]
        if scope != expected or len(fields.get("refresh_token", [])) != 1:
            return self.reply("refresh", 400, {"error": "invalid_request"}, scope=scope)
        current = fields["refresh_token"][0]
        action = mode.get("renewal", "rotate")
        if mode.get("pair"):
            # Only independent processes wait at this barrier. A shared cache
            # may legitimately send just one request with the previous grant.
            with self.server.lock:
                pair = self.server.pairs.setdefault(current, threading.Barrier(2))
            pair.wait(timeout=30)
        if action == "disconnect":
            self.close_connection = True
            return self.server.event("refresh", 0, scope=scope)
        if action == "unparseable":
            self.server.event("refresh", 200, malformed=True, scope=scope)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", "1")
            self.end_headers()
            self.wfile.write(b"{")
            return
        with self.server.lock:
            accepted = current in self.server.grants and action != "revoke"
            if action != "retain":
                self.server.grants.discard(current)
        if not accepted:
            return self.reply("refresh", 400, {"error": "invalid_grant"}, scope=scope)
        replacement = None if action == "retain" else secrets.token_urlsafe(32)
        self.issue(mode, replacement, scope=scope)

    def do_GET(self):
        private = self.server.private
        route = urlsplit(self.path).path
        mode = read(private / "control.json")
        endpoints = read(private / "endpoints.json")
        issuer = endpoints["issuer"]
        if route == "/favicon.ico" and "callback" in mode:
            self.send_response(204)
            self.end_headers()
            return
        if route == "/logout" and mode.get("landing"):
            fields = parse_qs(urlsplit(self.path).query)
            matched = fields.get("post_logout_redirect_uri") == [mode["landing"]]
            hint = bool(fields.get("id_token_hint"))
            if not matched or mode.get("refuse_logout"):
                return self.reply("logout", 400, {}, matched=matched, hint=hint)
            self.server.event("logout", 302, matched=True, hint=hint)
            self.send_response(302)
            self.send_header("Location", mode["landing"])
            self.end_headers()
            return
        if route == "/authorize":
            return self.authorize(mode)
        if route == "/.well-known/openid-configuration":
            if mode.get("transient") and not self.server.retried.is_set():
                self.server.retried.set()
                return self.reply("discovery", 503, {})
            doc = dict(issuer=issuer, authorization_endpoint=issuer + "/authorize",
                       token_endpoint=endpoints["token"], jwks_uri=issuer + "/jwks",
                       userinfo_endpoint=issuer + "/userinfo", response_types_supported=["code"],
                       subject_types_supported=["public"], id_token_signing_alg_values_supported=["RS256"])
            if mode.get("ui_discovery"):
                doc.update(authorization_endpoint=endpoints["token"].removesuffix("/token") + "/authorize",
                           token_endpoint=endpoints["token"].replace("auth.test", "127.0.0.1"),
                           end_session_endpoint=endpoints["token"].removesuffix("/token") + "/logout")
            if mode.get("logout"):
                doc["end_session_endpoint"] = issuer + "/logout"
            return self.reply("discovery", 200, doc, logout=bool(mode.get("logout")))
        if route == "/jwks":
            if mode.get("jwks_unavailable"):
                return self.reply("jwks", 503, {})
            keys = read(private / "keys.json")
            current = mode.get("key", "first")
            return self.reply("jwks", 200, {"keys": [keys["monitor"], keys[current]]}, key=current)
        if route == "/userinfo":
            auth = self.headers.get("Authorization", "")
            if auth == "Bearer " + (private / "monitor.jwt").read_text():
                return self.reply("userinfo", 200, dict(sub="monitor", email="monitor@example.com"),
                                  monitor=True)
            if mode.get("unavailable"):
                return self.reply("userinfo", 503, {})
            if auth == "Bearer " + (private / "opaque").read_text():
                if mode.get("revoke_job"):
                    return self.reply("userinfo", 401, {"error": "invalid_token"})
                return self.reply("userinfo", 200, dict(sub="nightly", email="etl@example.com"))
            if auth == "Bearer " + (private / "missing").read_text():
                return self.reply("userinfo", 200, dict(sub="nightly"))
            with self.server.lock:
                access = self.server.access.get(auth.removeprefix("Bearer "))
                if access:
                    access["reads"] += 1
                    ordinal = access["reads"]
            if access and auth.startswith("Bearer "):
                if ordinal == mode.get("fail_userinfo_on"):
                    return self.reply("userinfo", 503, {}, ordinal=ordinal)
                if mode.get("revoke_access") and not access["renewed"]:
                    return self.reply("userinfo", 401, {"error": "invalid_token"})
                if access["expires"] > time.time():
                    claims = dict(sub="nightly", exp=access["expires"])
                    if not access["missing"] and ordinal != mode.get("omit_on") and not mode.get("omit_email"):
                        claims["email"] = mode.get("override_email") or access["user"] + "@example.com"
                    return self.reply("userinfo", 200, claims, ordinal=ordinal)
            return self.reply("userinfo", 401, {"error": "invalid_token"})
        self.reply("logout" if route == "/logout" else "unexpected", 404, {})

    def do_POST(self):
        private = self.server.private
        route = urlsplit(self.path)
        if route.path != "/token" or not isinstance(self.connection, ssl.SSLSocket):
            return self.reply("unexpected", 404, {})
        fields = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        if fields.get("grant_type") == ["authorization_code"]:
            return self.exchange(fields)
        if fields.get("grant_type") == ["refresh_token"]:
            mode = read(private / "control.json")
            if mode.get("unavailable"):
                return self.reply("refresh", 503, {"error": "temporarily_unavailable"})
            return self.renew(fields, mode)
        if (fields.get("grant_type") != ["client_credentials"]
                or fields.get("client_id") != ["nightly"]
                or fields.get("client_secret") != [(private / "nightly.secret").read_text()]):
            return self.reply("token", 401, {"error": "invalid_client"})
        scopes = sorted(fields.get("scope", [""])[0].split())
        if not set(scopes) <= {"email", "openid", "warehouse"}:
            return self.reply("token", 400, {"error": "invalid_scope"})
        mode = read(private / "control.json")
        result = secrets.token_hex(24) if mode.get("reject") else (private / "opaque").read_text()
        if mode.get("revoke_job"):
            result = secrets.token_urlsafe(32)
            with self.server.lock:
                self.server.access[result] = dict(expires=int(time.time()) + 3600, missing=False, reads=0, user="etl", renewed=False)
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
        state_lock = threading.Lock()
        access = {}
        for server in (metadata, job):
            server.private = private
            server.event = record
            server.retried = threading.Event()
            server.lock = state_lock
            server.access = access
        write(private / "endpoints.json", dict(issuer=f"http://127.0.0.1:{metadata.server_port}",
                                              token=f"https://auth.test:{job.server_port}/token"))
        prepare(private)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(private / "issuer.pem", private / "key.pem")
        job.codes = {}
        job.grants = set()
        job.pairs = {}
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
