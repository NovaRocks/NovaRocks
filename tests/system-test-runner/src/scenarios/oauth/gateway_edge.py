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

"""TLS boundaries for the client and each backend. Never log a raw path or header."""
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import threading
from urllib.parse import urlsplit
import uuid

from clients import PATH, check, connect

sys.path.append(str(Path(__file__).resolve().parents[1] / "auth_g5"))
from edge import HOP, tls_edge
from gateway import Gateway

TRACE = "X-Request-Id"


def fields(headers):
    values = headers.get_all("WWW-Authenticate", [])
    check(len(values) == 2 and values[0].startswith("Bearer ")
          and values[1] == 'Basic realm="Trino"', "ordered challenges")
    return dict(re.findall(r'([a-z_]+)="([^"]*)"', values[0]))


def pin(uri):
    identifier = str(uuid.UUID(uri.rsplit("/", 1)[1]))
    digest = hashlib.sha256(identifier.encode()).hexdigest()
    return hashlib.sha256(("tgw-oauth2-pin:" + digest).encode()).hexdigest()


def proxy(handler, upstream, path, body, additions, public):
    omit = HOP | {key.lower() for key in additions}
    for connection in handler.headers.get_all("Connection", []):
        omit.update(item.strip().lower() for item in connection.split(","))
    try:
        upstream.putrequest(handler.command, path, skip_host=True, skip_accept_encoding=True)
        for key, value in handler.headers.items():
            name = key.lower()
            if name in omit or public and (name == "forwarded" or name.startswith("x-forwarded-")):
                continue
            upstream.putheader(key, value)
        for key, value in additions.items():
            upstream.putheader(key, value)
        if body or "Content-Length" in handler.headers:
            upstream.putheader("Content-Length", str(len(body)))
        upstream.endheaders(body)
        response = upstream.getresponse()
        return response.status, response.headers, response.read()
    finally:
        upstream.close()


class Relay:
    def __init__(self, edge, backend=None):
        self.edge, self.backend = edge, backend

    def forward(self, request):
        try:
            check("Transfer-Encoding" not in request.headers, "unexpected streaming request")
            body = request.rfile.read(int(request.headers.get("Content-Length", 0)))
            if self.backend:
                port = self.edge.ports[self.backend]
                trace = request.headers.get(TRACE)
                if trace:
                    with self.edge.lock:
                        self.edge.targets.setdefault(trace, []).append(self.backend)
                reply = proxy(request, connect(self.edge.private, port), request.path, body,
                              {"Host": f"auth.test:{port}"}, False)
            else:
                reply = self.edge.public(request, body)
            if reply is None:
                request.send_error(404)
                return
            code, headers, data = reply
            request.send_response_only(code)
            for key, value in headers.items():
                if key.lower() not in HOP:
                    request.send_header(key, value)
            if request.command != "HEAD" and code != 204:
                request.send_header("Content-Length", str(len(data)))
            request.end_headers()
            if data:
                request.wfile.write(data)
        except Exception as error:
            # A handler runs outside the scenario thread. Fail the owning phase too.
            self.edge.failures.append(type(error).__name__)
            request.close_connection = True


class Cutover(Gateway):
    def __init__(self, probe, ports):
        super().__init__(probe.directory, probe.root)
        self.probe, self.ports = probe, ports
        self.targets, self.routes, self.failures = {}, [], []
        self.lock = threading.Lock()
        self.before_retry = None
        self.on_challenge = None
        self.prefix = ""
        self.missing = False
        self.handshake = None
        self.relays = {}
        self.retain = False
        self.down = False

    @contextmanager
    def running(self, enabled):
        self.enabled = enabled
        self.routes.clear()
        with ExitStack() as stack:
            self.urls = {}
            for backend in self.ports:
                relay = self.relays[backend] = stack.enter_context(ExitStack())
                port = relay.enter_context(tls_edge(self.private, None, bind="",
                                                    policy=Relay(self, backend)))
                self.urls[backend] = f"https://auth.test:{port}"
            stack.callback(lambda: None if self.retain else self.cleanup())
            self.start("JDBC", oauth2=enabled)
            for name, url in self.urls.items():
                self.add(name, url)
                self.healthy(name)
            self.probe.port = stack.enter_context(tls_edge(self.private, self.port, policy=Relay(self)))
            self.origin = f"https://auth.test:{self.probe.port}"
            try:
                yield
            finally:
                self.record(enabled=enabled, routes=self.routes, failures=self.failures)
        check(not self.failures, "relay failed")

    def lookup(self, poll, backend):
        # Only a derived fixed-length hex value enters a read-only query over stdin.
        statement = ("BEGIN READ ONLY; SELECT backend_url FROM oauth2_routing WHERE pin_key='"
                     + pin(poll) + "'; COMMIT;")
        result = subprocess.run(["docker", "exec", "-i", self.database, "psql", "-U", "gateway",
                                 "-Atq", "-v", "ON_ERROR_STOP=1"], input=statement,
                                capture_output=True, text=True, check=True, timeout=10)
        check(result.stdout.splitlines() == ([self.urls[backend]] if backend else []),
              "unexpected database pin")

    def select(self, name):
        for backend in (name, "green" if name == "blue" else "blue"):
            self.active(backend, backend == name)

    def active(self, name, on):
        op = "activate" if on else "deactivate"
        self.api("/gateway/backend/" + op + "/" + name, {})
        check(self.api("/api/public/backends/" + name)["active"] == on, "activation failed")
        if on:
            self.healthy(name)

    def public(self, request, body):
        headers, method, raw = request.headers, request.command, request.path
        host = urlsplit(self.origin).netloc
        if headers.get_all("Host") != [host] or not raw.startswith("/"):
            return None
        prefix = "/lake" if raw.startswith("/lake/") else ""
        path = raw.removeprefix(prefix)
        route = urlsplit(path).path
        if not (route == PATH or route.startswith((PATH + "/", "/v1/query/", "/oauth2/token/"))
                or route == "/oauth2/callback"):
            return None
        probe = self.probe
        bearer = headers.get("Authorization", "").startswith("Bearer ")
        check((self.private / "nightly.secret").read_bytes() not in
              request.raw_requestline + headers.as_bytes() + body, "job secret reached edge")
        if route == PATH and bearer and self.before_retry:
            resume, self.before_retry = self.before_retry, None
            resume(method, headers)
        flow = probe.flow
        if flow:
            flow.before(method, raw, dict(headers))
        trace = secrets.token_hex(16)
        additions = {"Host": host, "Accept-Encoding": "identity", "X-Forwarded-Host": host, "X-Forwarded-Proto": "https",
                     "X-Forwarded-For": request.client_address[0],
                     "X-Forwarded-Port": str(probe.port), TRACE: trace}
        if prefix or route == PATH and self.prefix:
            additions["X-Forwarded-Prefix"] = prefix or self.prefix
        reply = proxy(request, http.client.HTTPConnection("127.0.0.1", self.port, timeout=60),
                      path, body, additions, True)
        code, response, data = reply
        with self.lock:
            targets = self.targets.pop(trace, [])
        category = ("statement" if route == PATH else "cursor" if route.startswith(PATH + "/")
                    else "management" if route.startswith("/v1/") else "callback"
                    if route == "/oauth2/callback" else "initiate"
                    if route.startswith("/oauth2/token/initiate/") else "poll")
        event = dict(method=method, status=code, leg=category, targets=targets, bearer=bearer,
                     user="X-Trino-User" in headers, original="X-Trino-Original-User" in headers)
        self.routes.append(event)
        probe.calls.append(event)
        if self.down:
            check(not targets and code == 502, "unavailable active backend")
            return reply
        if self.missing:
            check(not targets, "unavailable pin reached a different backend")
            return reply
        check(len(targets) == 1, "unobserved or repeated backend send")
        if code == 200 and method == "POST" and route == PATH:
            event["state"] = json.loads(data)["stats"]["state"]
        if code == 401 and route == PATH:
            values = fields(response)
            poll = values["x_token_server"]
            self.lookup(poll, targets[0] if self.enabled else None)
            if "x_redirect_server" in values:
                check(values["x_token_endpoint"] == probe.endpoint and
                      set(values["scope"].split()) == ({"email"} if probe.phase == "browser-plain"
                                                        else {"email", "openid"}), "job endpoint or scope")
            else:
                check(set(values) == {"x_token_server"}, "poll-only challenge")
            event["challenge"] = "full" if "x_redirect_server" in values else "poll-only"
            event["pin"] = self.enabled
            self.handshake = targets[0]
            if self.on_challenge:
                observe, self.on_challenge = self.on_challenge, None
                observe(poll)
        if category == "poll" and method == "GET" and code == 200:
            result = json.loads(data)
            check(set(result) in ({"token"}, {"error"}, {"nextUri"}), "invalid poll")
            event["delivery"] = next(iter(result))
        if category in ("initiate", "poll", "callback") and self.enabled:
            check(targets == [self.handshake], "handshake moved")
        if flow:
            flow.after(method, raw, code, response, data)
        return reply
