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

"""Public HTTPS and a single observed Gateway backend for the UI migration."""
from email.message import Message
import http.client
import json
import secrets
from urllib.parse import urlsplit

from clients import PATH, check
from gateway_edge import Cutover, TRACE, fields, proxy
from web_ui_oauth2 import NONCE, SESSION


def category(path):
    if path == PATH:
        return "statement"
    if path.startswith(PATH + "/"):
        return "cursor"
    if path.startswith("/v1/query/"):
        return "management"
    if path == "/oauth2/callback":
        return "callback"
    if path.startswith("/oauth2/token/initiate/"):
        return "initiate"
    if path.startswith("/oauth2/token/"):
        return "poll"
    if path in ("/ui/logout", "/ui/auth/logout"):
        return "logout"
    if path.startswith("/ui/api/query/"):
        return "query"
    if path.startswith("/ui/"):
        return "ui"
    return None


def cookie(headers, name):
    for line in headers.get_all("Cookie", []):
        for item in line.split(";"):
            key, _, value = item.strip().partition("=")
            if key == name:
                return value
    return None


class Stable(Cutover):
    """A UI-initiated callback has no SQL exchange key. Observe every hop."""

    def __init__(self, probe, port):
        super().__init__(probe, {"fixed": port})
        self.before_put = None

    def public(self, request, body):
        headers, method, raw = request.headers, request.command, request.path
        host = urlsplit(self.origin).netloc
        if headers.get_all("Host") != [host]:
            return None
        if raw == "/" and method == "GET":
            response = Message()
            response["Location"] = self.origin + "/ui/"
            self.routes.append(dict(method=method, status=303, leg="root", targets=[], prefix=False))
            return 303, response, b""

        prefixed = raw.startswith("/lake/")
        path = raw.removeprefix("/lake") if prefixed else raw
        route = urlsplit(path).path
        leg = category(route)
        if not leg or prefixed and route.startswith("/ui/"):
            return None
        check((self.private / "nightly.secret").read_bytes() not in
              request.raw_requestline + headers.as_bytes() + body, "job secret reached edge")

        probe, trace = self.probe, secrets.token_hex(16)
        additions = {"Host": host, "Accept-Encoding": "identity", "X-Forwarded-Host": host,
                     "X-Forwarded-For": request.client_address[0], "X-Forwarded-Proto": "https",
                     "X-Forwarded-Port": str(probe.port), TRACE: trace}
        if prefixed or leg == "statement" and self.prefix:
            additions["X-Forwarded-Prefix"] = "/lake"
        flow = probe.flow
        if flow and route.startswith("/ui/"):
            # Only this UI entrance supplies a JWT. Keep SQL credentials independent.
            flow.before(method, path, additions)
        elif flow and leg == "statement":
            flow.before(method, path, dict(headers))
        if probe.observe:
            probe.observe(method, raw, headers, body)
        if method == "PUT" and self.before_put:
            self.before_put(raw, body, cookie(headers, SESSION))

        reply = proxy(request, http.client.HTTPConnection("127.0.0.1", self.port, timeout=60),
                      path, body, additions, True)
        code, response, data = reply
        with self.lock:
            targets = self.targets.pop(trace, [])
        event = dict(method=method, status=code, leg=leg, targets=targets,
                     prefix="X-Forwarded-Prefix" in additions,
                     session=bool(cookie(headers, SESSION)), nonce=bool(cookie(headers, NONCE)))
        self.routes.append(event)
        probe.calls.append(event)
        check(targets == ["fixed"], "missing or repeated route to the original coordinator")
        if leg == "statement" and code == 401 and not probe.phase.endswith("-jwt"):
            challenge = fields(response)
            poll = challenge["x_token_server"]
            prefix = "/lake" if event["prefix"] else ""
            check(poll.startswith(self.origin + prefix + "/oauth2/token/"), "wrong poll origin")
            self.lookup(poll, "fixed")
            event["challenge"] = "full" if "x_redirect_server" in challenge else "poll-only"
        if leg == "poll" and method == "GET" and code == 200:
            payload = json.loads(data)
            check(set(payload) in ({"token"}, {"error"}, {"nextUri"}), "poll outcome")
            event["delivery"] = next(iter(payload))
        if leg == "callback":
            check(event["nonce"], "missing nonce on public callback")
            if code == 303:
                check(not prefixed and response["Location"] == self.origin + "/ui/", "UI landing")
        if leg == "logout" and code == 303:
            check(event["session"], "logout without a browser session")
        if flow:
            flow.after(method, raw, code, response, data)
        return reply
