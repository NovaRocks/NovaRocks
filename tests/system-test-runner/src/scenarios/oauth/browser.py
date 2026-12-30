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

"""An isolated W3C browser and a private handoff from a live Trino client."""
import base64
from contextlib import contextmanager
import hashlib
import http.client
from http.cookies import SimpleCookie
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit
import uuid

from idp import read, write


NONCE = "__Secure-Trino-Nonce"


def check(ok, message):
    if not ok:
        raise AssertionError(message)


def command(port, method, path, body=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=40)
    try:
        data = None if body is None else json.dumps(body).encode()
        connection.request(method, path, data, {"Content-Type": "application/json"})
        response = connection.getresponse()
        check(response.status == 200, "WebDriver command failed")
        return json.loads(response.read())["value"]
    finally:
        connection.close()


@contextmanager
def chromium(private, report):
    """Keep trust and profile changes scoped to this invocation, including failed starts."""
    with tempfile.TemporaryDirectory(dir=private) as name:
        home = Path(name)
        nss = home / ".pki/nssdb"
        nss.mkdir(parents=True)
        # Chromium versions use either the historical or XDG NSS database location.
        xdg = home / ".local/share/pki"
        xdg.mkdir(parents=True)
        (xdg / "nssdb").symlink_to(nss, target_is_directory=True)
        for args in (["-N", "--empty-password"],
                     ["-A", "-t", "C,,", "-n", "test issuer", "-i", private / "ca.pem"]):
            subprocess.run(["certutil", "-d", "sql:" + str(nss), *args], check=True,
                           capture_output=True, timeout=10)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        env = dict(os.environ, HOME=name, XDG_CONFIG_HOME=str(home / ".config"),
                   XDG_DATA_HOME=str(home / ".local/share"), XDG_CACHE_HOME=str(home / ".cache"))
        driver = subprocess.Popen(["chromedriver", "--port=" + str(port)], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 10
            while driver.poll() is None and time.monotonic() < deadline:
                try:
                    if command(port, "GET", "/status")["ready"]:
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError("WebDriver unavailable")
            settings = {"browserName": "chrome", "acceptInsecureCerts": False,
                        "goog:chromeOptions": {"binary": shutil.which("chromium"), "args": [
                            "--headless", "--incognito", "--disable-background-networking",
                            "--no-proxy-server", "--host-resolver-rules=MAP auth.test 127.0.0.1",
                            "--user-data-dir=" + str(home / "profile")]}}
            result = command(port, "POST", "/session", {"capabilities": {"alwaysMatch": settings}})
            path = "/session/" + result["sessionId"]
            closed = False
            try:
                caps = result["capabilities"]
                version = caps["browserVersion"]
                driver_version = caps["chrome"]["chromedriverVersion"].split()[0]
                check(not caps["acceptInsecureCerts"] and version.split(".")[0] ==
                      driver_version.split(".")[0], "browser trust and driver version")
                report.update(chromium=version, chromedriver=driver_version)

                def navigate(url):
                    nonlocal closed
                    if url is None:
                        command(port, "DELETE", path)
                        closed = True
                        return None
                    command(port, "POST", path + "/url", {"url": url})
                    return command(port, "GET", path + "/url")

                def evaluate(script, asynchronous=False):
                    endpoint = "/execute/async" if asynchronous else "/execute/sync"
                    return command(port, "POST", path + endpoint, dict(script=script, args=[]))

                navigate.evaluate = evaluate
                navigate.cookie_names = lambda: [c["name"] for c in command(port, "GET", path + "/cookie")]
                navigate.drop_cookie = lambda name: command(port, "DELETE", path + "/cookie/" + name)
                yield navigate
            finally:
                if not closed:
                    command(port, "DELETE", path)
        finally:
            driver.terminate()
            try:
                driver.wait(timeout=10)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.wait()
                raise


@contextmanager
def handoff(private):
    """The Linux opener writes to a per-client FIFO under a private directory."""
    with tempfile.TemporaryDirectory(dir=private) as name:
        fifo = Path(name) / "opened"
        os.mkfifo(fifo)
        script = Path(name) / "xdg-open"
        script.write_text("""#!/bin/sh
printf '%s\\n' "$1" > /open/opened
""")
        script.chmod(0o700)
        fd = os.open(fifo, os.O_RDWR | os.O_NONBLOCK)
        try:
            yield name, fd
        finally:
            os.close(fd)


def live_redirect(proc, fifo, printed, evidence):
    """Only the client's own output or opener can supply the URL to WebDriver."""
    buffers = {"print": b"", "open": b""}
    deadline = time.monotonic() + 45
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ, "print")
        selector.register(fifo, selectors.EVENT_READ, "open")
        while time.monotonic() < deadline and proc.poll() is None:
            for key, _ in selector.select(0.2):
                channel = key.data
                data = os.read(key.fd, 4096)
                if not data:
                    raise RuntimeError("client closed before redirect")
                buffers[channel] += data
                while b"\n" in buffers[channel]:
                    line, buffers[channel] = buffers[channel].split(b"\n", 1)
                    if not line.strip().startswith(b"https://"):
                        continue
                    evidence["handoff"] = channel
                    check(printed == (channel == "print"), "unexpected client redirect handler")
                    check(proc.poll() is None, "client exited before browser handoff")
                    return line.strip().decode()
    raise RuntimeError("missing redirect from a live client")


def nonce_cookie(headers):
    cookie = SimpleCookie()
    for value in headers.get_all("Set-Cookie", []):
        cookie.load(value)
    check(not set(cookie).difference([NONCE]), "unexpected browser session")
    return cookie.get(NONCE)


class Flow:
    """An in-memory assertion scope for one challenge and its two clients."""

    def __init__(self, probe, origin, case, evidence, prefix=None):
        self.probe = probe
        self.case = case
        self.origin = origin
        self.evidence = evidence
        self.prefix = prefix if prefix is not None else ("/lake" if probe.phase == "browser-prefix" else "")
        self.oidc = probe.phase != "browser-plain"
        self.local = probe.phase == "browser-local"
        self.canonical = origin + self.prefix
        self.callback = self.canonical + "/oauth2/callback"
        self.ready = threading.Event()
        self.completed = threading.Event()
        self.redirect = self.poll = self.state = self.cookie = None
        self.first_poll = None

    def challenge(self, headers):
        challenge = headers["WWW-Authenticate"]
        fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', challenge))
        check(challenge.startswith("Bearer ") and set(fields) == {
            "x_redirect_server", "x_token_server", "x_token_endpoint", "scope"}, "challenge fields")
        self.redirect, self.poll = fields["x_redirect_server"], fields["x_token_server"]
        identifier = str(uuid.UUID(self.poll.rsplit("/", 1)[1]))
        self.digest = hashlib.sha256(identifier.encode()).hexdigest()
        check(self.poll == self.canonical + "/oauth2/token/" + identifier and
              self.redirect == self.canonical + "/oauth2/token/initiate/" + self.digest,
              "public origin or authorization correlation")
        check(set(fields["scope"].split()) == ({"email", "openid"} if self.oidc else {"email"})
              and fields["x_token_endpoint"] == self.probe.endpoint, "job hints")
        self.evidence["challenge"] = True

    def before(self, method, path, headers):
        url = self.origin + path
        if self.prefix:
            headers.update({"X-Forwarded-Proto": "https", "X-Forwarded-Host": urlsplit(url).netloc,
                            "X-Forwarded-Prefix": self.prefix})
        if url == self.poll:
            check(not headers.get("Cookie"), "driver shared browser cookies")
            if method == "GET":
                if self.case == "callback-first":
                    check(self.completed.wait(30), "browser did not finish before first poll")
                if self.first_poll is None:
                    self.first_poll = time.monotonic()
        elif urlsplit(url).path.endswith("/oauth2/callback"):
            params = parse_qs(urlsplit(url).query)
            check(url.split("?")[0] == self.callback and params["state"] == [self.state],
                  "incorrect callback or state")
            cookies = SimpleCookie(headers.get("Cookie", ""))
            if self.oidc:
                check(NONCE in cookies and cookies[NONCE].value == self.cookie, "browser nonce")
            else:
                check(NONCE not in cookies, "plain OAuth2 sent nonce")
            self.evidence["browser_nonce"] = self.oidc
            if self.case == "origin-conflict":
                headers["X-Forwarded-Proto"] = "http"
        return path.removeprefix(self.prefix)

    def after(self, method, path, status, headers, data):
        url = self.origin + path
        if method in ("POST", "HEAD") and status == 401 and self.redirect is None:
            self.challenge(headers)
        elif url == self.redirect:
            check(status == 303, "initiate response")
            location = headers["Location"]
            check(location.split("?")[0] == self.probe.authorize, "authorization destination")
            params = parse_qs(urlsplit(location).query)
            self.state = params["state"][0]
            payload = self.state.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
            check(claims["handler_state"] == self.digest and "trino_oauth_ui" in claims["aud"]
                  and claims["exp"] > time.time(), "state association")
            cookie = nonce_cookie(headers)
            if self.oidc:
                check(cookie and cookie["secure"] and cookie["httponly"]
                      and cookie["path"] == urlsplit(self.callback).path, "nonce attributes")
                self.cookie = cookie.value
                check(params["nonce"] == [hashlib.sha256(self.cookie.encode()).hexdigest()],
                      "nonce digest")
            else:
                check(cookie is None and "nonce" not in params, "plain OAuth2 created nonce")
            self.evidence["initiate"] = status
        elif url.split("?")[0] == self.callback:
            if self.case == "origin-conflict":
                check(status == 400 and not headers.get("Location"), "insecure callback accepted")
                self.evidence["callback"] = status
                self.completed.set()
                return
            check("text/html" in headers["Content-Type"] and data and self.state.encode() not in data,
                  "callback HTML")
            if self.probe.nova:
                check("no-store" in headers["Cache-Control"], "cacheable callback")
            if self.oidc:
                cookie = nonce_cookie(headers)
                check(cookie and cookie["path"] == urlsplit(self.callback).path and
                      cookie["max-age"] == "0", "nonce not cleared")
            failed = self.case in ("deny", "exchange-failed") or (self.local and self.case == "missing")
            if not failed:
                check(b"close" in data.lower(), "missing completion message")
            else:
                check(any(word in data.lower() for word in (b"fail", b"denied", b"error", b"unable")),
                      "missing failure message")
            self.evidence["page"] = "failure" if failed else "success"
            self.evidence["callback"] = status
            self.completed.set()
        elif url == self.poll:
            check(status == 200, "driver result status")
            if method == "DELETE":
                check(not data, "DELETE body")
                self.evidence["delete"] = True
                return
            if self.probe.nova:
                check("no-store" in headers["Cache-Control"], "cacheable token response")
            result = json.loads(data)
            check(len(result) == 1 and set(result) <= {"nextUri", "token", "error"}, "poll body")
            if "nextUri" in result:
                check(result["nextUri"] == self.poll, "public continuation URI")
                self.ready.set()
            self.evidence.setdefault("poll", []).append(next(iter(result)))


@contextmanager
def attempt(probe, origin, case, driver, printed, prefix=None):
    record = dict(case=case, driver=driver, requested="print" if printed else "default")
    probe.report.setdefault("attempts", []).append(record)
    flow = Flow(probe, origin, case, record, prefix)
    issuer = read(probe.directory / "endpoints.json")["issuer"]
    if not probe.nova:
        issuer = issuer.replace("127.0.0.1", "auth.test")
    control = probe.directory / "control.json"
    saved = read(control)
    write(control, dict(saved, callback=flow.callback, oidc=flow.oidc, case=case,
                        local=flow.local, issuer=issuer))
    probe.flow = flow
    probe.calls = []
    baseline = len(probe.events())
    try:
        yield flow
        check(not probe.leaked and all(call["method"] != "error" for call in probe.calls),
              "browser edge failed")
        events = [e for e in probe.events()[baseline:] if e["action"] in ("authorize", "exchange")]
        expected = ["authorize", "exchange"]
        if case in ("deny", "close", "origin-conflict"):
            expected = ["authorize"]
        check([e["action"] for e in events] == expected, "issuer request sequence")
        if len(events) == 2:
            check(events[1]["matched"] and events[1]["status"] ==
                  (400 if case == "exchange-failed" else 200), "code redemption")
        record["issuer"] = events
    finally:
        probe.flow = None
        write(control, saved)


def invocation(probe, origin, driver, printed, case, sql, jdbc, opener):
    private = probe.directory
    files = {"ca.pem": private / "ca.pem"}
    if driver == "cli":
        command_line = ["/usr/bin/trino", "--server", origin, "--truststore-path", "/probe/ca.pem",
                        "--output-format", "CSV", "--execute", sql, "--user", "etl",
                        "--external-authentication"]
        if printed:
            command_line.append("--external-authentication-redirect-handler=PRINT")
    else:
        settings = dict(SSL="true", SSLTrustStorePath="/probe/ca.pem", validateConnection="false",
                        user="etl", externalAuthentication="true")
        if printed:
            settings["externalAuthenticationRedirectHandlers"] = "PRINT"
        if case == "validate-without-user":
            del settings["user"]
            settings["validateConnection"] = "true"
        if case == "client-timeout":
            settings["externalAuthenticationTimeout"] = "1s"
        files.update({"driver.jar": probe.jar, "driver.properties": private / "driver.properties",
                      "OAuthProbe.java": private / "OAuthProbe.java"})
        files["driver.properties"].write_text("".join(f"{k}={v}\n" for k, v in settings.items()))
        files["OAuthProbe.java"].write_text(jdbc)
        command_line = ["java", "--class-path", "/probe/driver.jar", "/probe/OAuthProbe.java",
                        urlsplit(origin).netloc]
    args = ["docker", *probe.run_args, "--rm", "--user", str(os.getuid()), "--log-driver=none",
            "--mount", f"type=bind,src={opener},dst=/open"]
    for name, source in files.items():
        args.extend(["--mount", f"type=bind,src={source},dst=/probe/{name},readonly"])
    return [*args, "--entrypoint", "/bin/sh", probe.image, "-ec",
            'export PATH=/open:$PATH; exec "$@"', "external", *command_line]


def count(probe, sql):
    escaped = sql.replace("'", "''")
    query = f"SELECT count(*) FROM system.runtime.queries WHERE query = '{escaped}'"
    return int(probe.pages(query, probe.monitor)[0][0])


def official(probe, origin, navigate, jdbc, driver, printed, case, sql="SELECT current_user"):
    if case == "client-timeout":
        # Keep this negative registration check independent of earlier history eviction.
        sql = "SELECT current_user AS timeout_" + driver
        jdbc = jdbc.replace("SELECT current_user", sql)
    before = count(probe, sql)
    with attempt(probe, origin, case, driver, printed) as flow, handoff(probe.directory) as (name, fd):
        args = invocation(probe, origin, driver, printed, case, sql, jdbc, name)
        record = flow.evidence
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            url = live_redirect(proc, fd, printed, record)
            check(url == flow.redirect, "different browser redirect")
            if case == "poll-first":
                check(flow.ready.wait(25), "no pending result before redirect")
            if case == "client-timeout":
                # The driver checks its own deadline between two long polls.
                proc.communicate(timeout=165 if driver == "cli" else 40)
                elapsed = time.monotonic() - flow.first_poll
                record["wait_seconds"] = round(elapsed, 2)
                check(proc.returncode != 0 and set(record["poll"]) == {"nextUri"}, "driver timeout")
                check(elapsed >= (119 if driver == "cli" else 1), "driver quit too early")
            last = navigate(url)
            if case == "close":
                check(last.split("?")[0] == probe.authorize, "browser did not reach provider")
                navigate(None)
                record["browser_closed"] = True
            else:
                check(last.split("?")[0] == flow.callback and flow.completed.is_set(),
                      "browser did not reach callback")
                check(record["callback"] == (400 if case == "exchange-failed" else 200),
                      "callback result status")
            if case == "client-timeout":
                code, _, data = probe.request("GET", urlsplit(flow.poll).path)
                check(code == 200 and set(json.loads(data)) == {"token"}, "FE timed out with driver")
                code, _, data = probe.request("DELETE", urlsplit(flow.poll).path)
                check(code == 200 and not data, "late cleanup")
                record["late_delivery"] = True
                output = b""
            else:
                output, _ = proc.communicate(timeout=150)
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            proc.stdout.close()
        record["exit"] = proc.returncode
        posts = [call for call in probe.calls if call["method"] == "POST"]
        success = case not in ("deny", "exchange-failed", "close", "client-timeout")
        check((proc.returncode == 0) == success, "official driver outcome")
        check([(post["status"], post["bearer"]) for post in posts] ==
              ([(401, False), (200, True)] if success else [(401, False)]), "SQL submission sequence")
        if success:
            check(record["poll"][-1] == "token" and record["delete"], "driver result receipt")
            if case != "insert":
                expected = b'"etl"' if driver == "cli" else b"JDBC_OK"
                check(expected in output.splitlines(), "mapped SQL identity")
                record["identity"] = "etl"
        elif case != "client-timeout":
            check(record["poll"][-1] == "error", "driver error delivery")
        record["registrations"] = count(probe, sql) - before
        check(record["registrations"] == int(success), "SQL registration count")


def protocol(probe, origin, navigate, case):
    """Use a private HTTP caller to inspect results before any automatic client retries."""
    sql = "SELECT current_user"
    before = count(probe, sql)
    with attempt(probe, origin, case, "http", False) as flow:
        status, headers, _ = probe.request("POST", sql=sql, headers={"Host": urlsplit(origin).netloc})
        check(status == 401, "challenge status")
        flow.challenge(headers)
        path = urlsplit(flow.poll).path
        if case == "cancel":
            status, _, body = probe.request("DELETE", path)
            check(status == 200 and not body, "early DELETE")
        if case == "invalid-state":
            probe.abandon_poll(path)
            flow.evidence["abandoned_poll"] = True
            status, _, _ = probe.request("GET", "/oauth2/callback?state=invalid&error=access_denied")
            check(status == 400, "uncorrelated callback accepted")
            status, _, data = probe.request("GET", path, headers={"Host": urlsplit(origin).netloc})
            check(status == 200 and json.loads(data) == {"nextUri": flow.poll},
                  "invalid state terminated poll")
        check(navigate(flow.redirect).split("?")[0] == flow.callback, "browser callback")
        missing_local = case == "missing" and flow.local
        check(flow.evidence["callback"] == (400 if missing_local else 200), "browser status")
        status, _, data = probe.request("GET", path)
        result = json.loads(data)
        terminal = "error" if case == "cancel" or missing_local else "token"
        check(status == 200 and set(result) == {terminal}, "client result")
        flow.evidence["terminal"] = terminal
        if case == "missing" and not flow.local:
            status, _, _ = probe.request("POST", bearer=result["token"], sql=sql)
            check(status == 401, "missing UserInfo principal on resubmission")
            flow.evidence["resubmit"] = status
        status, _, data = probe.request("DELETE", path)
        check(status == 200 and not data, "late DELETE")
        status, _, data = probe.request("GET", path)
        check(status == 200 and json.loads(data) == result, "changed first outcome")
        flow.evidence["registrations"] = count(probe, sql) - before
        check(flow.evidence["registrations"] == 0, "unexpected registration")


def conflicting_callback(probe, origin, navigate):
    # Drive a valid signed state all the way to a callback whose public origin
    # has become insecure. The provider must see no attempt to redeem the code.
    sql = "SELECT current_user"
    before = count(probe, sql)
    with attempt(probe, origin, "origin-conflict", "http", False) as flow:
        host = urlsplit(origin).netloc
        forwarded = {"Host": host, "X-Forwarded-Host": host, "X-Forwarded-Prefix": flow.prefix,
                     "X-Forwarded-Proto": "https"}
        status, headers, _ = probe.request("POST", sql=sql, headers=forwarded)
        check(status == 401, "challenge status")
        flow.challenge(headers)
        navigate(flow.redirect)
        check(flow.completed.is_set(), "missing callback with conflicting origin")
        path = urlsplit(flow.poll).path.removeprefix(flow.prefix)
        status, _, data = probe.request("GET", path, headers=forwarded)
        check(status == 200 and json.loads(data) == {"nextUri": flow.poll},
              "insecure callback changed client outcome")
        status, _, data = probe.request("DELETE", path, headers=forwarded)
        check(status == 200 and not data and count(probe, sql) == before, "insecure login cleanup")


def public_origin(probe):
    host = f"auth.test:{probe.port}"
    forwarded = {"X-Forwarded-Proto": "http", "X-Forwarded-Host": host}
    sequence = len(probe.events())
    status, headers, _ = probe.request("POST", sql="SELECT current_user")
    check(status == 401, "fixture challenge")
    challenge = dict(re.findall(r'([a-z_]+)="([^"]*)"', headers["WWW-Authenticate"]))
    poll = urlsplit(challenge["x_token_server"]).path
    for method, path in [("POST", "/v1/statement"), ("GET", urlsplit(challenge["x_redirect_server"]).path),
                         ("GET", "/oauth2/callback?state=invalid&code=invalid"),
                         ("GET", poll), ("DELETE", poll)]:
        status, headers, _ = probe.request(method, path, sql="SELECT current_user" if method == "POST"
                                           else "", headers=forwarded)
        check(status == 400 and not headers.get("WWW-Authenticate") and not headers.get("Location"),
              "insecure public origin")
    check(not any(e["action"] == "exchange" for e in probe.events()[sequence:]), "unsafe exchange")
    probe.report["public_http"] = 400


def reference_prefix(probe, origin):
    """Observe 484's own URI and cookie choices independently of NovaRocks."""
    forwarded = {"X-Forwarded-Proto": "https", "X-Forwarded-Host": urlsplit(origin).netloc,
                 "X-Forwarded-Prefix": "/lake", "Host": urlsplit(origin).netloc}
    status, headers, _ = probe.request("POST", sql="SELECT current_user", headers=forwarded)
    check(status == 401, "reference prefix challenge")
    fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', headers["WWW-Authenticate"]))
    path = urlsplit(fields["x_redirect_server"]).path
    status, headers, _ = probe.request("GET", path.removeprefix("/lake"), headers=forwarded)
    check(status == 303, "reference prefix initiation")
    callback = parse_qs(urlsplit(headers["Location"]).query)["redirect_uri"][0]
    cookie = nonce_cookie(headers)
    check(cookie["path"] == "/oauth2/callback", "reference nonce path")
    probe.report["prefix"] = dict(challenge_prefixed=path.startswith("/lake/"),
                                  callback_prefixed=callback == origin + "/lake/oauth2/callback",
                                  cookie_prefixed=False)


def exercise(probe, origin, jdbc):
    phase = probe.phase
    if phase == "browser-prefix":
        public_origin(probe)
    if phase == "browser-stop":
        status, headers, _ = probe.request("POST", sql="SELECT current_user")
        check(status == 401, "pending challenge")
        fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', headers["WWW-Authenticate"]))
        status, _, data = probe.request("GET", urlsplit(fields["x_token_server"]).path)
        check(status == 200 and json.loads(data) == {"nextUri": fields["x_token_server"]},
              "no pending login before cluster shutdown")
        probe.report["pending_before_stop"] = True
        return
    if not probe.nova:
        reference_prefix(probe, origin)
    with chromium(probe.directory, probe.report) as navigate:
        def run(driver, printed, case, sql="SELECT current_user"):
            official(probe, origin, navigate, jdbc, driver, printed, case, sql)

        if phase in ("browser-root", "browser-prefix"):
            for driver in ("cli", "jdbc"):
                run(driver, False, "poll-first" if driver == "cli" else "callback-first")
                run(driver, True, "normal")
        if phase == "browser-prefix":
            conflicting_callback(probe, origin, navigate)
        if phase == "browser-root":
            run("cli", True, "deny")
            run("jdbc", False, "exchange-failed")
            protocol(probe, origin, navigate, "cancel")
            protocol(probe, origin, navigate, "invalid-state")
            protocol(probe, origin, navigate, "missing")
            schema = "external_candidate" if probe.nova else "external_reference"
            table = f"lake.{schema}.orders"
            probe.pages(f"CREATE SCHEMA lake.{schema}", probe.monitor)
            probe.pages(f"CREATE TABLE {table} (id bigint)", probe.monitor)
            run("cli", True, "insert", f"INSERT INTO {table} VALUES (103)")
            rows = probe.pages(f"SELECT id FROM {table}", probe.monitor)
            check(len(rows) == 1 and str(rows[0][0]) == "103", "expected one insert")
            probe.report["inserted_rows"] = 1
            if probe.nova:
                run("jdbc", True, "client-timeout")
                run("cli", True, "client-timeout")
        elif phase == "browser-local":
            protocol(probe, origin, navigate, "missing")
            run("jdbc", True, "normal")
        elif phase == "browser-timeout":
            run("cli", False, "close")
        elif phase in ("browser-plain", "browser-restart"):
            run("cli", False, "normal")
