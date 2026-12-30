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

"""Exercise a coordinator and 484 independently through the same controlled issuer."""
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
from urllib.parse import urlsplit
import uuid

from browser import chromium, count, handoff, live_redirect
from clients import PATH, SQL, check
from idp import read, token, write


def fields(headers, origin):
    challenge = headers.get_all("WWW-Authenticate", [])
    check(len(challenge) == 1 and challenge[0].startswith("Bearer "), "OAuth challenge")
    values = dict(re.findall(r'([a-z_]+)="([^"]*)"', challenge[0]))
    check(set(values) in ({"x_token_server"}, {"x_redirect_server", "x_token_server",
                                               "x_token_endpoint", "scope"}), "challenge fields")
    identifier = str(uuid.UUID(values["x_token_server"].rsplit("/", 1)[1]))
    check(values["x_token_server"] == origin + "/oauth2/token/" + identifier, "poll origin")
    if "x_redirect_server" in values:
        check(values["x_redirect_server"].startswith(origin + "/oauth2/token/initiate/"),
              "browser origin")
    return values


def poll(probe, uri):
    status, _, data = probe.request("GET", urlsplit(uri).path)
    result = json.loads(data)
    check(status == 200 and set(result) in ({"token"}, {"error"}), "expected terminal delivery")
    return result


class Attempt:
    """Keep opaque material private and retain only observed steps and counts."""

    def __init__(self, probe, origin, navigate, case, options):
        self.probe, self.origin, self.navigate = probe, origin, navigate
        self.options = options
        self.control = probe.directory / "control.json"
        self.record = dict(case=case, callbacks=[], opened=0, statements={}, heads=[])
        probe.report.setdefault("attempts", []).append(self.record)
        self.targets = {}
        self.pending = {}
        self.redirect = None
        self.initial = None
        self.baseline = len(probe.events())
        self.before_resubmit = None
        self.hold_until_expired = False

    def events(self, action):
        return [e for e in self.probe.events()[self.baseline:] if e["action"] == action]

    def update(self, **changes):
        self.options.update(changes)
        write(self.control, self.options)

    def expire(self):
        # Use the provider's clock and the actual issuance, never time since JVM start.
        issued = self.events("exchange")[-1]
        time.sleep(max(0, issued["expires"] + 1 - time.time()))

    def watch(self, sql, label):
        self.targets[sql] = label
        self.record["statements"][label] = dict(posts=[], polls=[])

    def observe(self, method, path, headers, body):
        """Per-request closure keeps two concurrent submissions separate."""
        uri = self.origin + path
        if path.startswith("/oauth2/callback?"):
            return lambda status, _, data: self.record["callbacks"].append(status)
        if method == "GET" and uri in self.pending:
            item = self.pending[uri]

            def delivered(status, _, data):
                result = json.loads(data)
                check(status == 200 and len(result) == 1, "driver poll")
                item["polls"].append(next(iter(result)))

            return delivered
        if path != PATH or method not in ("POST", "HEAD"):
            return None
        label = self.targets.get(body.decode().strip()) if method == "POST" else None
        item = self.record["statements"].get(label)
        auth = next((v for k, v in headers.items() if k.lower() == "authorization"), None)
        if item is not None:
            if self.initial:
                item.setdefault("used_initial", []).append(auth == self.initial)
            if not item["posts"] and self.options["case"] == "job":
                self.update(revoke_job=True)
            if not item["posts"] and self.hold_until_expired:
                self.expire()
            if item["posts"] and self.before_resubmit:
                # UI tests may hold the first business retry until UserInfo recovers.
                self.before_resubmit(label)

        def received(status, response, data):
            if method == "HEAD":
                check(not any(k.lower() in ("x-trino-user", "x-trino-original-user")
                              for k in headers), "JDBC connection HEAD supplied a user")
                self.record["heads"].append(status)
                if status == 200:
                    check(auth and (self.initial is None or auth == self.initial),
                          "JDBC connections warmed with different credentials")
                    self.initial = auth
            if item is not None:
                item["posts"].append(status)
            if status == 401:
                challenge = fields(response, self.origin)
                self.redirect = challenge.get("x_redirect_server")
                if item is not None:
                    item["challenge"] = "full" if self.redirect else "poll-only"
                    self.pending[challenge["x_token_server"]] = item

        return received

    def opened(self, proc, fd):
        url = live_redirect(proc, fd, True, self.record)
        check(url == self.redirect, "driver opened a different challenge")
        self.open(url)

    def open(self, url):
        self.record["opened"] += 1
        target = self.navigate(url)
        check(target.split("?")[0] == self.origin + "/oauth2/callback", "callback location")

    def login(self, fail=False):
        status, headers, _ = self.probe.request("POST", sql=SQL, headers={
            "Host": urlsplit(self.origin).netloc})
        check(status == 401, "expected login challenge")
        values = fields(headers, self.origin)
        self.open(values["x_redirect_server"])
        check(self.record["callbacks"][-1] == (400 if fail else 200), "login callback status")
        outcome = poll(self.probe, values["x_token_server"])
        check(set(outcome) == ({"error"} if fail else {"token"}), "login delivery")
        self.record["login"] = next(iter(outcome))
        if not fail:
            self.record["authorization_bytes"] = len("Bearer " + outcome["token"])
            return outcome["token"]

    def challenge(self, bearer, expected, method="POST", path=PATH, sql=SQL):
        status, headers, _ = self.probe.request(method, path, bearer, sql if method == "POST" else "",
                                                headers={"Host": urlsplit(self.origin).netloc})
        check(status == 401, "expired credential accepted")
        values = fields(headers, self.origin)
        full = "x_redirect_server" in values
        check(full == (expected == "full"), "wrong refresh challenge")
        self.record.setdefault("challenges", []).append(expected)
        if not full:
            result = poll(self.probe, values["x_token_server"])
            check(set(result) == {expected}, "unexpected refresh delivery")
            return result.get("token")

    def deliveries(self):
        # This independent observation happens after the drivers exit. A client
        # that used a shared cache might never have polled its own result.
        for uri, item in self.pending.items():
            if item["challenge"] == "poll-only":
                item["delivered"] = next(iter(poll(self.probe, uri)))
                check(not item["polls"] or item["polls"] == [item["delivered"]],
                      "driver result disagrees with published result")


@contextmanager
def attempt(probe, origin, navigate, case, lifetime=2, **changes):
    issuer = read(probe.directory / "endpoints.json")["issuer"]
    if not probe.nova:
        issuer = issuer.replace("127.0.0.1", "auth.test")
    options = dict(callback=origin + "/oauth2/callback", issuer=issuer, case=case,
                   oidc=probe.phase not in ("refresh-plain", "refresh-restart"),
                   local=probe.phase.startswith("refresh-local"),
                   lifetime=lifetime, **changes)
    run = Attempt(probe, origin, navigate, case, options)
    saved = read(run.control)
    probe.calls = []
    probe.observe = run.observe
    try:
        run.update()
        yield run
        requested = ["email", "openid"] if options["oidc"] else ["email"]
        check(all(e.get("scope") == requested for e in run.events("refresh")), "FE refresh scopes")
        check(not probe.leaked and all(c["method"] != "error" for c in probe.calls),
              "client edge failed")
    finally:
        probe.observe = None
        write(run.control, saved)
        run.record["refresh"] = run.events("refresh")
        run.record["exchanges"] = len(run.events("exchange"))
        run.record["authorizations"] = len(run.events("authorize"))


def missing_email(probe, origin, navigate):
    """In UserInfo mode only the optional serialization step requires email."""
    before = count(probe, SQL)
    with attempt(probe, origin, navigate, "missing", lifetime=60) as run:
        failure = run.options["local"] or not probe.phase.endswith("-off")
        session = run.login(failure)
        if not failure:
            run.challenge(session, "full")
        check(not run.events("refresh") and count(probe, SQL) == before, "missing email registered")


def protocol(probe, origin, navigate):
    with attempt(probe, origin, navigate, "rotate", renewed_lifetime=2) as run:
        session = run.login()
        check(probe.pages(SQL, session) == [["etl"]] and not run.events("refresh"), "early refresh")
        run.expire()
        if probe.nova and probe.phase == "refresh-root":
            status, headers, _ = probe.request("POST", bearer=session, sql=SQL, headers={
                "X-Forwarded-Proto": "http", "X-Forwarded-Host": urlsplit(origin).netloc})
            check(status == 400 and not headers.get("WWW-Authenticate") and not run.events("refresh"),
                  "conflicting public protocol reached issuer")
        before = count(probe, SQL)
        for action in ("rotate", "retain", "revoke"):
            run.update(renewal=action)
            session = run.challenge(session, "error" if action == "revoke" else "token")
            if session:
                time.sleep(max(0, run.events("refresh")[-1]["expires"] + 1 - time.time()))
        check([e["status"] for e in run.events("refresh")] == [200, 200, 400],
              "rotation, retention or revocation")
        check(count(probe, SQL) == before, "authentication submitted SQL")
    for case, expected in (("no-refresh", "full"), ("invalid-token", "error"), ("issue", "full"),
                           ("unparseable", "full"), ("disconnect", "full")):
        with attempt(probe, origin, navigate, case, renewal=case) as run:
            session = run.login()
            run.expire()
            if case == "issue":
                # Read one validates the new grant. Read two is session issuance.
                # A third read can be selected separately for a second UI issue.
                run.update(fail_userinfo_on=2)
            run.challenge(session, expected)
            check(len(run.events("refresh")) == int(case != "no-refresh"), "refresh count")


def continuity(probe, origin, navigate):
    with attempt(probe, origin, navigate, "continuation", lifetime=6) as run:
        session = run.login()
        query = ("SELECT sequential_number, rpad('', 65536, 'x') "
                 "FROM TABLE(sequence(1, 64)) ORDER BY sequential_number")

        def submit(sql):
            status, _, data = probe.request("POST", bearer=session, sql=sql)
            result = json.loads(data)
            check(status == 200 and result.get("nextUri"), "missing original link")
            return result

        page = submit(query)
        identifier = page["id"]
        detail = "/v1/query/" + identifier
        cancel = submit("SELECT sleep(60)")
        run.expire()
        run.update(unavailable=True)
        baseline = len(probe.events())
        try:
            heartbeat = probe.request("HEAD", urlsplit(page["nextUri"]).path, session)
            deletion = probe.request("DELETE", urlsplit(cancel["nextUri"]).path, session)
            check(heartbeat[0] == 200 and not heartbeat[2] and deletion[0] == 204, "continuation")
            sequence = []
            pages = 0
            while True:
                if page.get("data"):
                    pages += 1
                    for number, payload in page["data"]:
                        check(payload == "x" * 65536, "original page payload")
                        sequence.append(int(number))
                if not page.get("nextUri"):
                    break
                status, _, data = probe.request("GET", urlsplit(page["nextUri"]).path, session)
                check(status == 200, "continuation required authentication")
                page = json.loads(data)
            check(sequence == list(range(1, 65)) and pages >= 2 and not page.get("error"),
                  "incomplete original query")
            check(not any(e["action"] in ("refresh", "userinfo", "exchange") and not e.get("monitor")
                          for e in probe.events()[baseline:]), "continuation reached issuer")
            run.record["original"] = dict(pages=pages, rows=64, heartbeat=200, cancelled=204)
        finally:
            run.update(unavailable=False)
        run.update(renewal="retain")
        for method, path in (("GET", detail), ("PUT", detail + "/killed"), ("DELETE", detail)):
            run.challenge(session, "token", method, path)
        renewed = run.challenge(session, "token")
        check(probe.pages("SELECT current_user, current_groups()", renewed) == [["etl", ["loaders"]]],
              "renewed user and groups")
        status, _, body = probe.request("GET", detail, renewed)
        check(status == 200 and json.loads(body)["queryId"] == identifier, "query detail")
        owner = f"""SELECT "user" FROM system.runtime.queries WHERE query_id = '{identifier}'"""
        check(probe.pages(owner, probe.monitor) == [["etl"]], "query owner")
        check(probe.request("PUT", detail + "/killed", renewed, "late kill")[0] == 409,
              "late kill of completed query")
        check(probe.request("DELETE", detail, renewed)[0] == 204, "administrative deletion")
        check(len(run.events("refresh")) == 4, "management refresh count")


def bind(source, target, writable=False):
    return ["--mount", f"type=bind,src={source},dst={target}" + ("" if writable else ",readonly")]


@contextmanager
def process(probe, entry, mounts, args):
    cmd = ["docker", *probe.run_args, "--rm", "--user", str(os.getuid()), "--log-driver=none",
           *bind(probe.directory / "ca.pem", "/probe/ca.pem"), *mounts,
           "--entrypoint", entry, probe.image, *args]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        proc.stdout.close()


def job(probe, origin, expired):
    """A revoked job credential is replaced by the CLI, never by the coordinator."""
    sql = "SELECT current_user AS job_retry"
    common = ["--server", origin, "--user", "etl", "--truststore-path", "/probe/ca.pem",
              "--output-format", "CSV"]
    with attempt(probe, origin, None, "job") as run:
        run.watch(sql, "job")
        mounts = bind(probe.directory / "nightly.secret", "/probe/job.secret")
        args = ["-ec", 'export TRINO_OAUTH2_CLIENT_SECRET="$(cat /probe/job.secret)"; '
                'exec /usr/bin/trino "$@"', "trino", *common, "--oauth2-client-id", "nightly",
                "--oauth2-client-secret", "--oauth2-scope", "warehouse", "--execute", f"{SQL}; {sql}"]
        with process(probe, "/bin/sh", mounts, args) as proc:
            output, _ = proc.communicate(timeout=120)
            check(proc.returncode == 0 and output.splitlines().count(b'"etl"') == 2, "job identity")
        item = run.record["statements"]["job"]
        check(item["posts"] == [401, 200] and not item["polls"] and count(probe, sql) == 1,
              "job retry or registration")
        check([e["scope"] for e in run.events("token")] == [["warehouse"], ["warehouse"]]
              and not run.events("refresh") and not run.events("authorize"), "job token acquisition")
        run.record["grants"] = 2
    with attempt(probe, origin, None, "expired-native") as run:
        sql = "SELECT current_user AS expired_native"
        run.watch(sql, "native")
        mounts = bind(expired, "/probe/expired.properties")
        args = ["-ec", 'export TRINO_CONFIG=/probe/expired.properties; exec /usr/bin/trino "$@"',
                "trino", *common, "--execute", sql]
        with process(probe, "/bin/sh", mounts, args) as proc:
            proc.communicate(timeout=120)
            check(proc.returncode != 0, "expired native token accepted")
        item = run.record["statements"]["native"]
        check(item["posts"] == [401] and item["challenge"] == "full" and not item["polls"]
              and not run.events("refresh") and count(probe, sql) == 0, "native bearer renewed")


def cli(probe, origin, navigate, preset, renewal):
    mode = "preset" if preset else "external"
    case = f"cli_{mode}_{renewal}"
    sql = f"SELECT current_user AS {case}"
    before = count(probe, sql)
    failure = renewal == "revoke" or (preset and renewal == "unparseable")
    with attempt(probe, origin, navigate, case, lifetime=4, renewal=renewal) as run, \
            handoff(probe.directory) as (directory, fd):
        run.watch(sql, case)
        args = ["--server", origin, "--user", "etl", "--truststore-path", "/probe/ca.pem",
                "--output-format", "CSV"]
        if preset:
            session = run.login()
            (Path(directory) / "cli.properties").write_text("access-token=" + session + "\n")
            run.expire()
            args += ["--execute", sql]
        else:
            run.hold_until_expired = True
            args += ["--external-authentication", "--external-authentication-redirect-handler=PRINT",
                     "--execute", f"{SQL}; {sql}"]
        launch = 'export TRINO_CONFIG=/open/cli.properties; ' if preset else ''
        command = ["-ec", launch + 'exec /usr/bin/trino "$@"', "trino", *args]
        with process(probe, "/bin/sh", bind(directory, "/open"), command) as proc:
            if not preset:
                run.opened(proc, fd)
                if renewal == "unparseable":
                    run.opened(proc, fd)
            output, _ = proc.communicate(timeout=150)
            run.record["exit"] = proc.returncode
            check((proc.returncode != 0) == failure, "CLI result")
            if not failure:
                check(b'"etl"' in output.splitlines(), "CLI user")
        run.deliveries()
        item = run.record["statements"][case]
        check(item["posts"] == ([401] if failure else [401, 200]), "CLI retry count")
        check(len(run.events("refresh")) == 1, "CLI refresh count")
        if renewal == "unparseable":
            check(item["challenge"] == "full" and item["polls"] == ([] if preset else ["token"]),
                  "CLI interactive fallback")
        else:
            check(item["challenge"] == "poll-only" and
                  item["polls"] == ["error" if failure else "token"], "CLI poll")
        item["registrations"] = count(probe, sql) - before
        check(item["registrations"] == int(not failure), "CLI statement registration")


def wait_for(marker, processes):
    until = time.monotonic() + 60
    while not marker.exists():
        check(all(p.poll() is None for p in processes), "JDBC exited during startup")
        check(time.monotonic() < until, "JDBC synchronization timeout")
        time.sleep(0.025)


def jdbc(probe, origin, navigate, table, first, cache, renewal="rotate"):
    """Warm the real connections before expiry, then release the target POSTs together."""
    preset = cache == "preset"
    ids = [first, first + 1] if cache != "default" and renewal == "rotate" else [first]
    sql = {i: f"INSERT INTO {table} SELECT {i}, current_user" for i in ids}
    case = f"jdbc_{cache}_{renewal}"
    with attempt(probe, origin, navigate, case, lifetime=8,
                 renewal=renewal, pair=preset and len(ids) == 2) as run, ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=probe.directory)))
        _, fd = stack.enter_context(handoff(probe.directory))
        mounts = [*bind(root, "/run/probe", True), *bind(probe.jar, "/probe/driver.jar"),
                  *bind(Path(__file__).with_name("RefreshProbe.java").resolve(), "/probe/RefreshProbe.java")]
        processes = []
        for i in ids:
            run.watch(sql[i], i)
            (root / f"sql-{i}").write_text(sql[i])
            if cache == "MEMORY" and i != first:
                continue
            home = "home" if cache == "SYSTEM" else f"home-{i}"
            (root / home).mkdir(exist_ok=True)
            args = [f"-Duser.home=/run/probe/{home}", "--class-path", "/probe/driver.jar",
                    "/probe/RefreshProbe.java", urlsplit(origin).netloc, str(i)]
            if cache == "MEMORY":
                args.append("pair")
            processes.append(stack.enter_context(process(probe, "java", mounts, args)))
        for i in ids[:len(processes)]:
            wait_for(root / f"started-{i}", processes)
        settings = dict(SSL="true", SSLTrustStorePath="/probe/ca.pem",
                        validateConnection="true", user="etl")
        if preset:
            settings["accessToken"] = run.login()
        else:
            settings.update(externalAuthentication="true", externalAuthenticationRedirectHandlers="PRINT")
            if cache != "default":
                settings["externalAuthenticationTokenCache"] = cache
        (root / "client.properties").write_text("".join(f"{k}={v}\n" for k, v in settings.items()))
        for i in ids:
            (root / f"start-{i}").touch()
            if not preset and i == first:
                run.opened(processes[0], fd)
            wait_for(root / f"ready-{i}", processes)
        check(run.record["heads"].count(200) == len(ids) and not run.events("refresh")
              and len(run.events("exchange")) == 1, "JDBC cache or premature refresh")
        run.expire()
        (root / "go").touch()
        if renewal == "unparseable" and not preset:
            run.opened(processes[0], fd)
        for proc in processes:
            proc.communicate(timeout=150)
            run.record.setdefault("exits", []).append(proc.returncode)
            check(proc.returncode == 0, "JDBC probe failed")
        run.deliveries()
        published = []
        for i in ids:
            success = (root / f"inserted-{i}").exists()
            check(success != (root / f"failed-{i}").exists(), "missing JDBC outcome")
            item = run.record["statements"][i]
            posts = item["posts"]
            check(posts == ([401, 200] if success else [401]) or
                  (success and cache in ("MEMORY", "SYSTEM") and posts == [200]), "JDBC retry count")
            check(item["used_initial"] == [code == 401 for code in posts], "JDBC credential transition")
            if posts[0] == 401:
                if renewal == "unparseable":
                    check(item["challenge"] == "full" and item["polls"] == ([] if preset else ["token"])
                          and success != preset,
                          "JDBC browser reauthentication")
                else:
                    check(item["challenge"] == "poll-only", "JDBC refresh challenge")
                    published.append(item["delivered"])
                    if cache not in ("MEMORY", "SYSTEM"):
                        check(item["polls"] == ["token" if success else "error"], "JDBC poll")
            item["registrations"] = count(probe, sql[i])
            rows = probe.pages(f"SELECT actor FROM {table} WHERE id = {i}", probe.monitor)
            check(item["registrations"] == int(success) and rows == ([["etl"]] if success else []),
                  "JDBC registration or write count")
            item["rows"] = rows
        calls = run.events("refresh")
        if renewal == "unparseable":
            check(len(calls) == 1 and run.record["opened"] == (1 if preset else 2),
                  "JDBC reauthentication count")
        elif renewal == "revoke":
            check(published == ["error"] and len(calls) == 1, "JDBC revocation")
        else:
            check(1 <= len(calls) == len(published) <= len(ids) and published.count("token") == 1
                  and published.count("error") == len(calls) - 1, "JDBC delivery count")
            check(sorted(e["status"] for e in calls) == [200] + [400] * (len(calls) - 1),
                  "JDBC issuer rotation")
            if preset:
                check(len(calls) == 2, "independent processes did not both send the old session")


def exercise(probe, origin):
    phase = probe.phase
    if not probe.nova and phase.startswith("refresh-local"):
        issuer = read(probe.directory / "endpoints.json")["issuer"].replace("127.0.0.1", "auth.test")
        probe.monitor = token(probe.directory, "monitor", user="monitor", iss=issuer)
    previous = probe.directory / ("candidate.session" if probe.nova else "reference.session")
    expired = previous.with_suffix(".properties")
    if phase == "refresh-job":
        job(probe, origin, expired)
        return
    with chromium(probe.directory, probe.report) as navigate:
        if phase == "refresh-restart":
            with attempt(probe, origin, navigate, "restart") as run:
                run.challenge(previous.read_text(), "full")
                check(not run.events("refresh"), "previous coordinator session renewed")
                check(probe.pages(SQL, run.login()) == [["etl"]], "new coordinator login")
            return
        if phase != "refresh-plain":
            missing_email(probe, origin, navigate)
        if phase.endswith("-off"):
            if phase == "refresh-off":
                with attempt(probe, origin, navigate, "native") as run:
                    raw = run.login()
                    check(probe.pages(SQL, raw) == [["etl"]], "native access token")
                    expired.write_text("access-token=" + raw + "\n")
                    run.expire()
                    run.challenge(raw, "full")
                    check(not run.events("refresh"), "native bearer initiated refresh")
            return
        if phase == "refresh-local":
            return
        protocol(probe, origin, navigate)
        if phase == "refresh-plain":
            # Both this peer and its reference are stopped before the successor
            # starts with the same configuration and a new ephemeral key.
            with attempt(probe, origin, navigate, "restart", lifetime=3600) as run:
                previous.write_text(run.login())
            return
        if probe.nova:
            continuity(probe, origin, navigate)
        with attempt(probe, origin, navigate, "proxy", lifetime=60) as run:
            session = run.login()
            status, _, _ = probe.request("HEAD", bearer=session, headers={
                "X-Trino-Original-User": "other", "X-Trino-User": "other"})
            check(status == (403 if probe.nova else 200), "proxied HEAD")
            probe.pages("SELECT current_user AS proxy_check", session, denied=True)
            check(not run.events("refresh"), "authorization refusal triggered a refresh")
        for preset in (True, False):
            for action in ("rotate", "revoke", "unparseable"):
                cli(probe, origin, navigate, preset, action)
        schema = "renew_candidate" if probe.nova else "renew_reference"
        table = f"lake.{schema}.orders"
        probe.pages(f"CREATE SCHEMA lake.{schema}", probe.monitor)
        probe.pages(f"CREATE TABLE {table} (id bigint, actor varchar)", probe.monitor)
        jdbc(probe, origin, navigate, table, 1, "default")
        jdbc(probe, origin, navigate, table, 2, "default", "revoke")
        jdbc(probe, origin, navigate, table, 3, "default", "unparseable")
        jdbc(probe, origin, navigate, table, 4, "preset")
        jdbc(probe, origin, navigate, table, 6, "MEMORY")
        jdbc(probe, origin, navigate, table, 8, "SYSTEM")
        jdbc(probe, origin, navigate, table, 10, "preset", "unparseable")
