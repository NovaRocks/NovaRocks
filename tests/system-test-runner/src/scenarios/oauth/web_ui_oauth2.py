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

"""Use the installed UI and real clients. Never write cookies or URLs to evidence."""
from contextlib import contextmanager
import http.client
import json
import re
import subprocess
import threading
import time
from urllib.parse import urlsplit

from browser import chromium, count, handoff, invocation, live_redirect
from clients import JDBC, METHODS, PATH, PREFIX, check, configure as common, edge, request, stock
from idp import read, write


INFO = "/ui/auth/info"
LIST = "/ui/api/query"
LANDING = "/ui/logout/logout.html"
SESSION = "__Secure-Trino-OAuth2-Token"
ID = "__Secure-Trino-ID-Token"
NONCE = "__Secure-Trino-Nonce"
BOB = {"X-Trino-User": "bob", "X-Trino-Original-User": "bob"}


def policy(directory, same_name=False):
    principals = [dict(principal=user, user=user, allow=True) for user in ("alice", "monitor", "reader")]
    for user in ("monitor", "alice", "bob", "reader", "etl"):
        if not same_name or user != "alice":
            principals.append(dict(principal=user + "@example[.]com", user=user, allow=True))
    write(directory / "rules.json", dict(
        principals=principals,
        impersonation=[],
        queries=[dict(group="operators", allow=["view", "kill", "execute"]),
                 dict(group="readers", allow=["view", "execute"]),
                 dict(allow=["execute"])],
        system_information=[dict(user="monitor|alice", allow=["read"])]))


def configure(directory, phase):
    common(directory, "refresh-root")
    props = read(directory / "properties.json")
    props["web-ui.enabled"] = "false" if phase.endswith("-disabled") else "true"
    if phase.startswith("ui-oauth-only"):
        props[METHODS] = "PASSWORD"
        props["web-ui.authentication.type"] = "OAUTH2"
    if phase.endswith("-form"):
        props[METHODS] = "OAUTH2,PASSWORD"
        props["web-ui.authentication.type"] = "FORM"
    if phase.endswith("-fixed"):
        props.update({"web-ui.authentication.type": "FIXED", "web-ui.user": "reader"})
    if phase.endswith("-plain"):
        props[PREFIX + "scopes"] = "email"
    if phase.endswith("-off"):
        props[PREFIX + "refresh-tokens"] = "false"
    elif phase.endswith("-discovery"):
        for field in ("oidc.discovery", "auth-url", "token-url", "userinfo-url", "jwks-url"):
            del props[PREFIX + field]
    else:
        props[PREFIX + "end-session-url"] = props[PREFIX + "auth-url"].removesuffix("/authorize") + "/logout"
    (directory / "groups").write_text("operators:monitor,alice\nreaders:reader\n")
    (directory / "access.properties").write_text(
        f"access-control.name=file\nsecurity.config-file={directory}/rules.json\nsecurity.refresh-period=1s\n")
    policy(directory)
    write(directory / "properties.json", props)
    write(directory / "control.json", dict(ui_discovery=phase.endswith("-discovery")))


def wait(checker, message):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if checker():
            return
        time.sleep(0.1)
    raise AssertionError(message)


def fetch(browser, path, method="GET", body=None):
    script = """const done=arguments[0];
    fetch(PATH,OPTIONS).then(async r=>{
      const type=r.headers.get('content-type')||'';
      const data=type.includes('json')?await r.json():null;
      done([r.status,r.redirected,data?.username??null])
    }).catch(()=>done([]))"""
    options = dict(method=method)
    if body is not None:
        options.update(body=body, headers={"Content-Type": "text/plain"})
    return browser.evaluate(script.replace("PATH", json.dumps(path)).replace("OPTIONS", json.dumps(options)), True)


def menu(browser, user, logout=False):
    wait(lambda: browser.evaluate("return !!document.querySelector('.MuiAvatar-root')"), "avatar")
    browser.evaluate("document.querySelector('.MuiAvatar-root').click()")
    wait(lambda: browser.evaluate(
        "return [...document.querySelectorAll('.MuiMenuItem-root')].some("
        "e=>e.offsetHeight>0 && e.innerText.trim()===" + json.dumps(user) + ")"), "viewer name")
    if logout:
        browser.evaluate("const items=document.querySelectorAll('.MuiMenuItem-root');"
                         "items[items.length-1].click()")
    else:
        browser.evaluate("document.querySelector('.MuiBackdrop-root').click()")


class Flow:
    """Observe requests at a fixed upstream. Only status and shape leave the process."""

    def __init__(self, probe, origin, options):
        self.probe, self.origin = probe, origin
        self.options = options
        self.start = len(probe.events())
        self.control = probe.directory / "control.json"
        self.callbacks, self.puts, self.posts, self.redirects = [], [], [], []
        self.conflict = self.override = False
        self.allow_retry = threading.Event()
        self.allow_retry.set()
        self.gate_put = False
        self.resume_reads = threading.Event()
        self.resume_reads.set()
        self.put_payloads = []
        self.update()

    def events(self, action):
        return [e for e in self.probe.events()[self.start:] if e["action"] == action]

    def update(self, **options):
        self.options.update(options)
        write(self.control, self.options)

    def before(self, method, path, headers):
        if path.startswith("/lake/"):
            headers.update({"X-Forwarded-Prefix": "/lake", "X-Forwarded-Proto": "https"})
            path = path.removeprefix("/lake")
        if self.conflict and path.startswith(("/ui/", "/oauth2/callback")):
            headers["X-Forwarded-Proto"] = "http"
        if self.override and path.startswith("/ui/"):
            headers.update(BOB)
        if method == "POST" and path == PATH and any(k.lower() == "authorization" for k in headers):
            check(self.allow_retry.wait(30), "client retry barrier")
        if method == "GET" and path.startswith("/ui/"):
            check(self.resume_reads.wait(30), "page read barrier")
        if method == "PUT" and self.gate_put:
            self.resume_reads.clear()
            self.gate_put = False
            self.update(revoke_access=True)
        return path

    def after(self, method, path, status, headers, data):
        uri = urlsplit(path).path
        cookies = headers.get_all("Set-Cookie", [])
        if uri.endswith("/oauth2/callback"):
            present = [value for value in cookies if value.startswith((SESSION, ID))]
            for value in present:
                check("path=/ui/" in value.lower() and "secure" in value.lower()
                      and "httponly" in value.lower(), "UI cookie scope")
            if self.options["oidc"] and self.probe.nova and not self.conflict:
                check(any(value.startswith(NONCE) and "Max-Age=0" in value
                          and f"Path={uri}" in value for value in cookies), "nonce cleanup")
            self.callbacks.append((status, len(present)))
        if method == "PUT":
            if status == 307:
                check(headers.get("Location") == self.origin + path, "PUT replay target")
            self.puts.append(status)
            if status != 307:
                self.resume_reads.set()
        if method == "POST" and uri == PATH:
            self.posts.append(status)
        if status == 307 and uri.startswith("/ui/"):
            self.redirects.append(uri)

    def login(self, browser, user="etl", prefix="", status=200):
        self.update(user=user, callback=self.origin + prefix + "/oauth2/callback")
        code, headers, _ = request(self.probe.directory, urlsplit(self.origin).port,
                                   "POST", prefix + PATH, b"SELECT current_user")
        check(code == 401, "initial challenge")
        fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', headers["WWW-Authenticate"]))
        for name in ("x_redirect_server", "x_token_server"):
            check(fields[name].startswith(self.origin + prefix + "/oauth2/token/"), "client links")
        browser(fields["x_redirect_server"])
        result = json.loads(request(self.probe.directory, urlsplit(self.origin).port, "GET",
                                    urlsplit(fields["x_token_server"]).path)[2])
        actual, cookies = self.callbacks[-1]
        check(actual == status and (status != 400 or not cookies), "callback outcome")
        return result

    def rotate(self, bearer, succeeds):
        code, headers, _ = self.probe.request("POST", bearer=bearer, sql="SELECT current_user")
        check(code == 401, "expected expired session")
        fields = dict(re.findall(r'([a-z_]+)="([^"]*)"', headers["WWW-Authenticate"]))
        check(set(fields) == {"x_token_server"}, "expected poll-only challenge")
        data = json.loads(self.probe.request("GET", urlsplit(fields["x_token_server"]).path)[2])
        check(set(data) == ({"token"} if succeeds else {"error"}), "client refresh outcome")
        if succeeds:
            check(self.probe.pages("SELECT current_user", data["token"]) == [["etl"]], "client replay")


@contextmanager
def attempt(probe, origin, **changes):
    issuer = read(probe.directory / "endpoints.json")["issuer"]
    if not probe.nova:
        issuer = issuer.replace("127.0.0.1", "auth.test")
    options = dict(issuer=issuer, callback=origin + "/oauth2/callback", landing=origin + LANDING,
                   oidc=True, local=False, user="alice", case="success", lifetime=3600,
                   ui_discovery=probe.phase.endswith("-discovery"))
    options.update(changes)
    probe.calls = []
    probe.flow = flow = Flow(probe, origin, options)

    def observe(method, path, headers, body):
        if method == "PUT":
            flow.put_payloads.append((path, body))

    probe.observe = observe
    record = dict()
    probe.report.setdefault("runs", []).append(record)
    try:
        with chromium(probe.directory, record) as browser:
            yield flow, browser
        check(not probe.leaked and all(c["method"] != "error" for c in probe.calls), "proxy failed")
    finally:
        flow.allow_retry.set()
        flow.resume_reads.set()
        probe.flow = None
        probe.observe = None
        record.update(callbacks=flow.callbacks, puts=flow.puts, posts=flow.posts,
                      grants=len(flow.events("exchange")),
                      refresh=[e["status"] for e in flow.events("refresh")])


def login_page(probe, origin):
    with attempt(probe, origin) as (flow, browser):
        final = browser(origin + "/ui/")
        check(urlsplit(final).path == "/ui/" and len(flow.events("exchange")) == 1, "UI redirect")
        check(flow.callbacks == [(303, 2)] and not flow.posts, "UI callback delivery")
        check(fetch(browser, INFO) == [200, False, "alice"], "mapped user")
        menu(browser, "alice", logout=True)
        wait(lambda: browser.evaluate("return location.pathname") == LANDING, "logout landing")
        if probe.phase.endswith("-off"):
            check(not flow.events("logout"), "unexpected logout endpoint")
        else:
            last = flow.events("logout")[-1]
            check(last["matched"] and last["hint"], "logout hint")
        check(fetch(browser, LIST)[0] == 401, "session persisted")
    if probe.nova:
        with attempt(probe, origin, case="deny") as (flow, browser):
            browser(origin + "/ui/")
            check(not flow.events("exchange") and flow.callbacks == [(200, 0)], "denial")
        with attempt(probe, origin, missing_id=True) as (flow, browser):
            browser(origin + "/ui/")
            check(flow.callbacks == [(400, 0)], "missing ID")


def driver(probe, origin, name, sql, late=False, prefix=""):
    before = count(probe, sql)
    with attempt(probe, origin, user="etl", callback=origin + prefix + "/oauth2/callback",
                 omit_on=3 if late else None) as (flow, browser), \
            handoff(probe.directory) as (directory, fd):
        args = invocation(probe, origin, name, True, "success", sql, JDBC, directory)
        flow.allow_retry.clear()
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            url = live_redirect(proc, fd, True, {})
            check(url.startswith(origin + prefix + "/oauth2/token/initiate/"), "driver redirect")
            browser(url)
            check(flow.callbacks == ([(400, 0)] if late else [(200, 2)]), "driver callback")
            check(len(flow.events("exchange")) == 1, "driver redemption")
            flow.update(omit_on=None)
            flow.allow_retry.set()
            output, _ = proc.communicate(timeout=120)
            check(proc.returncode == 0 and (late or b"JDBC_OK" in output), "driver result")
            check(flow.posts == [401, 200], "driver retry")
            if not late:
                browser(origin + "/ui/")
                menu(browser, "etl")
                check(len(flow.events("exchange")) == 1, "unexpected second authorization")
        finally:
            flow.allow_retry.set()
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            proc.stdout.close()
    check(count(probe, sql) == before + 1, "driver registrations")


def renewal_orders(probe, origin):
    for renewal in ("rotate", "retain"):
        for client_first in (True, False):
            with attempt(probe, origin, lifetime=4, renewal=renewal) as (flow, browser):
                session = flow.login(browser)["token"]
                issued = flow.events("exchange")[-1]
                time.sleep(max(0, issued["expires"] + 1 - time.time()))
                if client_first:
                    flow.rotate(session, True)
                check(len(flow.events("refresh")) == int(client_first), "first refresh actor")
                expected = 401 if client_first and renewal == "rotate" else 200
                result = fetch(browser, LIST)
                check(result[:2] == [expected, expected == 200], "UI renewal result")
                if not client_first:
                    flow.rotate(session, renewal == "retain")
                check([e["status"] for e in flow.events("refresh")] ==
                      [200, 400 if renewal == "rotate" else 200], "refresh order")
                if expected == 401:
                    browser(origin + "/ui/")
                    check(len(flow.events("exchange")) == 2, "expected a new grant")


def checks(probe, origin):
    with attempt(probe, origin) as (flow, browser):
        flow.login(browser, "alice", prefix="/lake")
        flow.override = True
        check(fetch(browser, INFO)[2] == "alice", "proxy headers changed viewer")
        check(fetch(browser, LIST)[0] == 200, "mapped user rejected")
        policy(probe.directory, same_name=True)
        try:
            wait(lambda: fetch(browser, LIST)[0] == 403, "same-name policy")
            for path in (INFO, "/ui/api/stats", "/ui/api/cluster"):
                check(fetch(browser, path)[0] == 200, "query policy applied to monitoring")
        finally:
            policy(probe.directory)
        wait(lambda: fetch(browser, LIST)[0] == 200, "principal restoration")
        flow.update(override_email="alice@other.org")
        check(fetch(browser, INFO)[0] == 401, "mapping")
        flow.update(override_email=None, omit_email=True)
        check(fetch(browser, LIST)[0] == 401 and not flow.events("refresh"), "missing principal")
        flow.update(omit_email=False, override_email="alice@example.com")
        flow.conflict = True
        for path in (LIST, "/ui/logout"):
            check(fetch(browser, path)[0] == 400, "protocol conflict")
        check(not flow.events("refresh") and not flow.events("logout"), "conflicting origin")
        flow.conflict = False
        flow.update(refuse_logout=True)
        browser(origin + "/ui/auth/logout")
        check(flow.events("logout")[-1]["status"] == 400, "provider logout rejection")
        # A fresh navigation to the public landing page does not authenticate.
        browser(origin + LANDING)
        check(fetch(browser, LIST)[0] == 401, "local logout failed")
    with attempt(probe, origin, omit_on=2) as (flow, browser):
        check(set(flow.login(browser, status=400)) == {"error"}, "failed driver issuance")
    for fault in ({"renewal": "revoke"}, {"renewal": "disconnect"}, {"unavailable": True}):
        with attempt(probe, origin, lifetime=2) as (flow, browser):
            flow.login(browser)
            flow.update(**fault)
            time.sleep(max(0, flow.events("exchange")[-1]["expires"] + 1 - time.time()))
            result = fetch(browser, LIST + "/unregistered/killed", "PUT", "no effect")
            check(result[0] == 401 and flow.puts == [401], "failed refresh reached query")


def shard_switch(probe, origin):
    port = probe.port
    with attempt(probe, origin, padding=3400) as (flow, browser):
        flow.login(browser, "alice")
        browser(origin + "/ui/")
        names = browser.cookie_names()
        check(SESSION + "_1" in names and ID + "_1" in names, "long cookie sets")
        try:
            probe.port = int((probe.directory / "plain-port").read_text())
            flow.update(oidc=False, padding=0)
            flow.login(browser, "bob")
            check(fetch(browser, INFO)[2] == "bob", "stale shards")
            browser(origin + "/ui/")
            wait(lambda: not any(n.startswith((ID, SESSION + "_")) for n in browser.cookie_names()),
                 "old fragments remain")
            browser(origin + "/ui/logout")
            check(not flow.events("logout")[-1]["hint"], "old ID reused")
        finally:
            probe.port = port
        flow.update(oidc=True, padding=3400)
        flow.login(browser, "alice")
        browser(origin + "/ui/")
        browser.drop_cookie(ID + "_1")
        browser(origin + "/ui/logout")
        check(not flow.events("logout")[-1]["hint"], "partial ID")
        flow.login(browser, "alice")
        browser(origin + "/ui/")
        browser.drop_cookie(SESSION + "_1")
        check(fetch(browser, LIST)[0] == 401, "partial token")


def query_authority(probe, origin):
    groups = probe.directory / "groups"
    original = groups.read_text()
    with attempt(probe, origin) as (flow, browser):
        status, _, raw = probe.request("POST", bearer=probe.monitor, sql="SELECT sleep(90)")
        check(status == 200, "submit independent query")
        page = json.loads(raw)
        detail = LIST + "/" + page["id"]

        def follow(method):
            cursor = urlsplit(page["nextUri"])
            return probe.request(method, cursor.path + ("?" + cursor.query if cursor.query else ""), probe.monitor)

        try:
            while page["stats"]["state"] in ("QUEUED", "WAITING_FOR_RESOURCES", "PLANNING"):
                page = json.loads(follow("GET")[2])
            check("nextUri" in page, "query ended before observation")
            for user, visible in (("bob", False), ("reader", True), ("alice", True)):
                flow.login(browser, user)
                flow.override = user == "alice"
                listed = browser.evaluate(
                    "const done=arguments[0]; fetch('/ui/api/query').then(r=>r.json()).then(rows=>"
                    "done(rows.some(row=>row.queryId===" + json.dumps(page["id"]) + "))).catch(()=>done(null))",
                    True)
                check(listed == visible, "query visibility")
                check(fetch(browser, detail)[0] == (200 if visible else 403), "query detail")
                if user != "alice":
                    check(fetch(browser, detail + "/killed", "PUT", "denied")[0] == 403, "kill policy")
            groups.write_text("operators:monitor\nreaders:reader\n")
            wait(lambda: fetch(browser, detail)[0] == 403, "group removal")
            groups.write_text(original)
            wait(lambda: fetch(browser, detail)[0] == 200, "group restored")
            browser(origin + "/ui/logout")
            page = json.loads(follow("GET")[2])
            check("nextUri" in page and "error" not in page, "logout terminated SQL")
        finally:
            groups.write_text(original)
            if "nextUri" in page:
                follow("DELETE")


def query_replay(probe, origin, button):
    sql = ("SELECT sleep(90)" if probe.nova else
           "SELECT sum(rand()) FROM UNNEST(sequence(1,10000)) a(i) "
           "CROSS JOIN UNNEST(sequence(1,10000)) b(j) CROSS JOIN UNNEST(sequence(1,10000)) d(k)")
    with attempt(probe, origin, user="alice", lifetime=4 if not button else 3600) as (flow, browser):
        flow.login(browser, "alice")
        status, _, data = probe.request("POST", bearer=probe.monitor, sql=sql)
        check(status == 200, "query submission")
        page = json.loads(data)
        detail = LIST + "/" + page["id"]

        def follow(method):
            cursor = urlsplit(page["nextUri"])
            path = cursor.path + ("?" + cursor.query if cursor.query else "")
            return probe.request(method, path, probe.monitor)

        try:
            while page["stats"]["state"] in ("QUEUED", "WAITING_FOR_RESOURCES", "PLANNING"):
                page = json.loads(follow("GET")[2])
            check("nextUri" in page, "query not live")
            if button:
                browser(origin + "/ui/#/queries/" + page["id"])
                action = "[...document.querySelectorAll('button')].find(b=>b.innerText.trim().toLowerCase()==='cancel query')"
                wait(lambda: browser.evaluate("return !!" + action), "cancel button")
                flow.gate_put = True
                browser.evaluate(action + ".click()")
                wait(lambda: 202 in flow.puts, "UI cancellation")
            else:
                time.sleep(max(0, flow.events("exchange")[-1]["expires"] + 1 - time.time()))
                result = fetch(browser, detail + "/killed?source=browser&mode=a%20b", "PUT", "UI replay")
                check(result[:2] == [202, True], "cancellation outcome")
            check(flow.puts == [307, 202], "expected one replay")
            check(len(flow.put_payloads) == 2 and flow.put_payloads[0] == flow.put_payloads[1]
                  and flow.put_payloads[0][1], "replayed path and body")
            while "nextUri" in page:
                page = json.loads(follow("GET")[2])
            check(page["error"]["errorName"] == "ADMINISTRATIVELY_KILLED", "terminal outcome")
        finally:
            if "nextUri" in page:
                follow("DELETE")


def plaintext(probe):
    port = int((probe.directory / "http-port").read_text())
    for path in (INFO, "/ui/", LIST):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
        try:
            conn.request("GET", path, headers=BOB)
            response = conn.getresponse()
            if path == LIST:
                check(response.status == 401 and response.headers["WWW-Authenticate"] ==
                      "Trino-Form-Login", "plaintext API")
            else:
                check(response.status == 303 and response.headers["Location"].endswith(
                    "/ui/static/disabled.html"), "plaintext page")
        finally:
            conn.close()


def exercise(probe):
    (probe.root / "provider.jsonl").touch(exist_ok=True)
    phase = probe.phase
    with edge(probe) as origin:
        if phase.endswith(("-form", "-fixed", "-disabled")):
            with attempt(probe, origin, lifetime=3) as (flow, browser):
                token = flow.login(browser)["token"]
                check(flow.callbacks == [(200, 0)], "unexpected UI issuance")
                if phase.endswith("-disabled"):
                    time.sleep(max(0, flow.events("exchange")[-1]["expires"] + 1 - time.time()))
                    flow.rotate(token, True)
                check(not flow.events("logout"), "SQL logout side effect")
            return
        plaintext(probe)
        login_page(probe, origin)
        if phase.startswith("ui-oauth-only"):
            status, headers, _ = probe.request("POST", sql="SELECT 42")
            check(status == 401 and all("Bearer" not in h for h in headers.get_all("WWW-Authenticate")),
                  "UI enabled SQL OAuth")
        if phase != "ui-oauth":
            return
        with attempt(probe, origin, lifetime=4) as (flow, browser):
            browser(origin + "/ui/")
            wait(lambda: bool(flow.events("refresh")) and bool(flow.redirects), "homepage renewal")
            check(fetch(browser, INFO)[2] == "alice", "renewed page identity")
        checks(probe, origin)
        query_authority(probe, origin)
        renewal_orders(probe, origin)
        query_replay(probe, origin, False)
        query_replay(probe, origin, True)
        shard_switch(probe, origin)
        table = "lake.candidate.delivery"
        probe.pages("CREATE SCHEMA lake.candidate", probe.monitor)
        probe.pages(f"CREATE TABLE {table} (id bigint)", probe.monitor)
        driver(probe, origin, "cli", f"INSERT INTO {table} VALUES (1)", late=True)
        check(probe.pages(f"SELECT id FROM {table}", probe.monitor) == [[1]], "duplicate insert")
        driver(probe, origin, "jdbc", "SELECT current_user")
    probe.port = stock(probe)
    probe.nova = False
    probe.report = probe.report.setdefault("reference", {})
    with edge(probe) as origin:
        login_page(probe, origin)
        renewal_orders(probe, origin)
        query_replay(probe, origin, False)
