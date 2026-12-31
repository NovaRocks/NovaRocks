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

"""Exercise the actual 484 UI through a fixed, loopback-only identity proxy."""
import http.client
import json
import os
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

from browser import chromium
from clients import check, cleanup, edge, request, stock
from idp import read, token, write


INFO = "/ui/auth/info"
LIST = "/ui/api/query"
SQL = "/v1/statement"
BOB = {"X-Trino-User": "bob", "X-Trino-Original-User": "bob"}
FORM = {"Content-Type": "application/json"}
LOGIN = b'{"username":"alice"}'
AUTH = "http-server.authentication."
GROUPS = "operators:alice\nreaders:reader\nobservers:monitor\n"


def policy(directory, same_name=False):
    principals = [dict(principal="monitor|alice", user="monitor|alice", allow=True)]
    for user in ("alice", "bob", "monitor", "reader"):
        if same_name and user == "alice":
            continue
        principals.append(dict(principal=user + "@example[.]com",
                               user="alice|bob" if user == "alice" else user, allow=True))
    write(directory / "rules.json", dict(
        principals=principals,
        impersonation=[dict(original_user="alice", new_user="bob", allow=True)],
        system_information=[dict(user="monitor|alice", allow=["read"])],
        queries=[dict(group="operators", allow=["execute", "view", "kill"]),
                 dict(group="readers", allow=["execute", "view"]),
                 dict(allow=["execute"])]))


def configure(directory, phase):
    issuer = read(directory / "endpoints.json")["issuer"]
    methods = {"ui-jwt-only": "PASSWORD", "ui-jwt-first": "JWT,PASSWORD",
               "ui-jwt-password-first": "PASSWORD,JWT", "ui-jwt-form": "JWT,PASSWORD"}
    properties = {
        AUTH + "type": methods.get(phase, "JWT"),
        AUTH + "jwt.key-file": issuer + "/jwks",
        AUTH + "jwt.principal-field": "email",
        AUTH + "jwt.required-issuer": issuer,
        AUTH + "jwt.required-audience": "analytics",
        AUTH + "jwt.user-mapping.pattern": "^([^@]+)@example[.]com$",
        "http-server.process-forwarded": "ACCEPT",
        "web-ui.enabled": "false" if phase == "ui-jwt-disabled" else "true",
    }
    explicit = {"ui-jwt-only": "JWT", "ui-jwt-form": "FORM", "ui-jwt-fixed": "FIXED"}
    if phase in explicit:
        properties["web-ui.authentication.type"] = explicit[phase]
    if phase == "ui-jwt-fixed":
        properties["web-ui.user"] = "reader"
    (directory / "groups").write_text(GROUPS)
    (directory / "access.properties").write_text(
        f"access-control.name=file\nsecurity.config-file={directory}/rules.json\nsecurity.refresh-period=1s\n")
    policy(directory)
    write(directory / "properties.json", properties)
    write(directory / "control.json", {"key": "first"})


def wait(condition, label, seconds=15):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(0.2 if seconds < 60 else 2)
    raise AssertionError(label)


def send(probe, path, identity=None, method="GET", body=b"", headers=None):
    fields = dict(headers or {})
    if identity:
        fields["Authorization"] = "Bearer " + identity
    if getattr(probe, "plain", False):
        connection = http.client.HTTPConnection("127.0.0.1", probe.port, timeout=20)
        try:
            connection.request(method, path, body, fields)
            reply = connection.getresponse()
            return reply.status, reply.headers, reply.read()
        finally:
            connection.close()
    return request(probe.directory, probe.port, method, path, body, fields)


def expect(probe, path, identity, expected=200, **kwargs):
    code, headers, body = send(probe, path, identity, **kwargs)
    check(code == expected, f"{path.split('?')[0]} status {code} expected {expected}")
    return headers, body


def info(probe, identity, headers=None):
    return json.loads(expect(probe, INFO, identity, headers=headers)[1])


def login(probe, identity, status, headers=None):
    fields, _ = expect(probe, "/ui/auth/login", identity, status, method="POST", body=LOGIN,
                       headers={**FORM, **(headers or {})})
    check(("Set-Cookie" in fields) == (status == 204), "login cookie")
    if status == 401:
        check(fields.get_all("WWW-Authenticate") == ['Bearer realm="Trino", token_type="JWT"'],
              "JWT challenge")
    return fields


class Identity:
    def __init__(self, value):
        self.value = value
        self.logged_out = False

    def before(self, method, path, headers):
        if self.value:
            headers["Authorization"] = "Bearer " + self.value
        return path

    def after(self, method, path, status, headers, data):
        if path == "/ui/auth/logout" and status == 204:
            self.logged_out = True


def browser(probe, alice, bob, report, detail=None):
    probe.flow = flow = Identity(alice)
    with edge(probe) as origin, chromium(probe.directory, report) as navigate:
        def menu(name):
            wait(lambda: navigate.evaluate("return !!document.querySelector('.MuiAvatar-root')"),
                 "user menu unavailable")
            navigate.evaluate("document.querySelector('.MuiAvatar-root').click()")
            wait(lambda: navigate.evaluate(
                "return [...document.querySelectorAll('.MuiMenuItem-root')].some("
                "e=>e.offsetHeight>0 && e.innerText.trim()===" + json.dumps(name) + ")"),
                "visible user mismatch")

        def fetch(path):
            return navigate.evaluate(
                "const done=arguments[0];fetch(" + json.dumps(path) + ").then(async r=>"
                "done([r.status,r.ok?(await r.json()).username:null])).catch(()=>done([]))", True)

        navigate(origin + "/ui/")
        if not probe.nova:
            wait(lambda: navigate.evaluate("return !!document.querySelector('input')"),
                 "stock form missing")
            report["stock_page"] = "login"
            return
        menu("alice")
        flow.value = bob
        check(fetch(INFO) == [200, "bob"] and fetch(detail)[0] == 403, "request did not switch")
        check(navigate.evaluate("return [...document.querySelectorAll('.MuiMenuItem-root')]"
                                ".some(e=>e.offsetHeight>0 && e.innerText.trim()==='alice')"),
              "old page identity")
        navigate(origin + "/ui/")
        menu("bob")
        navigate.evaluate("const items=document.querySelectorAll('.MuiMenuItem-root');"
                          "items[items.length-1].click()")
        wait(lambda: flow.logged_out, "logout did not finish")
        check(fetch(INFO) == [200, "bob"], "retained JWT after logout")
        flow.value = None
        check(fetch(INFO)[0] == 401, "missing credential")
        flow.value = token(probe.directory, "first", "alice", exp=int(time.time()) - 120)
        check(fetch(LIST)[0] == 401, "expired credential")
        report["menu"] = ["alice", "alice", "bob"]


def visible(probe, identity, query, headers=None):
    rows = json.loads(expect(probe, LIST, identity, headers=headers)[1])
    return any(row["queryId"] == query for row in rows)


def changes(probe, alice, detail):
    directory = probe.directory

    def unavailable(status):
        wait(lambda: send(probe, LIST, alice)[0] == status, "query policy transition")
        expect(probe, detail, alice, status)
        for path in (INFO, "/ui/api/cluster", "/ui/api/stats"):
            expect(probe, path, alice)

    groups = directory / "groups"
    try:
        policy(directory, same_name=True)
        unavailable(403)
        policy(directory)
        wait(lambda: send(probe, detail, alice)[0] == 200, "principal recovery")
        groups.write_text("operators:reader\nobservers:monitor\n")
        wait(lambda: send(probe, detail, alice)[0] == 403, "group removal")
        groups.unlink()
        unavailable(503)
    finally:
        groups.write_text(GROUPS)
        policy(directory)
    wait(lambda: send(probe, detail, alice)[0] == 200, "group recovery")


def cursor(page):
    uri = urlsplit(page["nextUri"])
    return uri.path + ("?" + uri.query if uri.query else "")


def query_checks(probe, alice, bob, report):
    sql = ("SELECT sleep(90)" if probe.nova else
           "SELECT sum(rand()) FROM UNNEST(sequence(1,10000)) a(i) "
           "CROSS JOIN UNNEST(sequence(1,10000)) b(j) CROSS JOIN UNNEST(sequence(1,10000)) d(k)")
    page = json.loads(expect(probe, SQL, alice, method="POST", body=sql,
                             headers={"X-Trino-User": "alice"})[1])
    query = page["id"]
    detail = LIST + "/" + query
    stop = detail + "/killed"
    kill = dict(method="PUT", body=b"Canceled via web UI", headers={"Content-Type": "text/plain"})
    try:
        while page["stats"]["state"] in ("QUEUED", "PLANNING", "WAITING_FOR_RESOURCES"):
            page = json.loads(expect(probe, cursor(page), alice)[1])
        check("nextUri" in page, "no live query")
        check(visible(probe, alice, query) and not visible(probe, bob, query), "query list")
        check(visible(probe, alice, query, BOB) == probe.nova, "user header override")
        expect(probe, detail, alice, 200 if probe.nova else 403, headers=BOB)
        expect(probe, detail, bob, 403)
        expect(probe, stop, bob, 403, **kill)
        reader = token(probe.directory, "first", "reader")
        expect(probe, detail, reader)
        expect(probe, stop, reader, 403, **kill)
        if probe.nova:
            changes(probe, alice, detail)
            browser(probe, alice, bob, report, detail)
            kill["headers"].update(BOB)
        expect(probe, stop, alice, 202, **kill)
        while "nextUri" in page:
            page = json.loads(expect(probe, cursor(page), alice)[1])
        check(page["error"]["errorName"] == "ADMINISTRATIVELY_KILLED", "original query outcome")
        expect(probe, stop, alice, 409, **kill)
        report["original"] = "killed"
    finally:
        if "nextUri" in page:
            send(probe, cursor(page), alice, "DELETE")


def rotation(probe, alice, report):
    second = token(probe.directory, "second", "alice")

    def both(identity, valid):
        status = 200 if valid else 401
        expect(probe, INFO, identity, status)
        page = expect(probe, SQL, identity, status, method="POST", body=b"SELECT 42",
                      headers={"X-Trino-User": "alice"})[1]
        if valid:
            page = json.loads(page)
            while "nextUri" in page:
                page = json.loads(expect(probe, cursor(page), identity)[1])
            check("error" not in page and page["stats"]["state"] == "FINISHED", "SQL JWT")

    both(alice, True)
    both(second, False)
    report["keys"] = "initial"
    if os.environ.get("NOVA_AUTH_G5_JWKS_SEQUENCE", "initial") == "initial":
        return
    control = probe.directory / "control.json"
    write(control, {"jwks_unavailable": True})
    events = probe.root / "provider.jsonl"

    def failed():
        return any(event["action"] == "jwks" and event["status"] == 503
                   for event in map(json.loads, events.read_text().splitlines()))

    wait(failed, "no observed key refresh failure", 1200)
    both(alice, True)
    both(second, False)
    write(control, {"key": "second"})
    wait(lambda: send(probe, INFO, second)[0] == 200, "no observed key replacement", 1200)
    both(second, True)
    both(alice, False)
    report["keys"] = "loss-and-removal"


def verify(directory, root, phase, port, report):
    probe = SimpleNamespace(directory=directory, root=root, port=port, phase=phase,
                            flow=None, observe=None, calls=[], nova=True, leaked=False)
    alice = token(directory, "first", "alice")
    bob = token(directory, "first", "bob")
    plain = SimpleNamespace(plain=True, port=int((directory / "http-port").read_text()))
    if phase == "ui-jwt-disabled":
        expect(probe, INFO, alice, 404)
        return
    if phase == "ui-jwt-only":
        check(info(probe, alice)["username"] == "alice", "UI-only JWT")
        fields, _ = expect(probe, SQL, alice, 401, method="POST", body=b"SELECT 1",
                           headers={"X-Trino-User": "alice"})
        check(all("Bearer" not in value for value in fields.get_all("WWW-Authenticate")),
              "SQL gained bearer login")
        login(plain, alice, 204)
        return
    if phase == "ui-jwt-fixed":
        check(info(probe, alice)["username"] == "reader", "fixed override")
        return
    if phase != "ui-jwt":
        auth = info(probe, alice)
        check(auth["passwordAllowed"] and not auth["authenticated"], "password precedence")
        return

    expect(probe, "/", None, 303)
    expect(probe, LIST, None, 401, headers=BOB)
    check(info(probe, alice, BOB)["username"] == "alice", "UI used SQL identity")
    for invalid in (None, "invalid", token(directory, "first", "alice", aud="elsewhere")):
        login(probe, invalid, 401)
    login(probe, alice, 403)
    login(plain, alice, 403)
    location = expect(plain, "/ui/", alice, 303)[0]["Location"]
    check(location.endswith("/ui/static/disabled.html"), "disabled plaintext login")
    check(expect(plain, LIST, alice, 401)[0]["WWW-Authenticate"]
          == "Trino-Form-Login", "plain challenge")
    report["candidate"] = {}
    query_checks(probe, alice, bob, report["candidate"])
    check(not probe.leaked, "unexpected proxy credentials")

    image = read(directory / "reference.json")["trino_image"]
    check(image["version"] == "484" and image["image_id"].startswith("sha256:"), "bound image")
    lake = read(directory / "lake.json")
    reference = SimpleNamespace(directory=directory, phase=phase, nova=False, calls=[],
                                flow=None, observe=None, lake=lake, image=image["image_id"],
                                run_args=["run", "--pull=never", "--network", lake["network"],
                                          "--label", (directory / "label").read_text()])
    try:
        reference.port = stock(reference)
        report["stock"] = {}
        check(not info(reference, alice)["authenticated"], "stock no form cookie")
        browser(reference, alice, bob, report["stock"])
        fields = login(reference, alice, 204)
        cookie = "; ".join(v.split(";", 1)[0] for v in fields.get_all("Set-Cookie"))
        check(info(reference, bob, {"Cookie": cookie})["username"] == "alice", "stock form identity")
        report["stock"]["plain_entry"] = send(reference, "/ui/", alice, headers={"X-Forwarded-Proto": "http"})[0]
        query_checks(reference, alice, bob, report["stock"])
    finally:
        cleanup(directory)
    rotation(probe, alice, report)
