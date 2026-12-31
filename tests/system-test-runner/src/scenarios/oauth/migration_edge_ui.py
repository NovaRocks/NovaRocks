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

"""Exercise two OAuth callback paths and the original UI via one Gateway 23 backend."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import sys
import time
import traceback
from urllib.parse import urlsplit

import browser
from clients import METHODS, Probe, check, cleanup
from gateway_cutover import prepare
from gateway_edge import fields
from idp import read, write
from migration_gateway import Stable
import web_ui_jwt as jwt
import web_ui_oauth2 as ui


def configure(private, phase):
    # Use the same monitored JDBC deployment as the dual-active test. The
    # presence of PASSWORD would otherwise select the form instead of OAuth2.
    prepare(private, "gateway-blue")
    if phase.endswith("-jwt"):
        jwt.configure(private, "ui-jwt")
        mode = "JWT"
    else:
        ui.configure(private, phase)
        mode = "OAUTH2"
    props = read(private / "properties.json")
    props[METHODS] = mode + ",PASSWORD"
    props["web-ui.authentication.type"] = mode
    write(private / "properties.json", props)
    rules = read(private / "rules.json")
    rules["principals"].append(dict(principal="gateway_monitor", user="gateway_monitor", allow=True))
    rules["queries"].insert(0, dict(user="gateway_monitor", allow=["execute", "view"]))
    write(private / "rules.json", rules)


def visit(gateway):
    probe, origin = gateway.probe, gateway.origin
    with ui.attempt(probe, origin) as (flow, navigate):
        mark = len(gateway.routes)
        check(navigate(origin + "/").split("#")[0] == origin + "/ui/", "root landing")
        check(flow.callbacks == [(303, 2)] and len(flow.events("exchange")) == 1, "UI callback")
        check(ui.fetch(navigate, ui.INFO) == [200, False, "alice"], "viewer")
        ui.menu(navigate, "alice", logout=True)
        ui.wait(lambda: navigate.evaluate("return location.pathname") == ui.LANDING, "logout page")
        events = flow.events("logout")
        if probe.phase.endswith("-off"):
            check(not events, "logout without an endpoint")
        else:
            check(len(events) == 1 and events[0]["matched"] and events[0]["hint"], "provider logout")
        check(ui.fetch(navigate, ui.LIST)[0] == 401, "session survived logout")
        legs = gateway.routes[mark:]
        check(legs[0]["leg"] == "root" and not any(call["prefix"] for call in legs),
              "prefix leaked into UI navigation")
        check(any(call["leg"] == "logout" and call["status"] == 303 for call in legs),
              "missing logout redirect")
        check(not any(call["leg"] in ("poll", "statement", "initiate") for call in legs),
              "client exchange during UI login")
        navigate(origin + "/ui/")
        check(len(flow.events("exchange")) == 2, "no new grant after logout")


def delivery(gateway):
    probe, origin = gateway.probe, gateway.origin
    table = "lake.migration.delivery"
    probe.pages("CREATE SCHEMA lake.migration", probe.monitor)
    probe.pages(f"CREATE TABLE {table} (id bigint)", probe.monitor)
    gateway.prefix = "/lake"
    try:
        for name, sql, late in (("jdbc", "SELECT current_user", False),
                                ("cli", f"INSERT INTO {table} VALUES (103)", True)):
            mark = len(gateway.routes)
            ui.driver(probe, origin, name, sql, late=late, prefix=gateway.prefix)
            calls = gateway.routes[mark:]
            handshakes = [c for c in calls if c["leg"] in ("initiate", "callback", "poll")]
            check(all(c["prefix"] for c in handshakes), "wrong callback registration")
            check([c["status"] for c in handshakes if c["leg"] == "callback"] ==
                  [400 if late else 200], "client callback status")
            check(sum(c.get("delivery") == "token" for c in handshakes) == 1, "client delivery")
            if not late:
                check(any(c["leg"] == "ui" and c["session"] and not c["prefix"]
                          for c in calls), "browser did not use its UI cookies")
    finally:
        gateway.prefix = ""
    check(probe.pages(f"SELECT id FROM {table}", probe.monitor) == [[103]], "partial callback write")


def poll_after_expiry(probe, token, sql):
    status, headers, _ = probe.request("POST", bearer=token, sql=sql)
    check(status == 401, "expired client session")
    hint = fields(headers)
    check(set(hint) == {"x_token_server"}, "poll-only challenge")
    path = urlsplit(hint["x_token_server"]).path
    try:
        code, _, raw = probe.request("GET", path)
        check(code == 200, "renewal poll")
        data = json.loads(raw)
        check(set(data) in ({"token"}, {"error"}), "renewal delivery")
        if "error" in data:
            return False
        check(probe.pages(sql, data["token"]) == [["etl"]], "renewed SQL identity")
        return True
    finally:
        check(probe.request("DELETE", path)[0] == 200, "poll cleanup")


def renewal(gateway, order, policy):
    probe, origin = gateway.probe, gateway.origin
    sql = "SELECT current_user AS client_" + secrets.token_hex(6)
    check(browser.count(probe, sql) == 0, "initial history")
    with ui.attempt(probe, origin, lifetime=4, renewal=policy) as (flow, navigate):
        token = flow.login(navigate, prefix="/lake")["token"]
        check(flow.callbacks == [(200, 2)], "browser left the client result page")
        flow.update(callback=origin + "/oauth2/callback")
        expires = flow.events("exchange")[-1]["expires"]
        time.sleep(max(0, expires + 1 - time.time()))
        check(not flow.events("refresh"), "unexpected background refresh")
        gateway.prefix = "/lake"
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                if order != "ui":
                    client = pool.submit(poll_after_expiry, probe, token, sql)
                if order == "client":
                    check(client.result() and len(flow.events("refresh")) == 1, "client first")
                result = ui.fetch(navigate, ui.LIST)
                if order == "ui":
                    check(len(flow.events("refresh")) == 1, "UI first")
                    client = pool.submit(poll_after_expiry, probe, token, sql)
                accepted = client.result()
        finally:
            gateway.prefix = ""
        check(result[:2] in ([200, True], [401, False]), "browser renewal")
        renewed = result[0] == 200
        events = [e["status"] for e in flow.events("refresh")]
        if policy == "rotate":
            check(sorted(events) == [200, 400] and accepted != renewed, "single-use renewal")
            if order != "concurrent":
                check(accepted == (order == "client"), "unexpected winner")
        else:
            check(events == [200, 200] and accepted and renewed, "reusable grant")
        if not renewed:
            mark = len(gateway.routes)
            navigate(origin + "/ui/")
            check(len(flow.events("exchange")) == 2 and
                  any(c["leg"] == "ui" and c["status"] == 303 for c in gateway.routes[mark:]),
                  "missing browser reauthorization")
        gateway.record(order=order, policy=policy, client=accepted, ui=renewed, refresh=events)
    check(browser.count(probe, sql) == int(accepted), "renewal SQL registration")


class Query:
    def __init__(self, probe, bearer, user):
        self.probe = probe
        self.bearer = bearer
        status, _, data = probe.request("POST", bearer=bearer, sql="SELECT sleep(90)",
                                        headers={"X-Trino-User": user})
        check(status == 200, "query submission")
        self.page = json.loads(data)
        self.identifier = self.page["id"]
        self.detail = ui.LIST + "/" + self.identifier

    def follow(self, method):
        link = urlsplit(self.page["nextUri"])
        check(link.netloc == f"auth.test:{self.probe.port}", "cursor left the public endpoint")
        path = link.path + ("?" + link.query if link.query else "")
        status, _, data = self.probe.request(method, path, self.bearer)
        if method == "GET":
            check(status == 200, "query page")
            self.page = json.loads(data)
            check(self.page["id"] == self.identifier, "query changed under the cursor")
        else:
            check(status == 204, "query cleanup")

    def assert_live(self):
        status, _, value = self.probe.request("GET", "/v1/query/" + self.identifier, self.bearer)
        check(status == 200 and json.loads(value)["state"] == "RUNNING", "query no longer running")


@contextmanager
def running(probe, bearer, user):
    query = Query(probe, bearer, user)
    try:
        while query.page["stats"]["state"] in ("QUEUED", "PLANNING", "STARTING", "WAITING_FOR_RESOURCES"):
            query.follow("GET")
        check("nextUri" in query.page, "query finished too early")
        query.assert_live()
        yield query
    finally:
        if "nextUri" in query.page:
            query.follow("DELETE")


def replay(gateway, flow, navigate, action):
    probe = gateway.probe
    button, denied = action == "button", action == "refuse"
    flow.update(lifetime=10 if button else 3, renewal="revoke" if denied else "rotate")
    flow.login(navigate, "alice", "/lake")
    expires = flow.events("exchange")[-1]["expires"]
    initial = len(flow.events("refresh"))
    sent = []
    with running(probe, probe.monitor, "monitor") as query:
        path = query.detail + "/killed"
        if button:
            navigate(gateway.origin + "/ui/#/queries/" + query.identifier)
            element = ("[...document.querySelectorAll('button')].find(b=>"
                       "!b.disabled && b.innerText.trim().toLowerCase()==='cancel query')")
            ui.wait(lambda: navigate.evaluate("return !!" + element), "missing cancel button")
            check(time.time() < expires, "action not ready before expiry")
        else:
            path += "?source=browser&mode=a%20b"

        def hold_replay(target, body, session):
            check(target == path and body and session, "incomplete PUT")
            events = flow.events("refresh")[initial:]
            if not sent:
                check(not events and time.time() >= expires, "first renewal was not a PUT")
            else:
                check(len(sent) == 1 and sent[0][0] == body and sent[0][1] != session,
                      "replay changed the body or reused the old cookie")
                check([e["status"] for e in events] == [200], "unexpected rotation")
                # This callback is inside the HTTPS handler, before forwarding
                # the second PUT. A separate authenticated connection checks
                # the original query through the same Gateway.
                query.assert_live()
                gateway.record(action=action, live_before_replay=True, new_session=True)
            sent.append((body, session))

        gateway.before_put = hold_replay
        flow.resume_reads.clear()
        mark = len(flow.puts)
        try:
            time.sleep(max(0, expires + 1 - time.time()))
            if button:
                navigate.evaluate(element + ".click()")
                ui.wait(lambda: 202 in flow.puts[mark:], "no accepted browser action")
            else:
                result = ui.fetch(navigate, path, "PUT", "Canceled via browser")
                check(result[:2] == ([401, False] if denied else [202, True]), "PUT response")
            check(flow.puts[mark:] == ([401] if denied else [307, 202]), "PUT attempts")
            check(len(sent) == (1 if denied else 2), "unexpected replay count")
            if denied:
                query.assert_live()
                check([e["status"] for e in flow.events("refresh")[initial:]] == [400],
                      "missing renewal denial")
                gateway.record(action=action, live_after_denial=True)
                return
            while "nextUri" in query.page:
                query.follow("GET")
            check(query.page["error"]["errorName"] == "ADMINISTRATIVELY_KILLED",
                  "unexpected terminal query outcome")
        finally:
            flow.resume_reads.set()
            gateway.before_put = None


def jwt_viewers(gateway):
    probe, origin = gateway.probe, gateway.origin
    alice = jwt.token(probe.directory, "first", "alice")
    bob = jwt.token(probe.directory, "first", "bob")
    probe.flow = current = jwt.Identity(alice)
    try:
        with running(probe, alice, "alice") as query, browser.chromium(probe.directory, probe.report) as navigate:
            navigate(origin + "/")
            ui.menu(navigate, "alice")
            check(ui.fetch(navigate, query.detail)[0] == 200, "query owner")
            current.value = bob
            check(ui.fetch(navigate, ui.INFO)[2] == "bob" and ui.fetch(navigate, query.detail)[0] == 403,
                  "query authority did not follow the new bearer")
            ui.menu(navigate, "alice")
            navigate(origin + "/ui/")
            ui.menu(navigate, "bob")
            probe.report["menu"] = ["alice", "alice", "bob"]
            current.value = alice
            rules_file = probe.directory / "rules.json"
            groups = probe.directory / "groups"
            original = read(rules_file)
            before = groups.read_text()

            def restricted(status):
                ui.wait(lambda: ui.fetch(navigate, ui.LIST)[0] == status, "access policy refresh")
                for path in (ui.INFO, "/ui/api/cluster", "/ui/api/stats"):
                    check(ui.fetch(navigate, path)[0] == 200, "monitoring depended on query policy")

            try:
                same_name = [p for p in original["principals"] if p["principal"] != "alice@example[.]com"]
                write(rules_file, dict(original, principals=same_name))
                restricted(403)
                write(rules_file, original)
                ui.wait(lambda: ui.fetch(navigate, query.detail)[0] == 200, "principal restoration")
                groups.unlink()
                restricted(503)
            finally:
                write(rules_file, original)
                groups.write_text(before)
            ui.wait(lambda: ui.fetch(navigate, query.detail)[0] == 200, "group restoration")
            current.value = None
            check(ui.fetch(navigate, ui.INFO)[0] == 401, "withdrawn bearer")
            current.value = jwt.token(probe.directory, "first", "alice", exp=int(time.time()) - 120)
            check(ui.fetch(navigate, ui.LIST)[0] == 401, "expired bearer")
    finally:
        probe.flow = None


def run(private, root, phase, port, report):
    (root / "provider.jsonl").touch(exist_ok=True)
    probe = Probe(private, root, phase, port, report)
    probe.run_args = ["run", "--pull=never", "--network", "host", "--label",
                      (private / "label").read_text(), "--add-host", "auth.test:127.0.0.1"]
    gateway = Stable(probe, port)
    with gateway.running(True):
        if phase.endswith("-jwt"):
            jwt_viewers(gateway)
            return
        visit(gateway)
        if phase.endswith("-off"):
            return
        delivery(gateway)
        for policy in ("rotate", "retain"):
            for order in ("client", "ui", "concurrent"):
                renewal(gateway, order, policy)
        with ui.attempt(probe, gateway.origin) as (flow, navigate):
            for action in ("button", "query-string", "refuse"):
                replay(gateway, flow, navigate, action)


def main(private, root, action, phase, port):
    os.umask(0o077)
    report = dict(phase=phase, action=action, passed=False)
    try:
        if action == "configure":
            configure(private, phase)
        else:
            check(action == "probe", "unknown migration action")
            try:
                run(private, root, phase, int(port), report)
            finally:
                cleanup(private)
        report["passed"] = True
    except Exception as error:
        report["failure"] = type(error).__name__
        report["lines"] = [frame.lineno for frame in traceback.extract_tb(error.__traceback__)
                           if Path(frame.filename).parent == Path(__file__).parent]
        raise SystemExit(1) from None
    finally:
        write(root / f"oauth-{phase}.json", report)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:])
