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

"""Real Gateway 23, two independent FEs and one controlled provider."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import traceback
from urllib.parse import urlsplit

import browser
from clients import JDBC, METHODS, PATH, PREFIX, Probe, check, cleanup, configure, stock
from gateway_edge import Cutover, Gateway, fields, tls_edge
from https_client import Client, SQL, seed
from idp import read, write


def prepare(private, phase):
    mode = {"gateway-renew": "refresh-root", "gateway-plain": "browser-plain"}
    configure(private, mode.get(phase, "browser-prefix"))
    properties = read(private / "properties.json")
    properties["http-server.process-forwarded"] = "ACCEPT"
    properties[METHODS] = "OAUTH2,PASSWORD"
    write(private / "properties.json", properties)
    if phase != "gateway-blue":
        return
    with (private / "passwords").open("w") as output:
        for name in ("alice", "gateway_monitor"):
            password, salt = secrets.token_hex(24), secrets.token_bytes(16)
            (private / f"{name}.password").write_text(password)
            digest = hashlib.pbkdf2_hmac("sha1", password.encode(), salt, 10000)
            print(f"{name}:10000:{salt.hex()}:{digest.hex()}", file=output)
    rules = read(private / "rules.json")
    rules["queries"] = [dict(user="gateway_monitor", allow=["execute", "view"]),
                        dict(user="alice|etl|monitor", allow=["execute", "view"])]
    write(private / "system.json", rules)
    (private / "access.properties").write_text(
        f"access-control.name=file\nsecurity.config-file={private}/system.json\nsecurity.refresh-period=1s\n")


def reference(probe):
    # The reference server runs in the bound lake network, before switching the
    # clients to loopback for the FE's advertised token endpoint.
    original = read(probe.directory / "properties.json")
    write(probe.directory / "properties.json", {**original, METHODS: "OAUTH2"})
    try:
        report = probe.report["reference"] = {}
        other = Probe(probe.directory, probe.root, "browser-root", 0, report)
        other.authorize = probe.authorize
        other.port = stock(other)
        other.nova = False
        browser.reference_prefix(other, f"https://auth.test:{other.port}")
        other.write_once()
    finally:
        write(probe.directory / "properties.json", original)
        cleanup(probe.directory)


def history(gateway, sql):
    escaped = sql.replace("'", "''")
    query = ("SELECT count(*) FROM system.runtime.queries WHERE query = '"
             + escaped + "' AND \"user\" = 'etl'")
    return [int(gateway.client(stage, "gateway_monitor").sql(query)[0][0])
            for stage in ("primary", "green")]


def effects(gateway):
    return [gateway.client(stage).sql("SELECT id FROM lake.demo.cutover ORDER BY id")
            for stage in ("primary", "green")]


def official(gateway, navigate, driver, case, prefix="", switch=False):
    probe = gateway.probe
    gateway.prefix = prefix
    probe.phase = "browser-prefix" if prefix else "browser-root"
    if case == "plain":
        probe.phase = "browser-plain"
    validate = case == "validate-without-user"
    sql = ("INSERT INTO lake.demo.cutover VALUES (103)" if case == "insert" else
           "SELECT current_user AS routed_" + secrets.token_hex(5))
    jdbc = JDBC.replace("SELECT current_user", sql)
    if switch:
        gateway.select("blue")

        def cutover(method, headers):
            check(method == ("HEAD" if validate else "POST"), "unexpected retry method")
            if validate:
                check("X-Trino-User" not in headers and "X-Trino-Original-User" not in headers,
                      "no-user JDBC validation")
            check(history(gateway, sql) == [0, 0], "accepted before first retry")
            if case == "insert":
                check(effects(gateway) == [[], []], "early table effect")
            gateway.select("green")
        gateway.before_retry = cutover
    with browser.attempt(probe, gateway.origin, case, driver, True) as flow, \
            browser.handoff(probe.directory) as (name, fd):
        args = browser.invocation(probe, gateway.origin, driver, True, case, sql, jdbc, name)
        with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as proc:
            try:
                url = browser.live_redirect(proc, fd, True, flow.evidence)
                check(url == flow.redirect, "different redirect")
                if case == "poll-first":
                    check(flow.ready.wait(30), "no nextUri before navigation")
                target = navigate(url)
                check(target.split("?")[0] == flow.callback and flow.completed.is_set(),
                      "browser missed callback")
                output, _ = proc.communicate(timeout=150)
            finally:
                if proc.poll() is None:
                    proc.kill()
        failed = case == "deny"
        check((proc.returncode != 0) == failed and flow.evidence["callback"] == 200, "client outcome")
        check(flow.evidence["poll"][-1] == ("error" if failed else "token"), "delivery")
        check(flow.evidence.get("delete", False) != failed, "driver cleanup")
        if not failed and case != "insert":
            check((b'"etl"' if driver == "cli" else b"JDBC_OK") in output.splitlines(), "identity")
        steps = [call for call in probe.calls if call["leg"] == "statement"]
        expected = [("HEAD" if validate else "POST", 401, False)]
        if validate:
            expected.append(("HEAD", 200, True))
        if not failed:
            expected.append(("POST", 200, True))
        check([(c["method"], c["status"], c["bearer"]) for c in steps] == expected,
              "driver retry sequence")
        if switch:
            check(gateway.before_retry is None and steps[0]["targets"] == ["blue"]
                  and all(s["targets"] == ["green"] for s in steps[1:]), "wrong cutover")
        registered = history(gateway, sql)
        check(sum(registered) == int(not failed) and
              (failed or registered[int(steps[-1]["targets"] == ["green"])] == 1), "registration")
        flow.evidence.update(exit=proc.returncode, registered=registered, callback_prefix=prefix)
        if case == "insert":
            rows = effects(gateway)
            check(rows == [[], [[103]]], "write was lost, misplaced or repeated")
            flow.evidence["rows"] = rows


def login(gateway, navigate, lifetime, renewal="rotate"):
    probe = gateway.probe
    probe.phase = "browser-root"
    gateway.prefix = ""
    control = probe.directory / "control.json"
    write(control, dict(lifetime=lifetime, renewal=renewal, case="normal", local=False, oidc=True,
                        issuer=read(probe.directory / "endpoints.json")["issuer"]))
    with browser.attempt(probe, gateway.origin, "normal", "http", False) as flow:
        status, _, _ = probe.request("POST", sql="SELECT current_user")
        check(status == 401, "missing login challenge")
        check(navigate(flow.redirect).split("?")[0] == flow.callback, "browser did not return")
        path = urlsplit(flow.poll).path
        status, _, body = probe.request("GET", path)
        check(status == 200 and flow.completed.is_set(), "expected login result")
        check(probe.request("DELETE", path)[0] == 200, "login cleanup")
        expires = [e["expires"] for e in probe.events() if e["action"] == "exchange"][-1]
        return json.loads(body)["token"], expires


def renew(gateway, navigate):
    probe = gateway.probe
    for action in ("rotate", "revoke"):
        gateway.select("blue")
        session, expires = login(gateway, navigate, 3, action)
        time.sleep(max(0, expires + 1 - time.time()))
        status, response, _ = probe.request("POST", bearer=session, sql="SELECT current_user")
        hint = fields(response)
        check(status == 401 and set(hint) == {"x_token_server"}, "refresh challenge")
        gateway.active("green", True)
        uri = hint["x_token_server"]
        check(uri.startswith(gateway.origin + "/oauth2/token/"), "poll origin")
        path = urlsplit(uri).path
        status, _, data = probe.request("GET", path)
        result = json.loads(data)
        expected = "token" if action == "rotate" else "error"
        check(status == 200 and set(result) == {expected}, "renewal outcome")
        check(probe.request("DELETE", path)[0] == 200, "refresh cleanup")
        gateway.record(renewal=action, result=expected)
        if action == "rotate":
            gateway.select("blue")
            check(probe.pages("SELECT current_user", result["token"]) == [["etl"]], "renewed session")
            gateway.select("green")
            status, response, _ = probe.request("POST", bearer=result["token"], sql="SELECT current_user")
            check(status == 401 and "x_redirect_server" in fields(response), "foreign session accepted")
            recovered, _ = login(gateway, navigate, 60)
            check(probe.pages("SELECT current_user", recovered) == [["etl"]], "green login")


def drain(gateway, navigate):
    probe = gateway.probe
    gateway.select("blue")
    session, expires = login(gateway, navigate, 12)
    public = Client(probe.directory, probe.port, "etl", password=False)
    auth = {"Authorization": "Bearer " + session}
    gateway.prefix = "/lake"
    origin = public.origin + gateway.prefix
    page = public.submit(SQL, auth)
    identifier = page["id"]
    cancelled = public.submit("SELECT sleep(60)", auth)
    gateway.detail("primary", identifier)
    gateway.detail("green", identifier, False)
    gateway.select("green")
    check(probe.pages("SELECT current_user", probe.etl) == [["etl"]], "green identity")
    check(gateway.routes[-1]["targets"] == ["green"], "new request did not move")
    gateway.sample(identifier, True)
    time.sleep(max(0, expires + 1 - time.time()))
    control = probe.directory / "control.json"
    saved = read(control)
    write(control, dict(saved, unavailable=True))
    mark = len(gateway.routes)
    start = len(probe.events())
    try:
        public.cancel(cancelled)
        count = pages = 0
        while True:
            check("error" not in page and page["infoUri"] == origin + "/v1/query/" + identifier,
                  "original query address")
            if page.get("data"):
                pages += 1
                for user, number, text in page["data"]:
                    count += 1
                    check((user, number, text) == ("etl", count, "x" * 65536), "original row")
            if not page.get("nextUri"):
                break
            page = public.fetch(page, origin, heartbeat=True)
        check(count == 1024 and pages > 1, "missing result pages")
        calls = gateway.routes[mark:]
        check({c["method"] for c in calls} == {"GET", "HEAD", "DELETE"} and
              all(c["targets"] == ["blue"] for c in calls), "cursor moved")
        check(not any(e["action"] == "userinfo" and not e.get("monitor")
                      for e in probe.events()[start:]), "cursor required provider")
    finally:
        write(control, saved)
    info = "/lake/v1/query/" + identifier
    check(probe.request("GET", info)[0] == 401, "anonymous management")
    check(probe.request("GET", info, session)[0] == 401, "expired management")
    check(probe.request("GET", info, probe.etl)[0] == 200, "owner detail")
    check(gateway.routes[-1]["targets"] == ["blue"], "query detail moved")
    gateway.sample(identifier, False)
    gateway.record(original_rows=count, pages=pages, cancellation=204)
    gateway.prefix = ""


def interrupted(gateway, leg):
    from urllib.parse import parse_qs, urlencode

    probe = gateway.probe
    gateway.select("blue")
    status, response, _ = probe.request("POST", sql="SELECT current_user")
    check(status == 401, "interrupted login")
    hint = fields(response)
    initiate = urlsplit(hint["x_redirect_server"]).path
    poll = hint["x_token_server"]
    path = urlsplit(poll).path
    if leg == "callback":
        status, response, _ = probe.request("GET", initiate)
        check(status == 303, "callback setup")
        state = parse_qs(urlsplit(response["Location"]).query)["state"][0]
        path = "/oauth2/callback?" + urlencode(dict(state=state, error="access_denied"))
    if leg == "initiate":
        path = initiate
    gateway.active("green", True)
    if leg == "down":
        gateway.relays["blue"].close()
        gateway.down = True
    else:
        if leg == "removed":
            # The JAX-RS method consumes the literal backend name.
            import http.client
            conn = http.client.HTTPConnection("127.0.0.1", gateway.port, timeout=10)
            try:
                conn.request("POST", "/gateway/backend/modify/delete", "blue",
                             {"Content-Type": "application/json"})
                check(conn.getresponse().status == 200, "delete backend")
            finally:
                conn.close()
        else:
            gateway.active("blue", False)
        gateway.missing = True
    try:
        code, _, body = probe.request("GET", path)
        if leg == "down":
            check(code == 502, "active unreachable backend")
        elif leg in ("initiate", "callback"):
            check(code == 401, "dead browser pin")
        else:
            check(code == 200 and set(json.loads(body)) == {"error"}, "dead poll pin")
        gateway.lookup(poll, "blue" if leg == "down" else None)
        gateway.record(interrupted=leg, outcome=code)
    finally:
        gateway.down = gateway.missing = False
    if leg == "removed":
        gateway.add("blue", gateway.urls["blue"], False)
    if leg == "down":
        gateway.active("blue", False)


def exercise(gateway, navigate):
    probe = gateway.probe
    for stage in ("primary", "green"):
        client = gateway.client(stage)
        seed(client, 1024)
        client.sql("CREATE TABLE lake.demo.cutover (id BIGINT)")
        check(client.sql("SELECT count(*) FROM lake.demo.pages") == [[1024]], "seed")
        gateway.permissions(stage)
    with gateway.running(False):
        check(probe.request("POST", sql="SELECT current_user")[0] == 401, "default challenge")
    with gateway.running(True):
        for driver in ("cli", "jdbc"):
            for case in ("default", "scope", "fixed", "preissued"):
                probe.run_client(gateway.origin, driver, case)
            official(gateway, navigate, driver, "poll-first")
            official(gateway, navigate, driver, "normal", "/lake")
        check({c["targets"][0] for c in gateway.routes if c["leg"] == "statement"
               and c["status"] == 200} == {"blue", "green"}, "missing dual-active traffic")
        gateway.select("blue")
        gateway.prefix = ""
        status, _, _ = probe.request("HEAD", bearer=probe.etl, headers={
            "X-Trino-Original-User": "other", "X-Trino-User": "other"})
        check(status == 403, "impersonation validation")
        denied = "INSERT INTO lake.demo.cutover VALUES (999)"
        probe.pages(denied, probe.etl, denied=True)
        check(history(gateway, denied) == [0, 0] and effects(gateway) == [[], []], "refused write")
        probe.report["proxy_head"] = status
        official(gateway, navigate, "cli", "deny")
        official(gateway, navigate, "jdbc", "validate-without-user", switch=True)
        official(gateway, navigate, "cli", "insert", "/lake", switch=True)
        drain(gateway, navigate)
        for leg in ("initiate", "callback", "poll", "removed", "down"):
            interrupted(gateway, leg)
            official(gateway, navigate, "jdbc", "normal")
        # Keep the same live Gateway and its database through the real blue exit.
        green = gateway.client("green")
        gateway.api("/gateway/backend/modify/update", dict(name="green", proxyTo=green.origin,
                                                           routingGroup="adhoc", active=True))
        check(gateway.api("/api/public/backends/green")["proxyTo"] == green.origin,
              "green handoff")
        gateway.healthy("green")
        (probe.directory / "gateway.port").write_text(str(gateway.port))
        gateway.retain = True


def run(private, root, phase, report):
    if phase == "gateway-after":
        gateway = Gateway(private, root)
        try:
            gateway.after()
        finally:
            gateway.cleanup()
        return
    ports = {name: read(root / f"{stage}-roles.json")[0]["ready"]["https_port"]
             for name, stage in (("blue", "primary"), ("green", "green"))}
    probe = Probe(private, root, "browser-root", 0, report)
    properties = read(private / "properties.json")
    probe.authorize = properties[PREFIX + "auth-url"]
    if phase == "gateway-switch":
        reference(probe)
    probe.endpoint = properties[PREFIX + "token-url"]
    # The FE and both job clients reach exactly the same loopback HTTPS URL.
    probe.run_args = ["run", "--pull=never", "--network", "host", "--label",
                      (private / "label").read_text(), "--add-host", "auth.test:127.0.0.1"]
    gateway = Cutover(probe, ports)
    with browser.chromium(private, report) as navigate:
        if phase == "gateway-switch":
            exercise(gateway, navigate)
        elif phase == "gateway-renew":
            with gateway.running(True):
                renew(gateway, navigate)
        else:
            with gateway.running(True):
                gateway.select("blue")
                for driver in ("cli", "jdbc"):
                    official(gateway, navigate, driver, "plain")


def main(private, root, action, phase):
    os.umask(0o077)
    report = dict(phase=phase, passed=False)
    try:
        if action == "configure":
            prepare(private, phase)
        elif action == "cleanup":
            Gateway(private, root).cleanup()
        else:
            try:
                run(private, root, phase, report)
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
    main(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:5])
