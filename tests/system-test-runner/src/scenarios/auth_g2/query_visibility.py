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

"""Exercise the actual query ID lifecycle independently from statement continuations."""
import json
from pathlib import Path
import subprocess

from client import check, wait_for
from query_controls import cancel, kill_sql, list_query, running, target_url, view


def authorize(p, alice, procedure=True, bob=("execute",)):
    p.policy({"queries": [dict(user="alice", allow=alice), dict(user="bob", allow=bob)],
              "procedures": ([dict(catalog="system", schema="runtime", procedure="kill_query",
                                   privileges=["EXECUTE"])] if procedure else [])})


def execution(p, c):
    bob = c.as_user("bob")
    for grant in [False, True]:
        authorize(p, ["execute", "view"], bob=[] if grant else ["execute"])
        c.status("HEAD", "/v1/statement", 200)
        original = bob.submit("SELECT 1")
        authorize(p, ["execute", "view"], bob=["execute"] if grant else [])
        bob.status("HEAD", "/v1/statement", 200)
        error = None if grant else "PERMISSION_DENIED"
        bob.sql("SELECT 1", error)
        rows = bob.finish(original, error)
        check(not grant or rows == [[1]], "granted after submission")
        view(bob, original[0], 200)
        view(c, original[0], 200)
        list_query(c, original[0], 1)
        if c.nova:
            replay = bob.status("GET", bob.replay_url, 200)[0]
            check(replay == bob.last and replay["id"] == original[0]["id"], "query replay")
            list_query(c, original[0], 1)
        authorize(p, ["execute"])
        view(c, original[0], 403)
        list_query(c, original[0], 0)


def controls(p, c):
    bob = c.as_user("bob")
    authorize(p, ["execute", "view"])
    old = bob.submit("SELECT 1")
    for actor in (c, c.as_user("alice", "password")):
        if c.nova:
            view(actor, old[0], 200)
    authorize(p, ["execute"])
    check(bob.finish(old) == [[1]], "old continuation invalidated by VIEW change")
    for actor in (c, c.as_user("alice", "password")):
        view(actor, old[0], 403)
        view(bob, old[0], 200)
    for method, terminal, accepted in [
        ("DELETE", "USER_CANCELED", 204), ("PUT", "ADMINISTRATIVELY_KILLED", 202)
    ]:
        authorize(p, ["execute", "view"])
        page, cursor = running(bob)
        view(c, page, 200)
        list_query(c, page, 1)
        cancel(c, page, method, 403)
        check(bob.status("GET", target_url(c, page), 200)[0]["state"] == "RUNNING", "denied kill stopped query")
        authorize(p, ["kill"])
        view(c, page, 403)
        killer = c if method == "DELETE" else c.as_user("alice", "password")
        cancel(killer, page, method, accepted)
        bob.finish(cursor, terminal)
        cancel(c, page, method, 204 if method == "DELETE" else 409)
    # A credential-authenticated owner can stop its own self-reported query without KILL.
    page, cursor = running(bob)
    owner = bob.as_user("bob", "password")
    view(owner, page, 200)
    cancel(owner, page, "DELETE", 204)
    bob.finish(cursor, "USER_CANCELED")
    page, cursor = running(bob)
    for privilege, procedure in [(["execute", "kill"], False), (["execute"], True)]:
        authorize(p, privilege, procedure)
        c.denied(kill_sql(page))
        check(bob.status("GET", target_url(c, page), 200)[0]["state"] == "RUNNING", "failed SQL kill stopped query")
    authorize(p, ["execute", "kill", "view"])
    c.sql(kill_sql(page))
    bob.finish(cursor, "ADMINISTRATIVELY_KILLED")
    check(c.status("GET", target_url(c, page), 200)[0]["state"] == "FAILED", "target state")
    c.sql(kill_sql(page), "NOT_SUPPORTED")
    wait_for(lambda: c.request("GET", target_url(c, page))[0] == 410, "history expiry", 75)
    view(c, page, 410)
    cancel(c, page, "DELETE", 204)
    cancel(c, page, "PUT", 410)
    list_query(c, page, 0)


def jdbc(p, c):
    jar = json.loads((p.files / "reference.json").read_text())["driver"]
    source = Path(__file__).resolve().parent.parent / "auth_g1/IdentityProbe.java"
    sql = "SELECT current_user, sequential_number, rpad('', 65536, 'x') FROM TABLE(sequence(1, 64)) ORDER BY sequential_number"
    run = subprocess.run(["java", "--class-path", jar, source, f"http://127.0.0.1:{c.port}",
                          "bob", "none", "false", sql, "64"], capture_output=True, timeout=90)
    check(run.returncode == 0 and b"JDBC_OK" in run.stdout, "JDBC default query")
    p.log(engine=c.engine, jdbc_rows=64)


def run(p):
    for c in p.clients:
        p.policy()
        for method in ["http", "password", "jwt"]:
            actor = c.as_user("alice", method)
            actor.expect("SELECT current_user, current_groups()", [["alice", ["analysts"]]])
            view(actor, actor.last, 200)
        if p.stage == "default":
            jdbc(p, c)
            bob = c.as_user("bob")
            page, cursor = running(bob)
            view(c, page, 200)
            cancel(c, page, "PUT", 202)
            bob.finish(cursor, "ADMINISTRATIVELY_KILLED")
        else:
            execution(p, c)
            controls(p, c)
