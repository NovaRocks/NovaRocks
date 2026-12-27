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

"""Independent wire observations. Only test SQL and selected response fields leave memory."""
import base64
import http.client
import json
import re
import ssl
import time
from urllib.parse import urlsplit


def check(value, message):
    if not value:
        raise AssertionError(message)


class Client:
    def __init__(self, probe, engine, port, secure=None, user="alice", auth="http"):
        self.probe, self.engine = probe, engine
        self.port, self.secure, self.user, self.auth = port, secure, user, auth

    def as_user(self, user, auth="http"):
        return Client(self.probe, self.engine, self.port, self.secure, user, auth)

    @property
    def nova(self):
        return self.engine == "nova"

    def request(self, method, url, body=None, headers=None, anonymous=False):
        target = urlsplit(url)
        path = target.path + (("?" + target.query) if target.query else "")
        fields = {} if anonymous else {"X-Trino-User": self.user}
        if not anonymous and (self.probe.stage.startswith(("view-mv", "g4-resume-"))
                              or self.probe.stage in ("g4-refresh", "g4-append", "g4-sources",
                                                      "g4-rewrite", "g4-state", "g4-nested")):
            # NovaRocks stores the session catalog in a materialized view and requires one.
            fields["X-Trino-Catalog"] = "lake" if self.nova else "mv"
            fields["X-Trino-Schema"] = self.probe.schema
        if self.auth == "http":
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        else:
            ctx = ssl.create_default_context(cafile=str(self.probe.files / "ca.pem"))
            conn = http.client.HTTPSConnection("127.0.0.1", self.secure, context=ctx, timeout=30)
            if self.auth == "password":
                basic = self.user + ":" + (self.probe.files / "password").read_text()
                fields["Authorization"] = "Basic " + base64.b64encode(basic.encode()).decode()
            elif self.auth == "jwt":
                fields["Authorization"] = "Bearer " + (self.probe.files / "token").read_text()
        fields.update(headers or {})
        try:
            conn.request(method, path, body, fields)
            r = conn.getresponse()
            data = r.read()
            changes = {k.lower(): v for k, v in r.getheaders() if k.lower().startswith("x-trino-")}
            if r.status == 200 and data.lstrip().startswith(b"{"):
                data = json.loads(data)
            else:
                data = {}
            return r.status, data, changes
        finally:
            conn.close()

    def status(self, method, url, expected, **kwargs):
        status, data, changes = self.request(method, url, **kwargs)
        self.probe.log(engine=self.engine, user=self.user, auth=self.auth, method=method,
                       resource=urlsplit(url).path.strip("/").split("/")[0], status=status)
        check(status == expected, f"{self.engine} {method}: {status} expected {expected}")
        return data, changes

    def submit(self, sql, headers=None, status=200):
        rc, page, changes = self.request("POST", "/v1/statement", sql.encode(), headers)
        self.probe.log(engine=self.engine, user=self.user, auth=self.auth, sql=sql, post=rc,
                       query=page.get("id"))
        check(rc == status, f"{self.engine} POST got {rc} expected {status}")
        return page, changes

    def finish(self, first, error=None, *, observe_error=None):
        page, changes = first
        initial = page["id"]
        rows, columns, pages = [], [], 0
        while True:
            check(page["id"] == initial, "query id changed")
            if self.probe.stage.startswith(("view-", "g4-")):
                # Keep SQL results verbatim, excluding continuation capabilities and
                # server failure stacks. Never persist HTTP request headers.
                record = {k: page[k] for k in ("id", "data", "columns", "updateType", "updateCount")
                          if k in page}
                if "error" in page:
                    response_error = page["error"]
                    record["error"] = {k: response_error[k] for k in ("errorCode", "errorName", "errorType")
                                       if k in response_error}
                    message = response_error.get("message", "")
                    if not re.search(r"(?i)secret|password|token|slug|https?://|bearer|basic |credential", message):
                        record["error"]["message"] = message
                self.probe.log(engine=self.engine, page=record)
            pages += 1
            rows.extend(page.get("data") or [])
            if page.get("columns"):
                columns = [(c["name"], c["type"]) for c in page["columns"]]
            if "nextUri" not in page:
                break
            self.replay_url = page["nextUri"]
            status, page, more = self.request("GET", page["nextUri"])
            check(status == 200, f"{self.engine} continuation {status}")
            changes.update(more)
        actual = (page.get("error") or {}).get("errorName")
        self.probe.log(engine=self.engine, user=self.user, terminal=initial, error=actual,
                       pages=pages, count=len(rows), columns=columns, effects=sorted(changes))
        if actual and observe_error is not None and observe_error(page["error"]):
            error = actual
        if actual and actual != error:
            failure = page["error"].get("failureInfo") or {}
            message = page["error"].get("message", "")
            if not re.search(r"(?i)secret|password|key|token|slug|https?://|bearer|basic |credential", message):
                self.probe.log(diagnostic=message[:300], exception=failure.get("type"))
            else:
                self.probe.log(exception=failure.get("type"))
        check(actual == error, f"{self.engine} query {initial} got {actual}, expected {error}")
        self.changes, self.columns, self.last = changes, columns, page
        return rows

    def sql(self, sql, error=None, headers=None):
        return self.finish(self.submit(sql, headers), error)

    def reject(self, sql, *objects, error="PERMISSION_DENIED", headers=None):
        self.sql(sql, error, headers)
        for name in objects:
            check(name in self.last["error"]["message"],
                  f"{self.engine}: missing {name} in {error} for {sql}")

    def denied(self, sql, headers=None):
        self.sql(sql, "PERMISSION_DENIED", headers)

    def expect(self, sql, rows, headers=None):
        result = self.sql(sql, headers=headers)
        check(result == rows, f"{self.engine} unexpected rows for {sql}")
        self.probe.log(query=self.last["id"], expected=rows)

    def detail(self, page, expected, pruned=False):
        uri = page["infoUri"]
        if pruned:
            uri += "?pruned=true"
        return self.status("GET", uri, expected)[0]


ALL = ["SELECT", "GRANT_SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]
PROVIDE = ["SELECT", "GRANT_SELECT"]


def table(name="orders", denied=(), rights=("SELECT",), user="alice", schema="sales", **other):
    return dict(user=user, schema=schema, table=name, privileges=list(rights),
                columns=[{"name": name, "allow": False} for name in denied], **other)


def access(*tables, **more):
    return dict(tables=[*tables, {"user": "admin|novarocks-test", "privileges": ALL}], **more)


def wait_for(observe, message, timeout=30):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if observe():
            return
        time.sleep(.1)
    raise AssertionError(message)
