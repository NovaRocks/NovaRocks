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

"""Drive the query management API from the visibility and deployment scenarios."""
from client import check, wait_for


def target_url(c, page):
    path = "/v1/query/" + page["id"]
    if c.nova:
        check(page["infoUri"].endswith(path), "detail URI did not identify original query")
        return page["infoUri"]
    # Stock infoUri leads to the Web UI, not the administrative REST resource.
    return path


def view(c, page, code):
    uri = target_url(c, page)
    for suffix in ("", "?pruned=false", "?pruned=true"):
        info, _ = c.status("GET", uri + suffix, code)
        if code == 200:
            check(info["queryId"] == page["id"], "wrong query")
            if suffix == "?pruned=true" and c.nova:
                check(info["pruned"], "missing pruned projection")
        c.status("HEAD", uri + suffix, code)


def list_query(c, page, count):
    c.expect("SELECT count(*) FROM system.runtime.queries WHERE query_id = '" +
             page["id"] + "'", [[count]])


def cancel(c, page, method, expected):
    uri = target_url(c, page)
    if method == "PUT":
        c.status(method, uri + "/killed", expected, body=b"g2",
                 headers={"Content-Type": "text/plain"})
    else:
        c.status(method, uri, expected)


def kill_sql(page):
    return "CALL system.runtime.kill_query(query_id => '" + page["id"] + "')"


def running(c):
    query = ("SELECT sleep(60)" if c.nova else
             "SELECT sum(rand()) FROM UNNEST(sequence(1,10000)) a(i) "
             "CROSS JOIN UNNEST(sequence(1,10000)) b(j) "
             "CROSS JOIN UNNEST(sequence(1,10000)) d(k)")
    first = c.submit(query)
    page = first[0]
    cursor = first

    def advance():
        nonlocal cursor
        check("nextUri" in cursor[0], "target completed early")
        status, data, changes = c.request("GET", cursor[0]["nextUri"])
        check(status == 200 and "error" not in data and "nextUri" in data, "no live target")
        cursor = data, changes
        return c.status("GET", target_url(c, page), 200)[0]["state"] == "RUNNING"

    wait_for(advance, "running target")
    return page, cursor
