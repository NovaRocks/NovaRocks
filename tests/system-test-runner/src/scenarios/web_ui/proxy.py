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

"""Read the UI through a TLS edge. Usage: proxy.py PRIVATE COORDINATOR_PORT"""
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "auth_g5"))
from edge import tls_edge  # noqa: E402
from https_client import Client, check  # noqa: E402

SQL = "SELECT rpad('', 65536, 'x') FROM TABLE(sequence(1, 64))"


def login(client, prefix):
    status, headers, _ = client.request(
        "POST", f"{prefix}/ui/auth/login", json.dumps({"username": "operator"}),
        {"Content-Type": "application/json"}, auth=False)
    cookie = headers.get("Set-Cookie", "")
    check(status == 204, f"login answered {status}")
    check("; Secure" in cookie and "Path=/ui" in cookie, "session cookie attributes")
    return {"Cookie": cookie.split(";")[0]}


def walk(client, prefix):
    base = client.origin + prefix
    status, headers, _ = client.request("GET", f"{prefix}/ui", auth=False)
    check((status, headers["Location"]) == (303, f"{base}/ui/"), "entry redirect")
    check(client.request("GET", f"{prefix}/ui/", auth=False)[0] == 200, "entry page")
    check(client.request("GET", f"{prefix}/ui/assets/app.js", auth=False)[0] == 200, "resource")
    page = client.submit(SQL) if not prefix else json.loads(
        client.request("POST", f"{prefix}/v1/statement", SQL)[2])
    query, count = page["id"], 0
    while True:
        check(page["infoUri"] == f"{base}/ui#/queries/{query}", "page link")
        check("error" not in page, "page failure")
        count += 1
        if "nextUri" not in page:
            break
        page = client.fetch(page, base)
    check(count > 2, "one page only")
    session = login(client, prefix)
    detail = f"{prefix}/ui/api/query/{query}"
    status, _, body = client.request("GET", detail, headers=session, auth=False)
    check(status == 200 and json.loads(body)["queryId"] == query, "proxied detail")
    check(client.request("GET", detail, auth=False)[0] == 401, "detail without a session")
    status, _, _ = client.request("PUT", f"{detail}/killed", "Canceled via web UI",
                                  {**session, "Content-Type": "text/plain"}, auth=False)
    check(status == 409, f"stopping a finished query answered {status}")


def main(private, port):
    with tls_edge(Path(private), int(port), web_ui=True) as edge:
        client = Client(Path(private), edge, "operator", password=False)
        walk(client, "")
        walk(client, "/lake")


main(*sys.argv[1:])
