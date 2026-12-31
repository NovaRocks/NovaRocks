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

"""TLS termination for the direct proxy and Gateway tests."""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import ssl
import sys
from threading import Thread

from https_client import Client, check, pages, seed

HOP = {"host", "connection", "keep-alive", "proxy-authorization", "proxy-authenticate",
       "upgrade", "expect", "te", "trailer", "transfer-encoding", "content-length"}


@contextmanager
def tls_edge(private, upstream_port, upstream_host="127.0.0.1", bind="127.0.0.1", web_ui=False, policy=None):
    """With web_ui, the origin serves the whole UI at its root and the same
    coordinator below /lake. Only the prefixed requests carry the prefix."""
    class Edge(BaseHTTPRequestHandler):
        def log_message(self, *args):
            # A cursor path is a private credential.
            pass

        def forward(self):
            if policy is not None:
                return policy.forward(self)
            prefixed = self.path.startswith("/lake/")
            path = self.path.removeprefix("/lake") if prefixed else self.path
            if not web_ui and not path.startswith("/v1/") and path != "/metrics":
                self.send_error(404)
                return
            host = f"auth.test:{self.server.server_port}"
            omit = HOP | {token.strip().lower() for token in self.headers.get("Connection", "").split(",")}
            upstream = http.client.HTTPConnection(upstream_host, upstream_port, timeout=30)
            try:
                upstream.putrequest(self.command, path, skip_host=True, skip_accept_encoding=True)
                for key, value in self.headers.items():
                    name = key.lower()
                    if name not in omit and name != "forwarded" and not name.startswith("x-forwarded-"):
                        upstream.putheader(key, value)
                upstream.putheader("Host", host)
                upstream.putheader("X-Forwarded-Host", host)
                upstream.putheader("X-Forwarded-For", self.client_address[0])
                upstream.putheader("X-Forwarded-Proto", "https")
                if prefixed or not web_ui:
                    upstream.putheader("X-Forwarded-Prefix", "/lake")
                length = int(self.headers.get("Content-Length", 0))
                if "Content-Length" in self.headers:
                    upstream.putheader("Content-Length", str(length))
                upstream.endheaders(self.rfile.read(length))
                response = upstream.getresponse()
                body = response.read()
                self.send_response_only(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in HOP:
                        self.send_header(key, value)
                if self.command != "HEAD" and response.status != 204:
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)
            finally:
                upstream.close()

        do_GET = do_POST = do_DELETE = do_HEAD = do_PUT = forward

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(str(private / "server.pem"))
    with ThreadingHTTPServer((bind, 0), Edge) as server:
        server.daemon_threads = False
        server.socket = context.wrap_socket(server.socket, server_side=True)
        task = Thread(target=server.serve_forever)
        task.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            task.join()


def probe(private, root, stage):
    fe = json.loads((root / f"{stage}-roles.json").read_text())[0]["ready"]
    direct = Client(private, fe["https_port"])
    if stage == "primary":
        seed(Client(private, fe["https_port"], "etl"))
        check(direct.request("HEAD", "/v1/statement", headers={"X-Forwarded-Proto": "https"})[0]
              == 406, "default forwarded policy")
    foreign = [("Forwarded", "host=foreign.test;proto=http;for=203.0.113.7"),
               ("X-Forwarded-Prefix", "/foreign")]
    if stage in ("primary", "ignore"):
        headers = foreign[:1] if stage == "primary" else foreign
        result = pages(direct, headers=headers)
    else:
        cases = [
            ([("X-Forwarded-Proto", "https, http"), ("X-Forwarded-Host", "first.test, next.test"),
              ("X-Forwarded-Host", "ignored.test"), ("X-Forwarded-Port", "9443, 80")],
             "https://first.test:9443"),
            ([("Forwarded", 'for=client;host="auth.test:8443", host=next.test'),
              ("X-Forwarded-Proto", "https"), ("X-Forwarded-Host", "ignored.test"),
              ("X-Forwarded-Port", "8444")], "https://auth.test:8443"),
            ([("Forwarded", "for=client;proto=https"), ("Forwarded", "proto=http"),
              ("X-Forwarded-Host", "auth.test:9443"), ("X-Forwarded-Proto", "http")],
             "https://auth.test:9443"),
        ]
        for headers, origin in cases:
            page = direct.submit("SELECT 1", headers)
            try:
                check(page["infoUri"] == origin + "/v1/query/" + page["id"], "trusted authority")
                check(page["nextUri"].startswith(origin + "/v1/statement/"), "trusted cursor")
            finally:
                direct.cancel(page)
        check(direct.request("POST", "/v1/statement", "SELECT 1",
                             {"X-Forwarded-Host": "bad/host"})[0] == 400, "invalid authority")
        # A lower effective scheme must not remove the TLS password check.
        check(direct.request("HEAD", "/v1/statement", headers={"X-Forwarded-Proto": "http"})[0]
              == 200, "TLS password validation")
        plain = Client(private, fe["http_port"], scheme="http", password=False)
        check(plain.request("POST", "/v1/statement", "SELECT 1")[0] == 403, "plain submission")
        cross = pages(direct, reader=plain)
        with tls_edge(private, fe["http_port"]) as edge_port:
            external = Client(private, edge_port)
            monitor = Client(private, edge_port, "monitor")
            check(monitor.request("GET", "/metrics")[0] == 200, "edge monitor identity")
            check(external.request("GET", "/metrics")[0] == 403, "edge business identity")
            check(external.request("GET", "/metrics", auth=False)[0] == 401, "edge no identity")
            external.cancel(external.submit("SELECT 1", foreign))
            result = pages(external, "/lake", headers=foreign)
            result["cross_protocol"] = cross
            result["precedence_cases"] = len(cases)
    (root / f"{stage}-proxy.json").write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    probe(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
