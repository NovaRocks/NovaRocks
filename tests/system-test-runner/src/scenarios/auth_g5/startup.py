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

"""Pass actual FE info through a counting relay to distinguish the initial PENDING."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client
import json
from pathlib import Path
import sys
import threading

from gateway import Gateway, check, wait


def observe(gateway, port, starting):
    seen = []

    class Info(BaseHTTPRequestHandler):
        def do_GET(self):
            check(self.path == "/v1/info", "unexpected monitor path")
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                conn.request("GET", self.path)
                result = conn.getresponse()
                body = result.read()
                value = json.loads(body)
                check(result.status == 200 and value["starting"] is starting, "unexpected FE state")
                self.send_response(result.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                seen.append(value["nodeId"])
            finally:
                conn.close()

    # Keep the same backend URL on the two sides of the actual role hold.
    Info.protocol_version = "HTTP/1.0"
    endpoint = gateway.private / "relay.port"
    gateway.port = int((gateway.private / "gateway.port").read_text())
    with ThreadingHTTPServer(("0.0.0.0", 0 if starting else int(endpoint.read_text())), Info) as relay:
        thread = threading.Thread(target=relay.serve_forever)
        thread.start()
        try:
            if starting:
                endpoint.write_text(str(relay.server_port))
                gateway.add("startup", f"http://auth.test:{relay.server_port}")
            expected = "PENDING" if starting else "HEALTHY"
            # A second completed request establishes that the first check ended.
            wait(lambda: len(seen) >= 2 and gateway.state("startup")["trinoStatus"] == expected)
            check(set(seen) == {"fe-startup-test"}, "different coordinator")
            gateway.record(port=port, node=seen[0], responses=len(seen), starting=starting, status=expected)
        finally:
            relay.shutdown()
            thread.join()


if __name__ == "__main__":
    gw = Gateway(Path(sys.argv[1]), Path(sys.argv[2]))
    if sys.argv[3] == "start":
        gw.start("INFO_API")
        (gw.private / "gateway.port").write_text(str(gw.port))
    else:
        observe(gw, int(sys.argv[4]), sys.argv[3] == "pending")
