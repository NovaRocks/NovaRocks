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

"""Materialize only inside the disposable private directory."""
import hashlib
import json
from pathlib import Path
import secrets
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "auth_g1"))
import clients

private = Path(sys.argv[1])
template = Path(json.loads((private / "fixture.json").read_text())["template"])
clients.prepare(private)
(private / "password").unlink()
groups = {"analysts": "alice", "auditors": "bob", "loaders": "etl", "jobs": "scheduler",
          "observers": "monitor", "operators": "ops", "routing": "gateway_monitor"}
(private / "groups").write_text("".join(f"{group}:{user}\n" for group, user in groups.items()))
with (private / "passwords").open("w") as output:
    for user in groups.values():
        password = secrets.token_hex(24)
        (private / f"{user}.password").write_text(password)
        salt = secrets.token_bytes(16)
        digest = hashlib.pbkdf2_hmac("sha1", password.encode(), salt, 10000)
        print(f"{user}:10000:{salt.hex()}:{digest.hex()}", file=output)
for name in ("system.json", "lake.json"):
    (private / name).write_bytes((template / "fe" / name).read_bytes())
