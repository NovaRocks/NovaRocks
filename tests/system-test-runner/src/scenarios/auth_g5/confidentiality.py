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

"""Check retained diagnostics before disposing of this deployment's secrets."""
import base64
import json
import os
from pathlib import Path
import re
import sys


def credentials(private):
    for file in private.glob("*.password"):
        raw = file.read_bytes()
        yield "password", raw
        yield "basic", base64.b64encode(file.stem.encode() + b":" + raw)
    for file in private.glob("*.jwt"):
        yield "token", file.read_bytes()
    if (private / "fixture.json").exists():
        yield "storage", json.loads((private / "fixture.json").read_text())["secret"].encode()
    for name in ("stock/deployment-secret", "gateway-secrets"):
        path = private / name
        if path.exists():
            for line in path.read_bytes().splitlines():
                yield "service", line
    for path in (private / "ca.key", private / "server.pem"):
        if path.exists():
            inside = False
            for line in path.read_bytes().splitlines():
                if line.startswith(b"-----"):
                    inside = line.startswith(b"-----BEGIN ") and b"PRIVATE KEY" in line
                elif inside:
                    yield "private-key", line


PATTERNS = {
    "private-key": rb"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    "authorization": rb"(?i)\b(?:basic|bearer)\s+[a-z0-9._~+/=-]{16,}",
    "jwt": rb"\beyJ[\w-]+\.eyJ[\w-]+\.[\w-]+",
    "cursor": rb"/v1/statement/executing/[\w-]+/[\w-]+/\d+",
}


def audit(private, root):
    patterns = [(key, re.compile(pattern)) for key, pattern in PATTERNS.items()]
    patterns.extend((key, re.compile(re.escape(value)))
                    for key, value in credentials(private) if value)
    findings = []
    count = 0

    def fail(error):
        raise error

    for directory, _, names in os.walk(root, onerror=fail):
        for name in names:
            path = Path(directory) / name
            if path.is_symlink() or not path.is_file():
                continue
            count += 1
            location = str(path.relative_to(root))
            with path.open("rb") as stream:
                for number, line in enumerate(stream, 1):
                    for key, pattern in patterns:
                        if pattern.search(line):
                            findings.append(dict(category=key, file=location, line=number))
                            break
                    else:
                        continue
                    break
    (root / "confidentiality.json").write_text(json.dumps(
        dict(files=count, findings=findings), indent=2))
    if findings:
        raise AssertionError("sensitive data in retained artifacts")


if __name__ == "__main__":
    audit(Path(sys.argv[1]), Path(sys.argv[2]))
