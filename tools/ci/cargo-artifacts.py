#!/usr/bin/env python3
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
"""Bind executable paths from Cargo's compiler-artifact records."""
import json
from pathlib import Path
import sys

from lib.program_receipt import executable_path, program_path

REQUIRED = ("novarocks", "novarocks-sql-test", "novarocks-system-tests", "novarocks-error-manifest")
OPTIONAL = ("novarocks-trino-query",)


def bind_tests(binaries_path, cargo_path, output, host):
    """Validate native nextest facts against the last joint Cargo build."""
    metadata = json.loads(Path(binaries_path).read_text())
    build = metadata["rust-build-meta"]
    if build["platforms"]["host"]["platform"]["triple"] != host:
        raise ValueError("nextest host differs from the actual native Rust host")
    for target in build["platforms"].get("targets", []):
        if target["platform"]["triple"] != host:
            raise ValueError("cross-target nextest metadata is unsupported")
    for target in build.get("target-platforms", []):
        if target["triple"] != host:
            raise ValueError("nextest target is not the actual native Rust host")
    artifacts = []
    for line in Path(cargo_path).read_text().splitlines():
        item = json.loads(line)
        if item.get("reason") == "compiler-artifact" and item.get("executable"):
            artifacts.append(item)
    bound = {}
    for identity, binary in metadata["rust-binaries"].items():
        if identity != binary["binary-id"]:
            raise ValueError("inconsistent native binary identity")
        matches = [item for item in artifacts if
                   item["package_id"] == binary["package-id"] and
                   item["target"]["name"] == binary["binary-name"] and
                   binary["kind"] in item["target"]["kind"] and
                   item["profile"]["test"] is True and
                   Path(item["executable"]).resolve() == Path(binary["binary-path"]).resolve()]
        if len(matches) != 1:
            raise ValueError("last joint Cargo build did not report native test binary: " + identity)
        bound[identity] = dict(binary, path=str(executable_path(binary["binary-path"])))
    if not bound:
        raise ValueError("native binaries metadata is empty")
    Path(output).write_text(json.dumps(dict(schema=2, host=host, binaries=bound), indent=2) + "\n")


def collect(source, output):
    found = {}
    for line in Path(source).read_text().splitlines():
        event = json.loads(line)
        if event.get("reason") != "compiler-artifact" or not event.get("executable"):
            continue
        target = event["target"]
        name = target["name"]
        if "bin" in target["kind"] and event["profile"]["test"] is False and name in REQUIRED + OPTIONAL:
            path = str(executable_path(event["executable"]))
            if name in found and found[name]["path"] != path:
                raise ValueError("Cargo reported conflicting paths for " + name)
            found[name] = {"path": path}
    missing = set(REQUIRED) - found.keys()
    if missing:
        raise ValueError("Cargo did not report required binaries: " + ", ".join(sorted(missing)))
    Path(output).write_text(json.dumps(dict(schema=1, programs=found), indent=2) + "\n")


if __name__ == "__main__":
    try:
        action, *args = sys.argv[1:]
        if action == "bind-tests":
            bind_tests(*args)
        elif action == "collect":
            collect(*args)
        elif action == "verify":
            print(program_path(*args))
        else:
            raise ValueError("unknown artifact action")
    except (OSError, ValueError, KeyError) as error:
        sys.exit("error: " + str(error))
