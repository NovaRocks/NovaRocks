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

"""Report scoped residuals with context, without inferring Rust type identity."""

import argparse
import json
from pathlib import Path
import re
import sys

sys.dont_write_bytecode = True
from migrate import DOMAINS, SUFFIXES, applies, files, load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    maps = [load(domain) for domain in DOMAINS]
    patterns = [pattern for table in maps for pattern in table["audit"]]
    checks = [re.compile(pattern, re.ASCII) for pattern in patterns]
    retained = [(group, re.compile(pattern, re.ASCII))
                for table in maps for group in table["groups"]
                for pattern in group.get("keep", [])]
    results = {}
    with (args.out / "residuals.txt").open("x") as output:
        for path in files(args.root):
            if Path(path).suffix not in SUFFIXES:
                continue
            text = (args.root / path).read_text()
            original = text.splitlines()
            if path.endswith(".proto"):
                text = re.sub(r"\breserved\s+[^;]+;", lambda m: "\n" * m[0].count("\n"), text)
            if not any(check.search(text) for check in checks):
                continue
            for group, pattern in retained:
                if applies(group, path):
                    text = pattern.sub(lambda m: "\n" * m[0].count("\n"), text)
            for lineno, line in enumerate(text.splitlines(), 1):
                if any(check.search(line) for check in checks):
                    print(f"{path}:{lineno}:{original[lineno - 1]}", file=output)
                    results[path] = results.get(path, 0) + 1
    (args.out / "counts.json").write_text(json.dumps(results, indent=2) + "\n")
    print(f"{sum(results.values())} lines across {len(results)} files for review")


if __name__ == "__main__":
    main()
