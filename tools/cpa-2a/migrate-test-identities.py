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

"""Migrate legacy constructors within explicitly reviewed Rust test ranges."""

import argparse
from collections import defaultdict
from pathlib import Path
import re
import subprocess


TEST_HELPERS = {
    "CoordinatorProcessId": ("novarocks_cluster_types", "coordinator_process_id"),
    "WorkerProcessId": ("novarocks_cluster_types", "worker_process_id"),
    "DomainWorkerProcessId": ("novarocks_cluster_types", "worker_process_id"),
    "TaskOperationId": ("novarocks_execution_types", "task_operation_id"),
}
DEFINITION_SOURCES = {
    "novarocks_cluster_types": Path("novarocks/cluster/types/src"),
    "novarocks_execution_types": Path("novarocks/execution/types/src"),
}
REFERENCE = re.compile(
    r"(?<!\w)(?:\w+::)*(?P<name>" + "|".join(TEST_HELPERS) + r")::new_v7\b"
)


def reviewed_range(value):
    match = re.fullmatch(r"(.+\.rs):([1-9]\d*)(?:-([1-9]\d*))?", value)
    if not match:
        raise argparse.ArgumentTypeError("expected a Rust path and a line or range")
    start = int(match[2])
    end = int(match[3]) if match[3] else start
    if end < start:
        raise argparse.ArgumentTypeError("range ends before its start")
    return Path(match[1]), start, end


def migrate(source, lines, relative_path):
    def replace(match):
        package, helper = TEST_HELPERS[match["name"]]
        owner = "crate" if DEFINITION_SOURCES[package] in relative_path.parents else package
        return f"{owner}::testkit::{helper}"

    source_lines = source.splitlines(keepends=True)
    if max(lines) > len(source_lines):
        raise ValueError(f"{relative_path}: test range exceeds the file")
    for line in sorted(lines):
        original = source_lines[line - 1]
        source_lines[line - 1], count = REFERENCE.subn(replace, original)
        if count:
            print(f"{relative_path}:{line}: migrated {count} test reference(s)")
    return "".join(source_lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-range", required=True, action="append", type=reviewed_range,
                        metavar="PATH:LINE[-END]")
    parser.add_argument("--apply", action="store_true", help="Write the reported edits")
    args = parser.parse_args()
    root = Path(subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"], text=True
    ).strip())
    ranges = defaultdict(set)
    for path, start, end in args.test_range:
        path = (root / path).resolve().relative_to(root)
        ranges[path].update(range(start, end + 1))

    updates = []
    for path, lines in sorted(ranges.items()):
        source_path = root / path
        original = source_path.read_text()
        revised = migrate(original, lines, path)
        if revised != original:
            updates.append((source_path, revised))
    if args.apply:
        for path, source in updates:
            path.write_text(source)


if __name__ == "__main__":
    main()
