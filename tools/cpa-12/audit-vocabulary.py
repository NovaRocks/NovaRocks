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

"""Record remaining vocabulary against the CPA-12 migration decisions."""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path, PurePosixPath
import re

from migrate import (
    DEPLOYMENT_SPELLINGS,
    MAPPING_DIR,
    SQL_PARTITION_ALGORITHM_DIRECTIVE,
    VocabularyMigration,
    active,
    git,
)

CANDIDATE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:-[A-Za-z0-9_]+)*")
NATIVE = re.compile(r"(?<![A-Za-z])native", re.IGNORECASE)
EMBEDDED_NATIVE = re.compile(r"(?<=[a-z0-9])Native(?=[A-Z0-9]|$)")
UPSTREAM_NATIVE = re.compile(r"(?:\b[A-Z][A-Za-z0-9_]*|>)::Native\b|ArrowPrimitiveType<Native\b|\$native\b")
CONFIGURATION_TOKENS = {"native_trust", "native_ingress", "NOVAROCKS_NATIVE_SHARED_SECRET"}
DEPLOYMENT = re.compile(DEPLOYMENT_SPELLINGS)
ADAPTER_IDENTITIES = {"native-adapter", "novarocks-native-adapter", "novarocks_native_adapter"}
GENERIC_CONTEXTS = (
    (
        re.compile(r"\bnative (?:Linux|Ubuntu|macOS|OS|toolchain|Rust|library|libraries|build dependencies)\b", re.I),
        "Operating-system and language-toolchain terminology.",
    ),
    (
        re.compile(r"\bfs\.native-s3\.enabled\b"),
        "Trino catalog property defined by the external catalog dialect.",
    ),
    (
        re.compile(r"\bfe\.native\.example\b"),
        "Test hostname in the deployment parser fixture.",
    ),
)


def remaining(file, table, historical, generic, retained, reviewed):
    name = str(file)
    if not active(file) or name.startswith(historical):
        return
    path = Path(file)
    if path.is_symlink() or not path.is_file():
        return
    try:
        contents = path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return
    fixture = table.get("preserved_fixture_suffixes", {}).get(file.suffix)
    protected = table.get("preserved_string_keys", {})
    generic_file = name in generic[0] or name.startswith(generic[1])
    for number, line in enumerate(contents.splitlines(), 1):
        for match in CANDIDATE.finditer(line):
            word = match[0]
            if not (NATIVE.search(word) or EMBEDDED_NATIVE.search(word)):
                continue
            category, reason = classify(
                word, line, match, file, fixture, protected, generic_file, retained[name])
            if category == "review":
                for row in reviewed[name].get(word, ()):
                    if row["context"] in line:
                        category, reason = row["category"], row["reason"]
                        break
            yield {"path": name, "line": number, "token": word, "category": category, "reason": reason}


def classify(word, line, match, file, fixture, protected, generic_file, retained):
    if fixture:
        if file.suffix == ".sql" and SQL_PARTITION_ALGORITHM_DIRECTIVE.fullmatch(line):
            return "review", "The SQL assertion must use the mapped partition algorithm name."
        return "fixture", fixture
    if row := retained.get(word):
        return row["category"], row["reason"]
    if word in ADAPTER_IDENTITIES:
        return "exception", "CPA-10 owns the remaining adapter package and crate identity."
    if file.name.endswith(".toml.example") and word in CONFIGURATION_TOKENS:
        return "exception", "Deployment examples retain the existing runtime configuration schema."
    if any(item.start() <= match.start() < item.end() for item in DEPLOYMENT.finditer(line)):
        return "exception", "The role deployment contract owns these keys and the deployment ID domain."
    for key, reason in protected.items():
        if word in key and re.search(r'["\'@]' + re.escape(key) + r"\b", line):
            return "evidence", reason
    if re.fullmatch(r"ADR-[0-9]{4}(?:-[A-Za-z0-9_-]+)+", word):
        return "historical", "The ADR keeps its original filename."
    if generic_file:
        return "generic", "The existing test or operating-system tool owns this vocabulary."
    for pattern, reason in GENERIC_CONTEXTS:
        if any(item.start() <= match.start() < item.end() for item in pattern.finditer(line)):
            return "generic", reason
    arrow_source = "scalar" in file.parts or file.is_relative_to("novarocks/execution")
    raw_carrier = file.is_relative_to("novarocks/constant-contract") or file.name == "literal_run.rs"
    if (arrow_source or raw_carrier) and any(
            item.start() <= match.start() < item.end() for item in UPSTREAM_NATIVE.finditer(line)):
        return "generic", "The Arrow implementation supplies a native Rust representation."
    return "review", "No retained occurrence was registered by the mapping."


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--mapping", type=Path, default=MAPPING_DIR / "vocabulary-map.json")
    parser.add_argument("--review-ledger", type=Path, help="Override the context-specific retention ledger.")
    parser.add_argument("--check", action="store_true", help="Fail if an occurrence still needs review.")
    args = parser.parse_args()
    output = args.report.resolve()
    mapping = args.mapping.resolve()
    reviewed = defaultdict(lambda: defaultdict(list))
    review_ledger = args.review_ledger
    if review_ledger is None and (MAPPING_DIR / "vocabulary-retentions.json").is_file():
        review_ledger = MAPPING_DIR / "vocabulary-retentions.json"
    if review_ledger:
        for row in json.loads(review_ledger.read_text()):
            if not row["context"] or not row["reason"] or row["category"] not in {
                "generic", "exception", "historical", "evidence", "fixture",
            }:
                raise ValueError(f"Invalid retained occurrence: {row}")
            reviewed[row["path"]][row["token"]].append(row)
    os.chdir(os.fsdecode(git("rev-parse", "--show-toplevel").rstrip(b"\n")))
    files = {
        PurePosixPath(os.fsdecode(name))
        for name in git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split(b"\0")
        if name
    }
    table = json.loads(mapping.read_text())
    migration = VocabularyMigration(table, files)
    kept = defaultdict(dict)
    for row in table["retained"]:
        for name in row["paths"]:
            kept[str(migration.target(PurePosixPath(name)))][row["old"]] = row
    historical = tuple(table["historical_prefixes"])
    generic = set(table["generic_tool_files"]), tuple(table["generic_tool_prefixes"])
    rows = [
        item for file in sorted(files)
        for item in remaining(file, table, historical, generic, kept, reviewed)
    ]
    totals = dict(sorted(Counter(item["category"] for item in rows).items()))
    with output.open("x", encoding="utf-8") as report:
        json.dump({"totals": totals, "occurrences": rows}, report, indent=2)
        report.write("\n")
    print(json.dumps(totals))
    if args.check and totals.get("review"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
