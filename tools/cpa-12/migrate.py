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

"""Replay the CPA-12 source migration and record its application."""

import argparse
from collections import Counter, defaultdict
from functools import lru_cache
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
import tempfile
import tomllib

MAPPING_DIR = Path(__file__).resolve().parent
HISTORICAL = ("vendor/", "docs/adr/", "docs/workbench/workflow/archive/", ".codex/handoffs/")
HISTORICAL_RECEIPTS = {"docs/guides/development/tst-g2-validation-status.md"}
RELATIVE_REFERENCE = re.compile(r"/?(?:\.\./)+[\w.@+-]+(?:/[\w.@+-]+)*")
RUST_PATH_ATTRIBUTE = re.compile(r'(#\[path\s*=\s*")([^"]+)("\])')
RUST_CODE_TOKEN = re.compile(
    r'//[^\n]*|/\*|(?<!\w)(?:[bc])?r(?P<hashes>#{0,255})".*?"(?P=hashes)'
    r'|"(?:\\.|[^"\\])*"|\'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^\'\\\n])\''
    r'|(?P<identifier>\b[A-Za-z_]\w*\b)',
    re.DOTALL,
)
RUST_COMMENT_DELIMITER = re.compile(r"/\*|\*/")
HISTORICAL_ADR_NAME = r"ADR-[0-9]{4}(?:-[A-Za-z0-9_-]+)+"
SQL_OBSERVATION_DIRECTIVE = r'(?:@|["\'])native_observation_attempts(?![A-Za-z0-9_])'
SQL_PARTITION_ALGORITHM_DIRECTIVE = re.compile(
    r"-- @result_contains=algorithm=novarocks\.native-"
    r"(?:exchange\.v[12]|bucket-crc32\.v1|hierarchical\.v1|variant(?:-grouping)?\.v1)"
)
DEPLOYMENT_SPELLINGS = (
    r"(?:\b|(?<=\\n))(?:novarocks\.(?:native\.|runtime\.native-ingress\.)[a-z0-9.-]*"
    r"|novarocks\.effective\.native-domain\b|NOVAROCKS_NATIVE_SHARED_SECRET\b)"
    r"|\bnovarocks/native-environment/v1\b"
    r"|\bnovarocks/native-trust/(?:jwt-hs256-key|automatic-tls-key)/v1\b"
)
PACKAGE_REFERENCE_CORRECTIONS = {
    "AGENTS.md": {
        "`logical-execution-protocol`": "`logical-execution`",
        "`native-trust`": "`rpc-trust`",
        "`worker-protocol`": "`worker-decisions`",
        "`physical-plan/src/node_roots.rs`": "`novarocks/execution/physical-plan/src/node_roots.rs`",
    },
    "docs/guides/architecture/application-domains.md": {
        "`mv-application/src/process_runtime.rs`": "`novarocks/maintenance/mv/src/process_runtime.rs`",
    },
    "tools/ci/README.md": {"native-trust's": "rpc-trust's"},
    "tools/ci/tests/verification-select-test.py": {
        "domain_intersects('novarocks/query/statements',['novarocks/*-application/src/**'])":
            "domain_intersects('novarocks/execution/plan-codec',['novarocks/*-codec/src/**'])",
        "domain_intersects('novarocks/execution/kernel',['novarocks/*-application/src/**'])":
            "domain_intersects('novarocks/execution/kernel',['novarocks/*-codec/src/**'])",
    },
}


def git(*args):
    return subprocess.check_output(["git", *args])


def tracked_files():
    return [PurePosixPath(os.fsdecode(path)) for path in git("ls-files", "-z").split(b"\0") if path]


def package_rows():
    rows = json.loads((MAPPING_DIR / "package-map.json").read_text())
    manifests = {row["old_manifest"] for row in rows}
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]))
    root = Path(metadata["workspace_root"])
    members = set(metadata["workspace_members"])
    for package in metadata["packages"]:
        if package["id"] not in members:
            continue
        manifest = Path(package["manifest_path"]).relative_to(root).as_posix()
        if manifest not in manifests:
            # An in-flight branch can add an unrelated workspace member.
            name = package["name"]
            rows.append({"old_manifest": manifest, "new_manifest": manifest,
                         "old_package": name, "new_package": name})
    for key in ("new_manifest", "new_package"):
        if len(rows) != len({row[key] for row in rows}):
            raise ValueError(f"Multiple packages map to the same {key}")
    return rows


def alternation(keys):
    groups = defaultdict(list)
    for key in keys:
        groups[key[0]].append(key[1:])
    return "|".join(re.escape(initial) + "(?:" + "|".join(
        re.escape(tail) for tail in sorted(tails, key=lambda tail: (-len(tail), tail))
    ) + ")" for initial, tails in sorted(groups.items()))


def active(path):
    name = str(path)
    return not (name.startswith(HISTORICAL) or name in HISTORICAL_RECEIPTS
                or path.is_relative_to("tools/cpa-12"))


def keep_sql_testkit_coverage(contents, path):
    """Split the old SQL impact domain between its original owners."""
    if path == PurePosixPath("tests/sql/correctness/README.md"):
        old = "`novarocks/sql/planner/**`"
        return contents.replace(old, f"{old}<br>`novarocks/sql/testkit/**`")
    declaration = (path.is_relative_to("tests/system-test-runner") and path.suffix == ".rs"
                   or path.is_relative_to("tests/sql/correctness") and path.name == "suite.toml")
    if not declaration:
        return contents
    old = '"novarocks/sql/planner/**"'
    keep = '"novarocks/sql/testkit/**"'
    lines = []
    for line in contents.splitlines(keepends=True):
        if line.lstrip().startswith(old + ",") and line.rstrip().endswith(old + ","):
            indent = line[:len(line) - len(line.lstrip())]
            line += f"{indent}{keep},\n"
        elif line.lstrip().startswith(old + ".into(),"):
            indent = line[:len(line) - len(line.lstrip())]
            line += f"{indent}{keep}.into(),\n"
        else:
            line = line.replace(old, f"{old}, {keep}")
        lines.append(line)
    return "".join(lines)


def replace_paths(files, destinations):
    """Stage all moved files before filling destinations, including nested moves."""
    moves = [(old, destinations[old]) for old in files if old != destinations[old]]
    stage = Path(tempfile.mkdtemp(prefix=".cpa-12-move-", dir="."))
    (stage / "paths.json").write_text(json.dumps([[str(old), str(new)] for old, new in moves]))
    for index, (old, _) in enumerate(moves):
        Path(old).replace(stage / str(index))
    for index, (_, new) in enumerate(moves):
        target = Path(new)
        target.parent.mkdir(parents=True, exist_ok=True)
        (stage / str(index)).replace(target)
    (stage / "paths.json").unlink()
    stage.rmdir()
    for parent in sorted({parent for old, _ in moves for parent in old.parents if parent.parts},
                         key=lambda path: -len(path.parts)):
        if Path(parent).is_dir() and not any(Path(parent).iterdir()):
            Path(parent).rmdir()


def check_destinations(destinations, check_disk=True):
    targets = set(destinations.values())
    if len(targets) != len(destinations):
        raise ValueError("Multiple tracked paths map to the same target")
    moving = {path for path, target in destinations.items() if path != target}
    for source, target in destinations.items():
        if any(parent in targets for parent in target.parents):
            raise ValueError(f"File blocks parent directory of {target}")
        if check_disk and source != target:
            if any(Path(parent).is_symlink() for parent in target.parents):
                raise ValueError(f"A symlink blocks safe relocation of {target}")
        if check_disk and source != target and os.path.lexists(target) and target not in moving:
            raise ValueError(f"Target already exists: {target}")
    if check_disk:
        if missing := sorted(path for path in moving if not os.path.lexists(path)):
            raise ValueError(f"Tracked input is missing: {missing[0]}")


def rewrite_files(files, rewrite, *, preview=False):
    changes = {}
    for path in sorted(files):
        source = Path(path)
        if not source.is_file() or source.is_symlink() or not active(path):
            continue
        original = source.read_bytes()
        if b"\0" in original:
            continue
        try:
            contents = original.decode("utf-8")
        except UnicodeDecodeError:
            continue
        updated = rewrite(contents, path)
        if not preview and contents != updated:
            changes[source] = updated
    for path, contents in changes.items():
        path.write_bytes(contents.encode("utf-8"))


def refresh_lockfile():
    lockfile = Path("Cargo.lock")
    mapped = lockfile.read_text()

    def external_packages(contents):
        return {
            (item["name"], item["version"], item["source"]): item
            for item in tomllib.loads(contents)["package"] if "source" in item
        }

    try:
        subprocess.run(["cargo", "update", "--workspace", "--offline"], check=True)
        if external_packages(mapped) != external_packages(lockfile.read_text()):
            raise ValueError("The Cargo refresh changed external lockfile entries")
    except (subprocess.CalledProcessError, ValueError):
        lockfile.write_text(mapped)
        raise


class PackageMigration:
    def __init__(self, rows, files):
        self.files = set(files)
        self.directories = {
            PurePosixPath(row["old_manifest"]).parent: PurePosixPath(row["new_manifest"]).parent
            for row in rows
        }
        self.packages = {
            row["old_package"]: row["new_package"]
            for row in rows if row["old_package"] != row["new_package"]
        }
        self.names = re.compile(r"(?<![\w-])(" + alternation(self.packages) + r")(?![\w-])")
        libraries = {old.replace("-", "_"): new.replace("-", "_") for old, new in self.packages.items()}
        self.libraries = libraries
        self.rust_names = re.compile(r"(?<!\w)(" + alternation(libraries) + r")(?!\w)")
        roots = {str(source) for source, target in self.directories.items() if source != target}
        # Include unchanged nested package roots in the same match.
        roots.update(str(directory) for directory in self.directories
                     if any(str(parent) in roots for parent in directory.parents))
        root_paths = r"(?<![\w.~-])(?P<package_root>" + alternation(roots) + r")(?=$|[^\w-])"
        self.references = re.compile(
            f"(?P<deployment>{DEPLOYMENT_SPELLINGS})|{RELATIVE_REFERENCE.pattern}|{root_paths}",
            flags=re.MULTILINE,
        )
        self.known = self.files | {parent for path in files for parent in path.parents}
        self.reference_counts = Counter()

    def owner(self, path):
        return next((parent for parent in (path, *path.parents) if parent in self.directories),
                    PurePosixPath("."))

    def target(self, path):
        owner = self.owner(path)
        return self.directories.get(owner, owner) / path.relative_to(owner)

    def rewrite(self, contents, source, destination):
        # Match repository paths and relative references together so neither can
        # be interpreted a second time after it has already been relocated.
        contents = self.references.sub(
            lambda match: self.path_reference(match, contents, source, destination), contents)
        contents = self.names.sub(lambda match: self.spelling(match, self.packages), contents)
        contents = self.rust_names.sub(lambda match: self.spelling(match, self.libraries), contents)
        for old, new in PACKAGE_REFERENCE_CORRECTIONS.get(str(source), {}).items():
            count = contents.count(old)
            if count:
                self.reference_counts[old] += count
                contents = contents.replace(old, new)
        return keep_sql_testkit_coverage(contents, source)

    def spelling(self, match, replacements):
        old = match[0]
        self.reference_counts[old] += 1
        return replacements[old]

    def path_reference(self, match, contents, source, destination):
        old = match[0]
        if match.lastgroup == "deployment":
            return old
        if match.lastgroup == "package_root":
            new = str(self.target(PurePosixPath(old)))
        else:
            new = self.relative_reference(old, contents, match.start(), source, destination)
        if old != new:
            self.reference_counts[old] += 1
        return new

    def relative_reference(self, old, contents, offset, source, destination):
        source_dir = source.parent
        target_dir = destination.parent
        if source.suffix == ".rs":
            prefix = contents[max(0, offset - 180):offset]
            if re.search(r'CARGO_MANIFEST_DIR"\)\s*(?:,\s*|\)\s*\.join\(\s*)"$', prefix):
                source_dir = self.owner(source)
                target_dir = self.directories.get(source_dir, source_dir)
        candidate = PurePosixPath(posixpath.normpath(str(source_dir / old.lstrip("/"))))
        if candidate not in self.known:
            return old
        target = self.target(candidate)
        if source_dir == target_dir and candidate == target:
            return old
        prefix = "/" if old.startswith("/") else ""
        return prefix + posixpath.relpath(target, target_dir)

    def apply(self, rows, preview):
        for row in rows:
            manifest = row["old_manifest"]
            package = tomllib.loads(Path(manifest).read_text())["package"]
            if package["name"] != row["old_package"]:
                raise ValueError(f'{manifest}: expected {row["old_package"]}, found {package["name"]}')
        destinations = {path: self.target(path) for path in self.files}
        check_destinations(destinations)
        if not preview:
            rewrite_files(destinations, lambda contents, path: self.rewrite(contents, path, destinations[path]))
            replace_paths(sorted(self.files), destinations)
            refresh_lockfile()
        report = {
            "paths": {str(old): str(new) for old, new in sorted(destinations.items()) if old != new},
            "reference_counts": dict(sorted(self.reference_counts.items())),
        }
        return report, list(destinations.values())


class VocabularyMigration:
    def __init__(self, table, files):
        self.table = table
        self.files = set(files)
        self.counts = Counter()
        self.reference_counts = Counter()
        self.path_counts = Counter()
        self.paths = {PurePosixPath(row["old"]): PurePosixPath(row["new"]) for row in table["paths"]}
        self.directories = {
            PurePosixPath("novarocks/server/frontend/src/native"):
                PurePosixPath("novarocks/server/frontend/src/rpc"),
            PurePosixPath("novarocks/query/statements/src/coordination/executor/native"):
                PurePosixPath("novarocks/query/statements/src/coordination/executor/backend"),
        }
        self.global_rows = {}
        self.scoped_rows = defaultdict(dict)
        self.rust_rows = defaultdict(dict)
        self.sql_result_rows = defaultdict(dict)
        for index, row in enumerate(table["renames"]):
            old = row["old"]
            if row.get("match") == "sql-result-directive":
                for path in row["paths"]:
                    self.sql_result_rows[path][old] = index
                continue
            if row.get("match") == "rust-code":
                for path in row["paths"]:
                    self.rust_rows[path][old] = index
                continue
            indexes = [self.scoped_rows[path] for path in row.get("paths", [])] or [self.global_rows]
            for lookup in indexes:
                if old in lookup and table["renames"][lookup[old]]["new"] != row["new"]:
                    raise ValueError(f"Conflicting vocabulary replacements for {old!r}")
                lookup[old] = index
        self.historical = tuple(table.get("historical_prefixes", ()))
        self.generic_prefixes = tuple(table.get("generic_tool_prefixes", ()))
        self.generic_files = set(table.get("generic_tool_files", ()))
        self.retained = defaultdict(dict)
        for row in table["retained"]:
            for path in row.get("paths", []):
                self.retained[path][row["old"]] = row
        self.path_references = {str(old): str(new) for old, new in self.paths.items()}
        self.path_references.update({f"{old}/": f"{new}/" for old, new in self.directories.items()})
        self.path_pattern = re.compile(r"(?<![A-Za-z0-9_.-])(?:" + alternation(self.path_references) + r")")

    @lru_cache(maxsize=256)
    def pattern(self, literal, tokens):
        parts = [
            f"(?P<historical>{HISTORICAL_ADR_NAME})",
            f"(?P<directive>{SQL_OBSERVATION_DIRECTIVE})",
            f"(?P<deployment>{DEPLOYMENT_SPELLINGS})",
        ]
        preserved = self.table.get("preserved_string_keys", {})
        if preserved:
            keys = alternation(preserved)
            parts.append(f"(?P<preserved>[\"'](?:{keys})[\"'])")
        groups = defaultdict(list)
        for old in literal:
            groups[old[0].isascii() and (old[0].isalnum() or old[0] == "_"),
                   old[-1].isascii() and (old[-1].isalnum() or old[-1] == "_")].append(old)
        for (left, right), keys in sorted(groups.items(), key=lambda group: max(
                len(key) for key in group[1]), reverse=True):
            left_boundary = r"(?<![A-Za-z0-9_])" if left else ""
            right_boundary = r"(?![A-Za-z0-9_])" if right else ""
            parts.append(left_boundary + "(?:" + alternation(keys) + ")" + right_boundary)
        if tokens:
            parts.append(r"(?<![A-Za-z0-9_])(?:" + alternation(tokens) + r")(?![A-Za-z0-9_])")
        return re.compile("|".join(parts)) if parts else None

    def rewrite(self, contents, path):
        name = str(path)
        if name.startswith(self.historical):
            return contents
        if path.suffix in self.table.get("preserved_fixture_suffixes", {}):
            if rows := self.sql_result_rows.get(name):
                return self.rewrite_sql_result_directives(contents, rows)
            return contents
        if "native" not in contents.lower():
            return contents
        def replace_path(match):
            before = match[0]
            after = self.path_references[before]
            self.reference_counts[before] += 1
            self.count_path_tokens(before, after, path)
            return after

        contents = self.path_pattern.sub(replace_path, contents)
        if path.suffix == ".rs":
            contents = RUST_PATH_ATTRIBUTE.sub(lambda match: self.rust_path(match, path), contents)
        scoped = self.scoped_rows.get(name, {})
        global_rows = {} if name in self.generic_files or name.startswith(self.generic_prefixes) else self.global_rows
        rows = global_rows | scoped
        for word in self.retained.get(name, {}):
            if word not in scoped:
                rows.pop(word, None)
        literals = tuple(sorted(old for old, index in rows.items()
                                if self.table["renames"][index].get("match") == "literal"))
        tokens = tuple(sorted(rows.keys() - set(literals)))
        pattern = self.pattern(literals, tokens)

        def replace(match):
            if match.lastgroup in {"historical", "preserved", "directive", "deployment"}:
                return match[0]
            index = rows[match[0]]
            self.counts[index] += 1
            return self.table["renames"][index]["new"]

        rewritten = pattern.sub(replace, contents) if pattern else contents
        if rust_rows := self.rust_rows.get(name):
            return self.rewrite_rust_code(rewritten, rust_rows)
        return rewritten

    def rewrite_sql_result_directives(self, contents, rows):
        lines = []
        for line in contents.splitlines(keepends=True):
            directive = line.rstrip("\r\n")
            if (index := rows.get(directive)) is not None:
                self.counts[index] += 1
                line = self.table["renames"][index]["new"] + line[len(directive):]
            lines.append(line)
        return "".join(lines)

    def rewrite_rust_code(self, contents, rows):
        pieces = []
        cursor = 0
        position = 0
        while token := RUST_CODE_TOKEN.search(contents, position):
            position = token.end()
            if token[0] == "/*":
                depth = 1
                for delimiter in RUST_COMMENT_DELIMITER.finditer(contents, token.end()):
                    depth += 1 if delimiter[0] == "/*" else -1
                    if depth == 0:
                        position = delimiter.end()
                        break
                else:
                    position = len(contents)
                continue
            if (index := rows.get(token["identifier"])) is not None:
                pieces.extend([contents[cursor:token.start()], self.table["renames"][index]["new"]])
                self.counts[index] += 1
                cursor = token.end()
        pieces.append(contents[cursor:])
        return "".join(pieces)

    def count_path_tokens(self, before, after, document):
        scoped = self.scoped_rows.get(str(document), {})
        for old, new in zip(reversed(PurePosixPath(before).parts), reversed(PurePosixPath(after).parts)):
            old_token = old.partition(".")[0]
            new_token = new.partition(".")[0]
            if old_token == new_token:
                continue
            index = scoped.get(old_token, self.global_rows.get(old_token))
            if index is not None and self.table["renames"][index]["new"] == new_token:
                self.path_counts[index] += 1

    def rust_path(self, match, path):
        original = PurePosixPath(posixpath.normpath(str(path.parent / match[2])))
        if original not in self.files:
            return match[0]
        target = self.target(original)
        parent = self.target(path).parent
        reference = posixpath.relpath(target, parent)
        if reference != match[2]:
            self.reference_counts[f"{path}:{match[2]}"] += 1
            self.count_path_tokens(match[2], reference, path)
        return match[1] + reference + match[3]

    def target(self, path):
        if path in self.paths:
            return self.paths[path]
        for old, new in self.directories.items():
            if path.is_relative_to(old):
                return new / path.relative_to(old)
        return path

    def apply(self, preview, check_disk):
        destinations = {path: self.target(path) for path in self.files}
        check_destinations(destinations, check_disk)
        if check_disk:
            rewrite_files(destinations, self.rewrite, preview=preview)
        if not preview:
            replace_paths(sorted(self.files), destinations)
        return {
            "renames": [dict(row, applications=self.counts[index] + self.path_counts[index],
                             path_applications=self.path_counts[index])
                        for index, row in enumerate(self.table["renames"])],
            "paths": [dict(row, moved=PurePosixPath(row["old"]) in self.files)
                      for row in self.table["paths"]],
            "path_reference_counts": dict(sorted(self.reference_counts.items())),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", default="both", choices=("packages", "vocabulary", "both"))
    parser.add_argument("--preview", action="store_true")
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    path = args.report.resolve()
    os.chdir(os.fsdecode(git("rev-parse", "--show-toplevel").rstrip(b"\n")))
    with path.open("x", encoding="utf-8") as report:
        files = tracked_files()
        results = {}
        if args.stage != "vocabulary":
            rows = package_rows()
            results["packages"], files = PackageMigration(rows, files).apply(rows, args.preview)
        if args.stage != "packages":
            table = json.loads((MAPPING_DIR / "vocabulary-map.json").read_text())
            results["vocabulary"] = VocabularyMigration(table, files).apply(
                args.preview, check_disk=not args.preview or args.stage == "vocabulary")
        json.dump(results if args.stage == "both" else results[args.stage], report, indent=2)
        report.write("\n")


if __name__ == "__main__":
    main()
