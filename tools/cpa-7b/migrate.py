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

"""Replay the same-release naming migration on an unmigrated source tree."""

import argparse
from collections import Counter
from fnmatch import fnmatchcase
import json
import os
from pathlib import Path
import re
import shutil
import tempfile

DOMAINS = ("control", "connector", "operator")
SKIP = {".git", "target", "vendor", "logs", "reports", "node_modules", "__pycache__",
        "docs/adr", "docs/blog", "docs/workflow", "docs/testing",
        "tools/cpa-2a", "tools/cpa-2c", "tools/cpa-12", "tools/cpa-7b",
        "novarocks/maintenance/mv/idl", "docker/iceberg-rest/runtime"}
SUFFIXES = {".rs", ".proto", ".md", ".py", ".toml", ".sh", ".json", ".sql",
            ".result", ".yaml", ".yml", ".txt", ".scala", ".java"}


def files(root):
    for directory, dirs, names in os.walk(root):
        here = Path(directory)
        dirs[:] = sorted(d for d in dirs if d not in SKIP and
                         (here / d).relative_to(root).as_posix() not in SKIP and
                         not (here / d).is_symlink() and not d.startswith("."))
        for name in sorted(names):
            if name == ".git":
                continue
            path = here / name
            if not path.is_symlink() and path.is_file():
                yield path.relative_to(root).as_posix()


def source(root, path):
    name = root / path
    if name.is_symlink() or not name.is_file():
        return ""
    return re.sub(r'//[^\n]*|/\*.*?\*/|"(?:\\.|[^"\\])*"', " ", name.read_text(), flags=re.S)


def preflight(root):
    read = "novarocks/connector/api/src/connector/read_stack/"
    pipeline = "novarocks/execution/kernel/src/exec/pipeline/"
    exports = source(root, read + "mod.rs")
    old, new = read + "split_source.rs", read + "split_enumerator.rs"
    checks = {}

    def probe(label, text, before, after):
        a, b = (bool(re.search(pattern, text)) for pattern in (before, after))
        checks[label] = "mixed" if a == b else "original" if a else "migrated"

    probe("identity", source(root, "novarocks/execution/types/src/identity.rs"),
          r"\bstruct\s+ParticipationRef\b", r"\bstruct\s+NodeExecutionRef\b")
    probe("runtime", source(root, read + "runtime/mod.rs"),
          r"\btrait\s+ConnectorReadSplitSource\b", r"\btrait\s+ConnectorSplitSource\b")
    probe("enumerator", source(root, old) + "\n" + source(root, new),
          r"\btrait\s+ConnectorSplitSource\b", r"\btrait\s+ConnectorSplitEnumerator\b")
    probe("module", exports, r"\bmod\s+split_source\s*;", r"\bmod\s+split_enumerator\s*;")
    probe("runtime export", exports, r"pub\s+use\s+runtime::\{[^}]*\bConnectorReadSplitSource\b",
          r"pub\s+use\s+runtime::\{[^}]*\bConnectorSplitSource\b")
    probe("enumerator export", exports, r"pub\s+use\s+split_source::\{[^}]*\bConnectorSplitSource\b",
          r"pub\s+use\s+split_enumerator::\{[^}]*\bConnectorSplitEnumerator\b")
    probe("factory", source(root, pipeline + "pipeline.rs"),
          r"\bstruct\s+Pipeline\b", r"\bstruct\s+DriverFactory\b")
    probe("driver", source(root, pipeline + "driver.rs"),
          r"\bstruct\s+PipelineDriver\b", r"\bstruct\s+Driver\b")
    for state, path in [("original", old), ("migrated", new)]:
        if (root / path).is_file() != (checks["enumerator"] == state):
            checks["enumerator path"] = "mixed"
    if set(checks.values()) == {"migrated"}:
        raise ValueError("already migrated; skip replay")
    if set(checks.values()) != {"original"}:
        raise ValueError(f"mixed or unknown definitions: {checks}")
    proto = source(root, "idl/novarocks/service.proto")
    missing = [name for name, pattern in (
        ("GetFinalParticipationInfo", r"\bservice\s+NovaRocksGrpc\s*\{[^{}]*\brpc\s+GetFinalParticipationInfo\s*\("),
        ("creation_header #3", r"\bmessage\s+ApplyTaskOperationsRequest\s*\{[^{}]*\bParticipationCreationHeader\s+creation_header\s*=\s*3\s*;"),
    ) if not re.search(pattern, proto)]
    if missing:
        raise ValueError("CPA-7 protocol mismatch: " + ", ".join(missing))
    return checks


def unique(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate key: {key}")
        result[key] = value
    return result


def load(domain):
    return json.loads((Path(__file__).parent / "maps" / f"{domain}.json").read_text(),
                      object_pairs_hook=unique)


def applies(group, path):
    return (any(fnmatchcase(path, p) for p in group["paths"])
            and not any(fnmatchcase(path, p) for p in group.get("exclude", [])))


def rules(maps):
    for domain, table in maps.items():
        for i, group in enumerate(table["groups"]):
            name = f"{domain}/{i}: {group['reason']}"
            for kind, rank in [("words", 2), ("roots", 1), ("regex", 3), ("keep", 100)]:
                entries = group.get(kind, {})
                if not entries:
                    continue
                if kind in ("words", "roots"):
                    alternatives = "|".join(map(re.escape, sorted(entries, key=len, reverse=True)))
                    if kind == "words":
                        pattern = r"\b(?:" + alternatives + r")\b"
                    else:
                        # CamelCase roots start at a capital. Lowercase and
                        # screaming snake case require a component boundary.
                        parts = []
                        for key in sorted(entries, key=len, reverse=True):
                            prefix = "" if key[0].isupper() and not key.isupper() else r"(?<![A-Za-z0-9])"
                            suffix = r"(?![a-z0-9])" if not key.isupper() else r"(?![A-Za-z0-9])"
                            parts.append(prefix + re.escape(key) + suffix)
                        pattern = "|".join(parts)
                    yield group, name, rank, re.compile(pattern, re.ASCII), entries
                else:
                    for key in entries:
                        yield group, name, rank, re.compile(key, re.ASCII), (
                            None if kind == "keep" else entries[key])


def rewrite(path, text, compiled, counts):
    candidates = []
    if path.endswith(".rs") and "provider" in text:
        # Opaque fixtures and digest components are inputs, not prose.
        for match in re.finditer(r'\bb"(?:[^"\\\n]|\\.)*"', text):
            if "provider" in match[0]:
                candidates.append((100, *match.span(), None, "opaque bytes"))
    if path.endswith(".proto"):
        for match in re.finditer(r"\breserved\s+[^;]+;", text):
            candidates.append((100, *match.span(), None, "reserved"))
    active = {}
    for group, name, rank, pattern, replacement in compiled:
        if name not in active:
            active[name] = applies(group, path) and (
                not group.get("contains") or any(s in text for s in group["contains"]))
        if not active[name]:
            continue
        for match in pattern.finditer(text):
            start, end = match.span()
            if end == start:
                raise ValueError(f"empty match in {name}")
            value = replacement
            if isinstance(value, dict):
                value = value[match[0]]
            elif value is not None:
                value = match.expand(value)
            if value in ("node_execution", "node_executions") and path.endswith(".rs"):
                # Prose at a line break or beside punctuation. Keep metric
                # labels, field names, interpolation and code references exact.
                prefix = text[text.rfind("\n", 0, start) + 1:start]
                if (prefix.endswith((" ", "/")) and not text.startswith(("_", "-", "="), end)
                        and (prefix.lstrip().startswith("//")
                             or (prefix.count('"') % 2 and " " in prefix.rsplit('"', 1)[1]))):
                    value = value.replace("_", " ")
            candidates.append((rank, start, end, value, name))

    # Check competing edits against offsets in the original input only.
    chosen = {}
    occupied = {}
    for rank, start, end, value, name in sorted(candidates, key=lambda c: -c[0]):
        overlap = {occupied[x] for x in range(start, end) if x in occupied}
        if overlap:
            for pos in overlap:
                old_rank, stop, previous, owner = chosen[pos]
                if rank == old_rank and rank != 100 and (pos, stop, previous) != (start, end, value):
                    line = text.count("\n", 0, start) + 1
                    raise ValueError(f"{path}:{line}: conflict: {name} vs {owner}")
            if rank != 100:
                continue
        chosen[start] = rank, end, value, name
        for x in range(start, end):
            occupied[x] = start
    result = []
    cursor = 0
    for start in sorted(chosen):
        _, end, value, name = chosen[start]
        if value is not None:
            result.extend((text[cursor:start], value))
            cursor = end
            counts[name] += 1
    return "".join(result) + text[cursor:]


def target(path, moves):
    matches = [new + path[len(old):] for old, new in moves.items()
               if path == old or path.startswith(old + "/")]
    if len(set(matches)) > 1:
        raise ValueError(f"ambiguous move: {path}")
    dest = matches[0] if matches else path
    if not dest or Path(dest).is_absolute() or ".." in Path(dest).parts:
        raise ValueError(f"unsafe target: {dest}")
    return dest


def plan(root, maps):
    checks = preflight(root)
    moves = unique(item for table in maps.values() for item in table.get("moves", {}).items())
    compiled = list(rules(maps))
    counts = Counter()
    edits = {}
    seen = {}
    paths = set(files(root))
    # Check all explicit move targets, including empty directories and
    # case variants on a case-sensitive checkout.
    targets = {}
    for src, dst in moves.items():
        target(src, moves)
        other = targets.setdefault(dst.casefold(), src)
        if other != src:
            raise ValueError(f"duplicate move: {src} and {other} -> {dst}")
        if (root / src).exists() and os.path.lexists(root / dst) and dst not in moves:
            raise ValueError(f"occupied destination: {dst}")
    for path in sorted(paths):
        dest = target(path, moves)
        if dest != path:
            if os.path.lexists(root / dest) and dest not in paths:
                raise ValueError(f"occupied destination: {dest}")
            for parent in Path(dest).parents:
                p = root / parent
                if p.is_symlink() or (p.exists() and not p.is_dir()):
                    raise ValueError(f"invalid parent: {p}")
        other = seen.setdefault(dest.casefold(), path)
        if other != path:
            raise ValueError(f"target collision: {path} and {other} -> {dest}")
        data = None
        if Path(path).suffix in SUFFIXES:
            raw = (root / path).read_bytes()
            after = rewrite(path, raw.decode(), compiled, counts).encode()
            if raw != after:
                data = after
        if path != dest or data is not None:
            edits[path] = (dest, data)
    return {"checks": checks, "hits": counts, "files": {p: d for p, (d, _) in edits.items()}}, edits


def apply(root, edits):
    # Preflight completed for every file. Stage all sources before any target.
    # Preserve staged originals for recovery on an I/O error.
    staging = Path(tempfile.mkdtemp(prefix=".cpa-7b-", dir=root))
    try:
        for path, (dest, _) in edits.items():
            if dest != path:
                tmp = Path(staging) / path
                tmp.parent.mkdir(parents=True, exist_ok=True)
                (root / path).rename(tmp)
        for path, (dest, data) in edits.items():
            if dest != path:
                (root / dest).parent.mkdir(parents=True, exist_ok=True)
                (Path(staging) / path).rename(root / dest)
            if data is not None:
                (root / dest).write_bytes(data)
    except OSError as error:
        raise RuntimeError(f"Interrupted migration; check {staging} and restore from original") from error
    shutil.rmtree(staging)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=["preview", "apply", "export-names"])
    cli.add_argument("--root", type=Path)
    cli.add_argument("--map", choices=DOMAINS)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    if args.map and args.action != "preview":
        cli.error("single maps are preview-only")
    if args.action != "export-names" and not args.root:
        cli.error("provide --root")
    maps = {d: load(d) for d in ([args.map] if args.map else DOMAINS)}
    if args.action == "export-names":
        with args.out.open("x") as output:
            for table in maps.values():
                for row in table.get("idl", []):
                    print(*row, sep="\t", file=output)
        return
    root = args.root.resolve()
    try:
        report, edits = plan(root, maps)
    except ValueError as error:
        raise SystemExit(str(error)) from error
    args.out.mkdir(parents=True, exist_ok=False)
    (args.out / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"{len(edits)} files; {args.out}")
    if args.action == "apply":
        apply(root, edits)


if __name__ == "__main__":
    main()
