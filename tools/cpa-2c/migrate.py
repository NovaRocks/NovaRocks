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

"""Migrate consumers of the former Connector, resource and RPC packages."""

from collections import defaultdict
import json
from pathlib import Path
import re
import subprocess


def use_leaves(tree, prefix=""):
    if "{" not in tree:
        leaf = tree.strip()
        if leaf.startswith("self"):
            return [prefix.rstrip(":") + leaf[4:]]
        return [prefix + leaf]
    parent, children = tree.split("{", 1)
    children = children.rsplit("}", 1)[0]
    leaves = []
    depth = 0
    start = 0
    for index, character in enumerate(children + ","):
        if character == "{":
            depth += 1
        elif character == "}":
            depth -= 1
        elif character == "," and depth == 0:
            child = children[start:index].strip()
            if child:
                leaves.extend(use_leaves(child, prefix + parent.strip()))
            start = index + 1
    return leaves


def replace_references(source, replacements):
    pattern = re.compile(
        r"(?<![\w-])(?:"
        + "|".join(re.escape(key) for key in sorted(replacements, key=len, reverse=True))
        + r")(?![\w-])"
    )
    return pattern.sub(lambda match: replacements[match[0]], source)


def migrate_rust(source, mapping):
    owners = mapping["owners"].copy()
    for alias in re.findall(r"use novarocks_spi::connector as (\w+);", source):
        prefix = "novarocks_spi::connector::"
        owners.update({
            alias + "::" + name[len(prefix):]: owner
            for name, owner in mapping["owners"].items()
            if name.startswith(prefix)
        })
    use_tree = re.compile(
        r"^([ \t]*)((?:pub(?:\([^)]*\))? )?use )"
        r"((?:novarocks_spi|novarocks_connector_contract|novarocks_connector_api|"
        r"novarocks_connector_types|novarocks_resource_api|novarocks_task_codec|"
        r"novarocks_proto_codec)(?:::| +as +)[^;]+);",
        re.MULTILINE,
    )

    def migrate_use_tree(match):
        indent, declaration, tree = match.groups()
        leaves = use_leaves(tree)
        updated = [replace_references(leaf, owners) for leaf in leaves]
        for index, leaf in enumerate(leaves):
            if leaf == "novarocks_task_codec::root_result":
                updated[index] += " as root_result"
        if updated == leaves:
            return match[0]
        groups = defaultdict(list)
        for leaf in updated:
            path, _, alias = leaf.partition(" as ")
            parent, _, name = path.rpartition("::")
            groups[parent].append(name + (" as " + alias if alias else ""))
        imports = []
        for parent, names in groups.items():
            items = names[0] if len(names) == 1 else "{" + ", ".join(names) + "}"
            qualifier = parent + "::" if parent else ""
            imports.append(f"{indent}{declaration}{qualifier}{items};")
        return "\n".join(imports)

    source = use_tree.sub(migrate_use_tree, source)
    source = replace_references(source, owners)
    return replace_references(source, mapping["crate_fallbacks"])


def merge_rpc_cargo_entries(source):
    # The two old packages can occur in the same workspace member list.
    source = re.sub(
        r'(?m)(^members\s*=\s*\[[^\]]*"novarocks/rpc/codec")'
        r'([^\]]*?),\s*"novarocks/rpc/codec"',
        r"\1\2",
        source,
    )
    # Identical dependency declarations in separate sections remain distinct.
    seen = set()
    lines = []
    for line in source.splitlines(keepends=True):
        if line.lstrip().startswith("["):
            seen.clear()
        if line.lstrip().startswith("novarocks-rpc-codec."):
            declaration = line.strip()
            if declaration in seen:
                continue
            seen.add(declaration)
        lines.append(line)
    return "".join(lines)


def main():
    mapping = json.loads(Path(__file__).with_name("mapping.json").read_text())
    root = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip())
    paths = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
        cwd=root,
        text=True,
    ).split("\0")
    for name in sorted(set(paths) - {"", "Cargo.lock"}):
        if name.startswith(("docs/adr/", "docs/workflow/archive/", "tools/cpa-", "vendor/")):
            continue
        path = root / name
        if not path.is_file() or path.is_symlink():
            continue
        try:
            source = path.read_text()
        except UnicodeDecodeError:
            continue
        result = replace_references(source, mapping["mechanical"])
        if path.suffix == ".rs":
            result = migrate_rust(result, mapping)
        if path.name == "Cargo.toml" and result != source:
            result = merge_rpc_cargo_entries(result)
        if result != source:
            path.write_text(result)
            print(name)


if __name__ == "__main__":
    main()
