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

"""Apply the mechanical CPA-2a consumer edits to a checkout."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import re
import subprocess


def replace_references(source, replacements):
    pattern = re.compile(
        r"(?<![\w-])(?:"
        + "|".join(re.escape(key) for key in sorted(replacements, key=len, reverse=True))
        + r")(?![\w-])"
    )
    return pattern.sub(lambda match: replacements[match[0]], source)



USE_TREE = re.compile(
    r"^([ \t]*)((?:pub(?:\([^)]*\))? )?use )"
    r"((?:novarocks_types|novarocks_execution_types)::[^;]+);",
    re.MULTILINE,
)


def use_leaves(tree, prefix=""):
    if "{" not in tree:
        return [prefix + tree.strip()]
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


def migrate_use_tree(match, owners):
    indent, declaration, tree = match.groups()
    leaves = use_leaves(tree)
    updated = [replace_references(leaf, owners) for leaf in leaves]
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


def migrate_families(source, mapping):
    source = replace_references(source, mapping["families"])
    owners = mapping["owners"]
    source = USE_TREE.sub(lambda match: migrate_use_tree(match, owners), source)
    return replace_references(source, owners)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("value-exports", "families"))
    args = parser.parse_args()
    mapping = json.loads(Path(__file__).with_name("mapping.json").read_text())
    root = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip())
    paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=root, text=True).split("\0")
    for name in filter(None, paths):
        if name.startswith(("docs/adr/", "tools/cpa-", "vendor/")) or name == "Cargo.lock":
            continue
        path = root / name
        if not path.is_file() or path.is_symlink():
            continue
        if args.phase == "value-exports" and path.suffix != ".rs":
            continue
        try:
            source = path.read_text()
        except UnicodeDecodeError:
            continue
        if args.phase == "families":
            result = migrate_families(source, mapping)
        else:
            result = replace_references(source, mapping["value-exports"])
        if result != source:
            path.write_text(result)
            print(name)


if __name__ == "__main__":
    main()
