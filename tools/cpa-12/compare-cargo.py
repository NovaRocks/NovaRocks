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

"""Compare the Cargo package, target, dependency, and lock inventories across CPA-12."""

import argparse
import json
from pathlib import Path, PurePosixPath
import sys
import tomllib

PACKAGE_MAP = Path(__file__).with_name("package-map.json")


def ordered(records):
    return sorted(records, key=lambda record: json.dumps(record, sort_keys=True))


class Inventory:
    def __init__(self, metadata, rows, vocabulary=None):
        self.metadata = json.loads(metadata.read_text())
        self.root = Path(self.metadata["workspace_root"])
        self.manifests = {row["old_manifest"]: row["new_manifest"] for row in rows}
        self.directories = {str(PurePosixPath(old).parent): str(PurePosixPath(new).parent)
                            for old, new in self.manifests.items()}
        self.names = {row["old_package"]: row["new_package"] for row in rows}
        self.libraries = {old.replace("-", "_"): new.replace("-", "_")
                          for old, new in self.names.items()}
        vocabulary = vocabulary or {}
        self.vocabulary_paths = {row["old"]: row["new"] for row in vocabulary.get("paths", [])}
        self.vocabulary_features = {row["old"]: row["new"] for row in vocabulary.get("renames", [])
                                    if row["kind"] == "cargo-feature"}
        self.ids = {package["id"]: self.identity(package) for package in self.metadata["packages"]}
        self.workspace = set(self.metadata["workspace_members"])

    def relative(self, value):
        path = Path(value)
        return path.relative_to(self.root).as_posix() if path.is_relative_to(self.root) else None

    def path(self, value):
        relative = self.relative(value)
        if relative is None:
            return value
        if relative in self.directories:
            return self.directories[relative]
        path = PurePosixPath(relative)
        for parent in path.parents:
            if str(parent) in self.directories:
                return str(PurePosixPath(self.directories[str(parent)]) / path.relative_to(parent))
        return relative

    def identity(self, package):
        if package["source"] is not None:
            return package["id"]
        return f'{self.path(package["manifest_path"])}#{self.name(package["name"])}@{package["version"]}'

    def name(self, old):
        return self.names.get(old, old)

    def feature(self, value):
        prefix = "dep:" if value.startswith("dep:") else ""
        key, slash, feature = value.removeprefix(prefix).partition("/")
        suffix = "?" if key.endswith("?") else ""
        key = self.name(key.removesuffix("?"))
        if slash:
            feature = self.vocabulary_features.get(feature, feature)
        else:
            key = self.vocabulary_features.get(key, key)
        return prefix + key + suffix + slash + feature

    def dependency(self, dependency):
        item = dict(dependency)
        if "path" in item:
            item["path"] = self.path(item["path"])
            item["name"] = self.name(item["name"])
        item["features"] = sorted(self.vocabulary_features.get(name, name) for name in item["features"])
        return item

    def target(self, target, package):
        source = self.path(target["src_path"])
        destination = self.vocabulary_paths.get(source, source)
        item = dict(target, src_path=destination)
        identity = package["name"].replace("-", "_")
        if target["name"] == identity:
            item["name"] = self.libraries.get(identity, identity)
        elif target["name"] == package["name"]:
            item["name"] = self.name(target["name"])
        if source != destination and PurePosixPath(source).stem == item["name"]:
            item["name"] = PurePosixPath(destination).stem
        if "required-features" in item:
            item["required-features"] = sorted(
                self.vocabulary_features.get(name, name) for name in item["required-features"])
        return item

    def package(self, package):
        return {
            "name": self.name(package["name"]),
            "dependencies": ordered(self.dependency(dep) for dep in package["dependencies"]),
            "features": {self.feature(key): ordered(self.feature(value) for value in values)
                         for key, values in package["features"].items()},
            "targets": ordered(self.target(target, package) for target in package["targets"]),
        }

    def edge(self, edge):
        dep = dict(edge, pkg=self.ids[edge["pkg"]], dep_kinds=ordered(edge["dep_kinds"]))
        if edge["pkg"] in self.workspace:
            dep["name"] = self.libraries.get(edge["name"], edge["name"])
        return dep

    def snapshot(self):
        if self.metadata["resolve"] is None:
            raise ValueError("Resolved Cargo metadata is required")
        return {
            "members": sorted(self.ids[member] for member in self.workspace),
            "default_members": sorted(self.ids[member] for member in self.metadata["workspace_default_members"]),
            "packages": {self.ids[p["id"]]: self.package(p) for p in self.metadata["packages"]},
            "resolved": {
                self.ids[node["id"]]: {
                    "features": sorted(self.feature(name) for name in node["features"]),
                    "deps": ordered(self.edge(dep) for dep in node["deps"]),
                }
                for node in self.metadata["resolve"]["nodes"]
            },
        }


def lock_packages(path, names):
    packages = tomllib.loads(path.read_text())["package"]
    for package in packages:
        if "source" not in package:
            package["name"] = names.get(package["name"], package["name"])
        if "dependencies" in package:
            dependencies = []
            for dependency in package["dependencies"]:
                name, space, version = dependency.partition(" ")
                dependencies.append(names.get(name, name) + space + version)
            package["dependencies"] = sorted(dependencies)
    return ordered(packages)


def compare(old, new):
    differences = {}
    for key, expected in old.items():
        actual = new[key]
        if isinstance(expected, dict):
            differences.update({f"{key}:{name}": {"baseline_mapped": expected.get(name), "candidate": actual.get(name)}
                                for name in sorted(expected.keys() | actual.keys())
                                if expected.get(name) != actual.get(name)})
        elif expected != actual:
            differences[key] = {"baseline_mapped": expected, "candidate": actual}
    return differences


def resolver(inventory):
    root_manifest = tomllib.loads((inventory.root / "Cargo.toml").read_text())
    return root_manifest["workspace"].get("resolver")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--vocabulary-map", type=Path)
    args = parser.parse_args()
    rows = json.loads(PACKAGE_MAP.read_text())
    vocabulary = json.loads(args.vocabulary_map.read_text()) if args.vocabulary_map else None
    baseline = Inventory(args.baseline, rows, vocabulary)
    candidate = Inventory(args.candidate, [])
    old, new = baseline.snapshot(), candidate.snapshot()
    differences = compare(old, new)
    lock_equal = (lock_packages(baseline.root / "Cargo.lock", baseline.names)
                  == lock_packages(candidate.root / "Cargo.lock", {}))
    resolver_equal = resolver(baseline) == resolver(candidate)
    report = {"members": len(old["members"]), "packages": len(old["packages"]),
              "resolved_nodes": len(old["resolved"]), "lock_equal": lock_equal,
              "resolver_equal": resolver_equal, "differences": differences}
    with args.report.open("x", encoding="utf-8") as file:
        json.dump(report, file, indent=2, sort_keys=True)
        file.write("\n")
    if differences or not lock_equal or not resolver_equal:
        sys.exit(f"Cargo inventory differences saved to {args.report}")
    print(f"{report['members']} workspace members and {report['resolved_nodes']} resolved nodes match")


if __name__ == "__main__":
    main()
