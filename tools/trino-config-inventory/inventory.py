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

"""Build and verify the offline Trino 484 configuration inventory."""

import argparse
import base64
import concurrent.futures
import functools
import json
import re
import subprocess
import sys
import uuid
from collections import defaultdict
from pathlib import Path

TOOL = Path(__file__).resolve().parent
TRINO_COMMIT = "e2d50bb733e193607c44be84ad80ce2430ba1d01"
VERSIONS = {
    "trino_commit": TRINO_COMMIT,
    "airlift_version": "451",
    "launcher_version": "321",
    "units_version": "1.13",
}
TRINO_URL = f"https://github.com/trinodb/trino/blob/{TRINO_COMMIT}/"
AIRLIFT_URL = "https://github.com/airlift/airlift/blob/451/"
LAUNCHER_URL = "https://github.com/airlift/launcher/blob/321/"
JAVA_CP = "/usr/lib/trino/lib/*"
PLUGIN_CP = "/usr/lib/trino/plugin/{plugin}/*:/usr/lib/trino/lib/*"
JAVA = "java --add-modules=jdk.incubator.vector --enable-native-access=ALL-UNNAMED -Xmx512m"
STOP = "cfg-3a-verification-stop"
UNUSED = re.compile(r"Configuration property '([^']+)' was not used")


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, data):
    with path.open("x", encoding="utf-8") as output:
        json.dump(data, output, ensure_ascii=False, indent=2, sort_keys=True)
        output.write("\n")


def source_version(source):
    revision = run("git", "-C", str(source), "rev-parse", "484^{commit}")
    if revision != TRINO_COMMIT:
        raise ValueError(f"Expected Trino 484 at {TRINO_COMMIT}, found {revision}")


def image_version(image, evidence, *, hive=False):
    inspect = json.loads(run("docker", "image", "inspect", image))[0]
    identity = inspect["Id"]
    evidence.mkdir(parents=True, exist_ok=False)
    script = """
        set -eu
        java -version
        /usr/lib/trino/bin/launcher --help
        test -f /usr/lib/trino/lib/io.trino_trino-main-484.jar
        test -f /usr/lib/trino/lib/io.airlift_configuration-451.jar
        test -f /usr/lib/trino/lib/io.airlift_bootstrap-451.jar
        test -f /usr/lib/trino/lib/io.airlift_units-1.13.jar
        test -f /usr/lib/trino/plugin/iceberg/trino-iceberg-484.jar
        test -f /usr/lib/trino/plugin/iceberg/io.airlift_configuration-451.jar
        test -f /usr/lib/trino/plugin/iceberg/io.airlift_bootstrap-451.jar
        printf 'Verified release jars\n'
    """
    if hive:
        script += """
            test -f /usr/lib/trino/plugin/hive/trino-hive-484.jar
            test -f /usr/lib/trino/plugin/hive/io.airlift_configuration-451.jar
            test -f /usr/lib/trino/plugin/hive/io.airlift_bootstrap-451.jar
        """
    result = container(identity, evidence, "versions", script)
    if result.returncode or "launcher version: 321" not in result.stdout or 'version "25' not in result.stderr:
        raise ValueError(f"Incorrect reference image, inspect {evidence / 'versions.log'}")
    write_json(evidence / "identity.json", {
        "image": identity, "repo_digests": inspect["RepoDigests"],
        "os": inspect["Os"], "architecture": inspect["Architecture"], **VERSIONS,
    })
    return identity


def container(image, evidence, label, script, inputs=None):
    name = f"novarocks-cfg-3a-{label}-{uuid.uuid4().hex[:10]}"
    command = [
        "docker", "run", "--pull=never", "--rm", "--network", "none",
        "--name", name, "--entrypoint", "/bin/sh", "-w", "/usr/lib/trino",
        "-v", f"{TOOL / 'java'}:/inventory-java:ro",
    ]
    if inputs:
        command.extend(["-v", f"{inputs.resolve()}:/inventory-input:ro"])
    command.extend([image, "-c", script])
    path = evidence / f"{label}.log"
    execution = {"command": command, "container": name}
    with path.open("xb") as log:
        try:
            result = subprocess.run(command, capture_output=True, timeout=120, check=False)
            log.write(result.stdout)
            log.write(result.stderr)
            execution["exit"] = result.returncode
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as failure:
            if isinstance(failure, subprocess.TimeoutExpired):
                log.write(failure.stdout or b"")
                log.write(failure.stderr or b"")
            cleanup = subprocess.run(["docker", "rm", "-f", name], capture_output=True, text=True, check=False)
            execution.update({"interrupted": type(failure).__name__, "cleanup_exit": cleanup.returncode,
                              "cleanup_output": cleanup.stdout + cleanup.stderr})
            raise
        finally:
            remaining = run("docker", "ps", "-a", "--filter", f"name=^/{name}$", "--format", "{{.Names}}")
            execution["container_remaining"] = bool(remaining)
            write_json(evidence / f"{label}-execution.json", execution)
    if remaining:
        raise RuntimeError(f"Container {name} remains after {path}")
    return subprocess.CompletedProcess(command, result.returncode, result.stdout.decode("utf-8"), result.stderr.decode("utf-8"))


def properties(path, values):
    with path.open("x", encoding="ascii") as stream:
        for key, value in sorted(values.items()):
            stream.write(f"{key}={value}\n")


def capture_profiles(image, evidence, *, plugin="iceberg", profiles=None):
    if profiles is None:
        profiles = read_json(TOOL / "profiles.json")

    def capture(profile):
        label = profile["id"]
        fixture = evidence / label
        fixture.mkdir()
        values = profile["properties"] | profile["selectors"] | {STOP: "yes"}
        if plugin == "hive" and values.pop("connector.name") != plugin:
            raise ValueError(f"Expected Hive catalog in {label}")
        properties(fixture / "config.properties", values)
        for path, contents in profile.get("plugin_files", {}).items():
            properties(fixture / path, contents)
        if profile["domain"] == "server":
            script = f"""{JAVA} -Dconfig=/inventory-input/config.properties -Dnode.environment=cfgprobe \
                -Dnode.data-dir=/tmp/cfgprobe -cp '{JAVA_CP}' /inventory-java/ObserveServer.java"""
            expected_exit = 100
        else:
            script = f"""
                set -eu
                javac -cp '{PLUGIN_CP.format(plugin=plugin)}' -d /tmp/inventory-classes /inventory-java/ObserveBinding.java
                javac -cp '{JAVA_CP}' -d /tmp/inventory-tools /inventory-java/ReferenceLoader.java /inventory-java/ObservePlugin.java
                {JAVA} -cp '/tmp/inventory-tools:{JAVA_CP}' ObservePlugin /inventory-input/config.properties {profile['role']} {plugin}
            """
            expected_exit = 1
        result = container(image, evidence, label, script, fixture)
        combined = result.stdout + result.stderr
        unused = sorted(set(UNUSED.findall(combined)))
        registrations = set()
        repeated = set()
        for line in result.stdout.splitlines():
            if line.startswith("CFG_BIND\t"):
                _, binding_class, prefix, key = line.split("\t")
                binding = (binding_class, prefix, key)
                if binding in registrations:
                    repeated.add(binding)
                registrations.add(binding)
        if plugin == "hive":
            write_json(fixture / "repeated-listener-events.json", [describe_binding(item) for item in sorted(repeated)])
        errors = numbered_errors(combined)
        if result.returncode != expected_exit or unused != [STOP] or len(errors) != 1 or not registrations:
            raise RuntimeError(f"Profile {label} did not reach its expected configuration stop, see {evidence}/{label}.log")
        return label, {
            "bindings": [
                {"binding_class": binding_class, "prefix": prefix, "guice_key": key}
                for binding_class, prefix, key in sorted(registrations)
            ],
            "domain": profile["domain"],
            "role": profile["role"],
            "selectors": profile["selectors"],
            "exit": result.returncode,
        }

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        observed = dict(pool.map(capture, profiles))
    write_json(evidence / "profiles.json", {"image": image, **VERSIONS, "profiles": observed})
    return observed


@functools.lru_cache
def pinned_file(source, path):
    return run("git", "-C", str(source), "show", f"{TRINO_COMMIT}:{path}")


def source_url(source, anchor):
    project = anchor["project"]
    if project == "trino":
        contents = pinned_file(source, anchor["path"])
        for number, line in enumerate(contents.splitlines(), start=1):
            if anchor["anchor"] in line:
                return f"{TRINO_URL}{anchor['path']}#L{number}"
        raise ValueError(f"Missing source anchor {anchor['anchor']!r} in {anchor['path']}")
    root = {"airlift": AIRLIFT_URL, "launcher": LAUNCHER_URL}[project]
    return f"{root}{anchor['path']}#L{anchor['line']}"


def selected(scope, profile):
    return (
        all(scope.get(name, profile[name]) == profile[name] for name in ("domain", "role"))
        and all(profile["selectors"].get(key) == value for key, value in scope.get("selectors", {}).items())
        and ("any" not in scope or any(selected(branch, profile) for branch in scope["any"]))
    )


def applicable(manifest, row, profiles):
    scope = manifest["scopes"][row["scope"]]
    return sorted(profile_id for profile_id, profile in profiles.items() if selected(scope, profile))


def identity(row):
    name = row["binding_class"]
    annotation = "@" + row["annotation"] if "annotation" in row else "[none]"
    return name, row.get("prefix", ""), row.get("guice_key", f"Key[type={name}, annotation={annotation}]")


def describe_binding(binding):
    name, prefix, key = binding
    return {"binding_class": name, "prefix": prefix, "guice_key": key}


def binding_differences(manifest, observed, *, profiles=None):
    if profiles is None:
        profiles = {profile["id"]: profile for profile in read_json(TOOL / "profiles.json")}
    if profiles.keys() != observed.keys():
        raise ValueError("Observed and declared profile identities differ")
    expected = {profile: set() for profile in profiles}
    for row in manifest["registered_bindings"]:
        matched = applicable(manifest, row, profiles)
        if not matched:
            raise ValueError(f"Binding scope matches no reference profile: {row}")
        for profile_id in matched:
            binding = identity(row)
            if binding in expected[profile_id]:
                raise ValueError(f"Duplicate declared registration in {profile_id}: {binding}")
            expected[profile_id].add(binding)

    differences = {}
    for profile_id, profile in profiles.items():
        fact = observed[profile_id]
        if any(fact[field] != profile[field] for field in ("domain", "role", "selectors")):
            raise ValueError(f"Observed role or selectors differ for {profile_id}")
        actual = {identity(row) for row in fact["bindings"]}
        if len(actual) != len(fact["bindings"]):
            raise ValueError(f"Duplicate observed registration in {profile_id}")
        if not actual:
            raise ValueError(f"Profile {profile_id} has no observed registrations")
        missing = sorted(actual - expected[profile_id])
        extra = sorted(expected[profile_id] - actual)
        differences[profile_id] = {
            "expected_count": len(expected[profile_id]),
            "observed_count": len(actual),
            "missing": [describe_binding(binding) for binding in missing],
            "extra": [describe_binding(binding) for binding in extra],
            "complete": not missing and not extra,
        }
    return differences


def checked_source_facts(source, manifest):
    facts = []
    for name in ("registered_bindings", "direct_configurations", "direct_keys", "plugin_files", "inactive_consumers"):
        for row in manifest[name]:
            for anchor in [row["binding"], *row.get("other_bindings", [])]:
                facts.append({"kind": name, "source": source_url(source, anchor)})
    for key, entry in sorted(manifest["defaults"].items()):
        facts.append({"kind":"default", "key":key, "source":source_url(source, entry["binding"])})
    for row in manifest["plugin_files"]:
        loader = pinned_file(source, row["binding"]["path"])
        for key in [row.get("loader_key"), *row.get("loader_options", [])]:
            if key and f'"{key}"' not in loader:
                raise ValueError(f"Missing loader option {key} in {row['binding']['path']}")
        path = row["default_path"]
        if "default_source" in row:
            facts.append({"kind": "plugin_default_path", "source": source_url(source, row["default_source"])})
        elif path and f'"{path}"' not in loader:
            raise ValueError(f"Missing default path {path} in {row['binding']['path']}")
    loader = manifest["catalog_loader"]
    for anchor in [loader["binding"], *loader["other_bindings"]]:
        facts.append({"kind": "catalog_loader", "source": source_url(source, anchor)})
    return facts


def metadata_source(source, tree, row):
    if "metadata" in row:
        anchor = row["metadata"]
        return source_url(source, anchor).split("#", 1)[0]
    name = row["binding_class"]
    class_path = "/src/main/java/" + name.replace(".", "/") + ".java"
    matches = [path for path in tree if path.endswith(class_path)]
    if len(matches) == 1:
        return TRINO_URL + matches[0]
    if name.startswith("io.airlift."):
        package = name.split(".")
        module = "http-" + package[3] if package[2] == "http" else package[2]
        return f"{AIRLIFT_URL}{module}{class_path}"
    raise ValueError(f"Cannot locate declaration source for {name}")


def setter_source(source, base, setter):
    if base.startswith(TRINO_URL):
        contents = pinned_file(source, base.removeprefix(TRINO_URL))
        if not setter:
            return base
        candidates = [
            number for number, line in enumerate(contents.splitlines(), start=1)
            if f"{setter}(" in line and "public " in line
        ]
        if candidates:
            return f"{base}#L{candidates[0]}"
    # The metadata includes the exact setter (or defunct annotation) for external source.
    return base


def extract_metadata(image, evidence, manifest, *, plugin="iceberg"):
    grouped = defaultdict(set)
    for row in [*manifest["registered_bindings"], *manifest["direct_configurations"]]:
        classpath = "catalog" if row["domain"] == "catalog" else "server"
        grouped[classpath].add(row["binding_class"])

    metadata = {}
    for domain, classes in sorted(grouped.items()):
        fixture = evidence / f"metadata-{domain}-inputs"
        fixture.mkdir()
        (fixture / "classes").write_text("".join(f"{name}\n" for name in sorted(classes)), encoding="utf-8")
        if domain == "catalog":
            script = f"""
                set -eu
                javac -cp '{PLUGIN_CP.format(plugin=plugin)}' -d /tmp/inventory-classes /inventory-java/ExtractMetadata.java
                javac -cp '{JAVA_CP}' -d /tmp/inventory-tools /inventory-java/ReferenceLoader.java /inventory-java/PluginMetadata.java
                {JAVA} -cp '/tmp/inventory-tools:{JAVA_CP}' PluginMetadata /inventory-input/classes {plugin}
            """
        else:
            script = f"{JAVA} -cp '{JAVA_CP}' /inventory-java/ExtractMetadata.java /inventory-input/classes"
        result = container(image, evidence, f"metadata-{domain}", script, fixture)
        if result.returncode:
            raise RuntimeError(f"Cannot read Airlift metadata from {domain}, see {evidence}/metadata-{domain}.log")
        domain_rows = defaultdict(list)
        for line in result.stdout.splitlines():
            if line.startswith("CFG_KEY\t"):
                _, cls, kind, spelling, canonical, sensitive, deprecated, legacy_setter, setter, description, *details = line.split("\t")
                additional = {}
                if plugin == "hive" and details:
                    native_type, constraints = details
                    additional["java_type"] = native_type
                    additional["constraints"] = base64.b64decode(constraints).decode().splitlines()
                domain_rows[cls].append({
                    **additional,
                    "kind": kind,
                    "spelling": spelling,
                    "canonical": canonical or None,
                    "sensitive": sensitive == "true",
                    "deprecated": deprecated == "true",
                    "legacy_setter": legacy_setter or None,
                    "setter": setter or None,
                    "description": base64.b64decode(description).decode("utf-8") or None,
                })
        if set(domain_rows) != classes:
            raise ValueError(f"Metadata classes for {domain} did not all emit configuration properties")
        metadata[domain] = domain_rows
    return metadata


def qualify(prefix, key):
    return f"{prefix}.{key}" if prefix and key else key


def inventory_keys(source, manifest, metadata, *, profiles=None):
    if profiles is None:
        profiles = {profile["id"]: profile for profile in read_json(TOOL / "profiles.json")}
    tree = run("git", "-C", str(source), "ls-tree", "-r", "--name-only", TRINO_COMMIT).splitlines()
    defaults = {
        key: {"value": entry["value"], "source": source_url(source, entry["binding"])}
        for key, entry in manifest["defaults"].items()
    }

    keys = []
    for row in [*manifest["registered_bindings"], *manifest["direct_configurations"]]:
        classpath = "catalog" if row["domain"] == "catalog" else "server"
        matched = applicable(manifest, row, profiles)
        name, prefix, key = identity(row)
        anchor = metadata_source(source, tree, row)
        for entry in metadata[classpath][name]:
            spelling = qualify(prefix, entry["spelling"])
            canonical = qualify(prefix, entry["canonical"])
            default = defaults.get(spelling) if entry["kind"] == "canonical" else None
            keys.append({
                **entry, "domain": row["domain"], "binding_class": name, "prefix": prefix, "guice_key": key,
                "spelling": spelling, "canonical": canonical, "profiles": matched,
                "source": setter_source(source, anchor, entry["setter"]),
                "binding_source": source_url(source, row["binding"]),
                "other_binding_sources": [source_url(source, entry) for entry in row.get("other_bindings", [])],
                "trino_default": default["value"] if default else None,
                "trino_default_source": default["source"] if default else None,
            })
    for row in manifest["direct_keys"]:
        keys.append({
            "domain": row["domain"], "binding_class": row["binding_class"], "prefix": "", "guice_key": None,
            "spelling": row["spelling"], "canonical": row["spelling"], "kind": "canonical",
            "profiles": applicable(manifest, row, profiles), "sensitive": False, "deprecated": False,
            "legacy_setter": None, "setter": None, "source": source_url(source, row["binding"]),
            "binding_source": source_url(source, row["binding"]), "description": row["description"],
            "trino_default": None, "trino_default_source": None,
        })
    def key_identity(entry):
        # Airlift can map a legacy spelling to multiple setters in one binding.
        return (entry["domain"], entry["binding_class"], entry["prefix"], entry["spelling"],
                entry["guice_key"] or "", entry["canonical"] or "")

    keys.sort(key=key_identity)
    unique = {key_identity(entry) for entry in keys}
    if len(unique) != len(keys):
        raise ValueError("Duplicate inventory identity in generated keys")
    return keys


def direct_builds(image, evidence, manifest):
    result = container(image, evidence, "bootstrap-direct-builds", f"javap -classpath '{JAVA_CP}' -c -p io.airlift.bootstrap.Bootstrap")
    if result.returncode:
        raise RuntimeError(f"Cannot inspect Airlift direct builds, see {evidence}")
    found = set(re.findall(r"// class (io/airlift/[\w/]+)\s*\n\s*\d+: invokevirtual[^\n]+ConfigurationFactory.build", result.stdout))
    expected = {
        row["binding_class"].replace(".", "/")
        for row in manifest["direct_configurations"]
        if row["binding"]["project"] == "airlift"
    }
    if found != expected:
        raise ValueError(f"Direct Bootstrap configuration differs: missing {sorted(found - expected)}, extra {sorted(expected - found)}")
    direct_keys = {(row["domain"], row["spelling"]) for row in manifest["direct_keys"]}
    if direct_keys != {("node", "node.data-dir"), ("catalog", "connector.name")}:
        raise ValueError("The launcher and static catalog direct read witnesses do not match the manifest")
    return sorted(name.replace("/", ".") for name in found)


def report_source(source, row):
    facts = {key: value for key, value in row.items() if key not in {"binding", "other_bindings", "default_source"}}
    facts["source"] = source_url(source, row["binding"])
    if row.get("other_bindings"):
        facts["activation_sources"] = [source_url(source, anchor) for anchor in row["other_bindings"]]
    if row.get("default_source"):
        facts["default_path_source"] = source_url(source, row["default_source"])
    return facts


def generation(source, image, manifest, output, evidence, observed_path):
    if observed_path is None:
        profiles = capture_profiles(image, evidence)
    else:
        observation = read_observation(observed_path)
        if observation["image"] != image:
            raise ValueError("Observation and metadata extraction use different images")
        profiles = observation["profiles"]
        write_json(evidence / "observation-source.json", {"path": str(observed_path.resolve())})
    differences = binding_differences(manifest, profiles)
    source_facts = checked_source_facts(source, manifest)
    write_json(evidence / "source-facts.json", source_facts)
    write_json(evidence / "coverage.json", differences)
    direct_builds(image, evidence, manifest)
    metadata = extract_metadata(image, evidence, manifest)
    keys = inventory_keys(source, manifest, metadata)
    result = {
        "schema_version": 1,
        **VERSIONS,
        "profiles": [
            {"id": profile_id, "domain": profile["domain"], "role": profile["role"],
             "selectors": profile["selectors"], "complete": differences[profile_id]["complete"]}
            for profile_id, profile in sorted(profiles.items())
        ],
        "plugin_files": sorted(
            (report_source(source, row) for row in manifest["plugin_files"]), key=lambda row: row["id"]
        ),
        "catalog_loader": report_source(source, manifest["catalog_loader"]),
        "inactive_consumers": [report_source(source, row) for row in manifest["inactive_consumers"]],
        "open_domains": [
            {**row, "source": source_url(source, row["source"])} for row in manifest["open_domains"]
        ],
        "keys": keys,
    }
    write_json(output, result)


def read_observation(observed_path):
    observed = read_json(observed_path / "profiles.json")
    if any(observed.get(key) != value for key, value in VERSIONS.items()):
        raise ValueError("Observation is from a different upstream version")
    return observed


def verify_coverage(source, manifest, observed_path, evidence, verify_missing_group):
    evidence.mkdir(parents=True, exist_ok=False)
    observed = read_observation(observed_path)
    source_facts = checked_source_facts(source, manifest)
    write_json(evidence / "source-facts.json", source_facts)
    differences = binding_differences(manifest, observed["profiles"])
    write_json(evidence / "coverage.json", differences)
    if verify_missing_group:
        removed = [row for row in manifest["registered_bindings"] if row.get("prefix") == "worker-info"]
        if len(removed) != 1:
            raise ValueError("Expected exactly one worker-info registration in the manifest")
        remaining = [row for row in manifest["registered_bindings"] if row != removed[0]]
        reduced = manifest | {"registered_bindings": remaining}
        missing_group = binding_differences(reduced, observed["profiles"])
        write_json(evidence / "manifest-without-worker-info.json", reduced)
        write_json(evidence / "missing-worker-info.json", missing_group)
        worker_info = describe_binding(identity(removed[0]))
        for profile_id, difference in missing_group.items():
            if profile_id.startswith("server-coordinator"):
                if difference["complete"] or worker_info not in difference["missing"]:
                    raise ValueError(f"Missing worker-info group escaped coverage reconciliation in {profile_id}")
            elif difference != differences[profile_id]:
                raise ValueError(f"Removing worker-info affected unrelated profile {profile_id}")

        extended = manifest | {"registered_bindings": [*remaining, removed[0] | {"scope": "server"}]}
        extra_group = binding_differences(extended, observed["profiles"])
        write_json(evidence / "extra-worker-info.json", extra_group)
        for profile_id, difference in extra_group.items():
            if profile_id.startswith("server-worker"):
                if difference["complete"] or worker_info not in difference["extra"]:
                    raise ValueError(f"Unexpected worker-info group escaped coverage reconciliation in {profile_id}")
            elif difference != differences[profile_id]:
                raise ValueError(f"Extending worker-info affected unrelated profile {profile_id}")
    if not all(difference["complete"] for difference in differences.values()):
        raise ValueError(f"Registered binding sets differ, see {evidence / 'coverage.json'}")


def launcher_diff(image, evidence):
    # Invoke the unmodified launcher and original Server for the differential witnesses.
    rest = {"iceberg.catalog.type": "rest", "iceberg.rest-catalog.uri": "http://127.0.0.1:1"}
    token_key = "iceberg.rest-catalog.oauth2.token"
    hms_key = "hive.metastore.uri"
    hms = {hms_key: "thrift://127.0.0.1:1"}
    cases = [
        ("dynamic-coordinator", True, "dynamic", None, set()),
        ("dynamic-worker", False, "dynamic", None, {"catalog.store"}),
        ("iceberg-s3-on", True, "static", rest | {"fs.s3.enabled": "true", "s3.region": "us-east-1"}, set()),
        ("iceberg-s3-off", True, "static", rest | {"fs.s3.enabled": "false", "s3.region": "us-east-1"}, {"s3.region"}),
    ]
    for coordinator, role in ((True, "coordinator"), (False, "worker")):
        for security, unused in (("NONE", {token_key}), ("OAUTH2", set())):
            catalog = rest | {"iceberg.rest-catalog.security": security, token_key: "inventory-token"}
            cases.append((f"iceberg-rest-{security.lower()}-{role}", coordinator, "static", catalog, unused))
        cases.extend([
            (f"iceberg-rest-hms-input-{role}", coordinator, "static", rest | hms, {hms_key}),
            (f"iceberg-default-hms-{role}", coordinator, "static", hms, set()),
        ])
    launcher_cases(image, evidence, cases, plugin="iceberg")


def launcher_cases(image, evidence, cases, *, plugin):
    summaries = []
    for label, coordinator, mode, catalog, additional_unused in cases:
        fixture = evidence / label
        fixture.mkdir()
        config = {
            "coordinator": str(coordinator).lower(),
            "catalog.management": mode,
            "discovery.uri": "http://127.0.0.1:8080",
            "http-server.http.port": "8080",
        }
        if catalog is None:
            config |= {STOP: "yes", "catalog.store": "memory"}
        else:
            config["catalog.config-dir"] = "/inventory-input/catalog"
            (fixture / "catalog").mkdir()
            properties(fixture / "catalog" / f"{plugin}.properties", {
                "connector.name": plugin, STOP: "yes", **catalog,
            })
        properties(fixture / "config.properties", config)
        properties(fixture / "node.properties", {"node.environment": "cfgprobe", "node.data-dir": "/tmp/cfgprobe"})
        (fixture / "jvm.config").write_text("-Xmx512m\n", encoding="ascii")
        result = container(image, evidence, label,
                           "/usr/lib/trino/bin/launcher -etc-dir /inventory-input run", fixture)
        output = result.stdout + result.stderr
        unused = set(UNUSED.findall(output))
        expected = additional_unused | {STOP}
        summaries.append({
            "label": label, "exit": result.returncode, "unused": sorted(unused),
            "configuration_errors": numbered_errors(output),
        })
        if result.returncode != 100 or unused != expected or not all(UNUSED.search(line) for line in summaries[-1]["configuration_errors"]):
            write_json(evidence / "differences.json", summaries)
            raise ValueError(f"Trino launcher configuration differential failed for {label}, see {evidence}")
    write_json(evidence / "differences.json", summaries)


def numbered_errors(output):
    ansi = re.compile(r"\x1b\[[0-9;]*m")
    return [
        line.strip() for line in ansi.sub("", output).splitlines()
        if re.match(r"\s*\d+\)", line)
    ]


def verify_bindings(source, image, manifest, evidence):
    facts = checked_source_facts(source, manifest)
    write_json(evidence / "source-facts.json", facts)
    builds = direct_builds(image, evidence, manifest)
    write_json(evidence / "direct-builds.json", builds)
    launcher_diff(image, evidence)


def reader_oracles(image, evidence):
    # Both readers receive identical bytes. Values are emitted as UTF-8 hex so
    # whitespace and character differences remain visible in the raw logs.
    fixture = evidence / "fixture"
    fixture.mkdir()
    sample = (
        b"# reader probe\n"
        b"node.data-dir=/tmp/caf\xc3\xa9\n"
        b"cfg.path=/tmp/caf\xc3\xa9\n"
        b"cfg.trim=trail  \n"
        b"cfg.join=one\\\r\n"
        b"    two  \n"
        b"cfg.key\\:part=one\n"
        b"cfg.key\\:part=last\\t  \n"
        b"cfg.unicode=\\ud83d\\ude03\n"
    )
    (fixture / "node.properties").write_bytes(sample)
    properties(fixture / "config.properties", {"coordinator": "false"})
    properties(fixture / "launcher.properties", {"main-class": "ReadProperties", "process-name": "cfg-node-probe"})
    (fixture / "jvm.config").write_text("-Xmx256m\n", encoding="ascii")

    java = container(image, evidence, "java-reader",
                     f"{JAVA} -cp '{JAVA_CP}' /inventory-java/ReadProperties.java /inventory-input/node.properties", fixture)
    launcher = container(image, evidence, "node-reader", f"""
        set -eu
        javac -cp '{JAVA_CP}' -d /tmp/inventory-classes /inventory-java/ReadProperties.java
        /usr/lib/trino/bin/launcher -etc-dir /inventory-input -launcher-config /inventory-input/launcher.properties \
            -J -Xbootclasspath/a:/tmp/inventory-classes run
    """, fixture)
    status = container(image, evidence, "node-status", """
        /usr/lib/trino/bin/launcher -v -etc-dir /inventory-input -launcher-config /inventory-input/launcher.properties status
    """, fixture)
    if java.returncode or launcher.returncode or status.returncode != 3 or "/tmp/café" not in (status.stdout + status.stderr):
        raise ValueError(f"Reader fixture did not reach the expected exits and launcher data directory, see {evidence}")

    expected_java = {
        "node.data-dir": "/tmp/cafÃ©", "cfg.path": "/tmp/cafÃ©", "cfg.trim": "trail",
        "cfg.join": "onetwo", "cfg.key:part": "last", "cfg.unicode": "😃",
    }
    expected_node = {
        "node.data-dir": "/tmp/café", "cfg.path": "/tmp/café", "cfg.trim": "trail  ",
        "cfg.join": "onetwo  ", "cfg.key:part": "last\t  ", "cfg.unicode": "��",
    }
    observations = {}
    for label, result, expected in (("java", java, expected_java), ("launcher", launcher, expected_node)):
        props = {}
        for line in result.stdout.splitlines():
            if line.startswith("CFG_PROPERTY\t"):
                _, key, value = line.split("\t")
                props[key] = bytes.fromhex(value).decode("utf-8")
        observations[label] = {"values": props, "expected": expected, "match": props == expected, "exit": result.returncode}
    write_json(evidence / "readers.json", observations)
    if not all(observed["match"] for observed in observations.values()):
        raise ValueError(f"Reader behavior differs from fixed expectations, see {evidence / 'readers.json'}")


def observe_sessions(image, evidence, *, hive=False):
    configuration = {
        "catalog.management": "static",
        "catalog.config-dir": "/inventory-input/catalog",
        "coordinator": "true",
        "discovery.uri": "http://127.0.0.1:8080",
        "http-server.http.port": "8080",
        "http-server.authentication.type": "INSECURE",
        "internal-communication.shared-secret": "cfgprobe",
    }
    profiles = {
        "system": {},
        "system_with_spooling": {
            "protocol.spooling.enabled": "true",
            # This key is synthetic test input.
            "protocol.spooling.shared-secret-key": base64.b64encode(bytes(32)).decode("ascii"),
        },
        "iceberg": {},
    }
    if hive:
        profiles = {"hive": {}, "iceberg": {}}
    captures = {}
    for profile, overrides in profiles.items():
        fixture = evidence / profile
        (fixture / "catalog").mkdir(parents=True)
        properties(fixture / "config.properties", configuration | overrides)
        catalog = profile in ("iceberg", "hive")
        if profile == "hive":
            properties(fixture / "catalog/cfgprobe.properties", {
                "connector.name": "hive",
                "hive.metastore.uri": "thrift://127.0.0.1:1",
            })
        elif profile == "iceberg":
            properties(fixture / "catalog/cfgprobe.properties", {
                "connector.name": "iceberg",
                "iceberg.catalog.type": "rest",
                "iceberg.rest-catalog.uri": "http://127.0.0.1:1",
            })
        result = container(image, evidence, profile, f"""
            {JAVA} -Dconfig=/inventory-input/config.properties -Dnode.environment=cfgprobe \
                -Dnode.data-dir=/tmp/cfgprobe -Dinventory.catalog={str(catalog).lower()} -Dinventory.plugin={profile} -Dinventory.defaults={str(hive).lower()} \
                -cp '{JAVA_CP}' /inventory-java/ObserveSessions.java
        """, fixture)
        if result.returncode != 0 or "SESSION_DONE" not in result.stdout.splitlines():
            raise ValueError(f"Incomplete session property capture; inspect {evidence / f'{profile}.log'}")
        entries = {}
        for line in result.stdout.splitlines():
            if line.startswith("SESSION_PROPERTY\t"):
                _, scope, name, sql_type, java_type, hidden, members, description = line.split("\t")
                if name in entries or scope != (profile if catalog else "system"):
                    raise ValueError(f"Unexpected session property in {profile}: {scope}.{name}")
                entries[name] = {
                    "name": name, "sql_type": sql_type, "java_type": java_type,
                    "hidden": hidden == "true",
                    "enum_values": base64.b64decode(members).decode().split(",") if members else [],
                    "description": base64.b64decode(description).decode(),
                    "samples": {},
                }
            elif line.startswith("SESSION_DEFAULT\t"):
                _, _, name, value = line.split("\t")
                entries[name]["default"] = None if value == "-" else base64.b64decode(value).decode()
            elif line.startswith("SESSION_VALUE\t"):
                _, _, name, sample, accepted = line.split("\t")
                entries[name]["samples"][base64.b64decode(sample).decode()] = accepted == "true"
        if not entries or not all(entry["samples"] for entry in entries.values()):
            raise ValueError(f"Missing session metadata or validation samples in {profile}")
        captures[profile] = entries
    return captures


def capture_sessions(image, evidence, output):
    captures = observe_sessions(image, evidence)
    system = captures["system"]
    with_spooling = captures["system_with_spooling"]
    def metadata(row):
        return {key: value for key, value in row.items() if key != "samples"}

    if not (system.keys() < with_spooling.keys() and all(metadata(with_spooling[name]) == metadata(row) for name, row in system.items())):
        raise ValueError("Spooling observation must preserve all baseline session properties and add its own")
    write_json(output, {
        **VERSIONS,
        "profiles": {
            "system": list(system.values()),
            "spooling": [row for name, row in with_spooling.items() if name not in system],
            "iceberg": list(captures["iceberg"].values()),
        },
        "spooling_sample_changes": {
            name: row["samples"] for name, row in with_spooling.items()
            if name in system and row["samples"] != system[name]["samples"]
        },
    })


def capture_hive(source, image, evidence, output):
    import hive

    profiles = {profile["id"]: profile for profile in hive.profiles()}
    manifest = hive.declarations()
    observed = capture_profiles(image, evidence, plugin="hive", profiles=profiles.values())
    differences = binding_differences(manifest, observed, profiles=profiles)
    write_json(evidence / "bindings.json", differences)
    if not all(row["complete"] for row in differences.values()):
        raise ValueError(f"Unexpected Hive configuration bindings, see {evidence / 'bindings.json'}")

    # A declaration omission must remain visible even if the runtime is unchanged.
    incomplete = manifest | {"registered_bindings": manifest["registered_bindings"][1:]}
    missing = binding_differences(incomplete, observed, profiles=profiles)
    write_json(evidence / "omitted-binding.json", missing)
    expected = describe_binding(identity(manifest["registered_bindings"][0]))
    if not all(row["missing"] == [expected] and not row["extra"] for row in missing.values()):
        raise ValueError("Omitted Hive binding did not produce the expected differences")

    metadata = extract_metadata(image, evidence, manifest, plugin="hive")
    keys = inventory_keys(source, manifest, metadata, profiles=profiles)
    write_json(evidence / "keys.json", keys)
    sessions = observe_sessions(image, evidence, hive=True)
    write_json(evidence / "sessions.json", sessions)
    hive.checks(sessions, keys)
    launcher_cases(image, evidence, hive.launcher_profiles(), plugin="hive")
    write_json(output, {
        **VERSIONS, "plugin": "hive", "profiles": observed, "keys": keys,
        "session_source": TRINO_URL + hive.HIVE_ROOT + "HiveSessionProperties.java",
        "sessions": sessions["hive"],
        "wait_defaults": {
            name: {
                "value": rows["dynamic_filtering_wait_timeout"]["default"],
                "source": source_url(source, hive.trino(
                    f"plugin/trino-{name}/src/main/java/io/trino/plugin/{name}/{name.capitalize()}Config.java",
                    "dynamicFilteringWaitTimeout = new Duration(")),
            }
            for name, rows in sessions.items()
        },
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("capture-hive", "generate", "capture-profiles", "capture-sessions", "verify-coverage", "verify-bindings", "verify-readers"):
        command = commands.add_parser(name)
        command.add_argument("--output", type=Path, required=True)
        if name != "verify-readers":
            command.add_argument("--source", type=Path, required=True)
        if name != "verify-coverage":
            command.add_argument("--image", required=True)
        if name in ("generate", "verify-coverage", "verify-bindings"):
            command.add_argument("--manifest", type=Path, default=TOOL / "manifest.json")
        if name == "verify-coverage":
            command.add_argument("--observed", type=Path, required=True)
            command.add_argument("--verify-missing-group", action="store_true")
        if name == "generate":
            command.add_argument("--evidence", type=Path)
            command.add_argument("--observed", type=Path, help="Reuse an independent capture for a controlled manifest comparison")
        if name in ("capture-sessions", "capture-hive"):
            command.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    if args.command != "verify-readers":
        source_version(args.source)
    manifest = read_json(args.manifest) if hasattr(args, "manifest") else None
    if args.command == "verify-coverage":
        verify_coverage(args.source, manifest, args.observed, args.output, args.verify_missing_group)
        return
    evidence = args.output
    if args.command in ("generate", "capture-sessions", "capture-hive"):
        evidence = args.evidence or args.output.with_name(args.output.name + ".evidence")
    image = image_version(args.image, evidence, hive=args.command == "capture-hive")
    if args.command == "capture-hive":
        capture_hive(args.source, image, evidence, args.output)
    elif args.command == "capture-profiles":
        capture_profiles(image, evidence)
    elif args.command == "capture-sessions":
        capture_sessions(image, evidence, args.output)
    elif args.command == "generate":
        generation(args.source, image, manifest, args.output, evidence, args.observed)
    elif args.command == "verify-bindings":
        verify_bindings(args.source, image, manifest, evidence)
    elif args.command == "verify-readers":
        reader_oracles(image, evidence)



if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as error:
        sys.exit(str(error))
