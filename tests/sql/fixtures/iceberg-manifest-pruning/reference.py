#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.
"""Run the eight Iceberg 1.12.0 tables against NovaRocks and Trino 484."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[3]
sys.path.insert(0, str(REPO / "docker/iceberg-rest"))
import trino_run
import trino_fixture as runtime
from trino_client_protocol_probe import Probe, ProbeFailure, write_json


class Deadline:
    def __init__(self, unix_ms, cleanup_ms):
        now = time.time_ns() // 1_000_000
        self.work = time.monotonic() + (unix_ms - now) / 1000
        self.cleanup = time.monotonic() + (cleanup_ms - now) / 1000

    def remaining_seconds(self, work=True):
        left = (self.work if work else self.cleanup) - time.monotonic()
        if left <= 0:
            raise ProbeFailure("Original reference deadline expired")
        return left

    def check(self):
        self.remaining_seconds()


class Reference(Probe):
    # Probe owns the Trino HTTP page collection. This private fixture has its
    # own container registration and the original System scenario clock.
    def __init__(self, args):
        self.args = args
        self.root = args.output
        self.repository = REPO
        self.env_file = args.env_file
        self.values = runtime.env_values(self.env_file)
        self.budget = Deadline(args.work_deadline_ms, args.complete_deadline_ms)
        self.image = args.image
        self.oracle = None
        self.sequence = 0

    def command(self, argv, label, *, data=None, check=True, cleanup=False, extra_env=None):
        self.sequence += 1
        directory = self.root / (f"{self.args.mode}-{self.sequence:04d}-" + label)
        directory.mkdir(exist_ok=False)
        command = [str(v) for v in argv]
        write_json(directory / "command.json", {"argv": command})
        environment = runtime.controlled_environment()
        # The host Java author's dependency resolution uses the caller's
        # existing Maven/JDK. Secrets remain in the environment of that author.
        if extra_env:
            environment.update(extra_env)
        result = runtime.communicate(
            command, timeout=self.timeout(cleanup), data=data, capture=True,
            environment=environment,
        )
        runtime.atomic_bytes(directory / "stdout", result.stdout or b"")
        runtime.atomic_bytes(directory / "stderr", result.stderr or b"")
        write_json(directory / "exit.json", {"returncode": result.returncode})
        if check and result.returncode:
            raise ProbeFailure(f"{label} exited {result.returncode}; see {directory}")
        return result

    def prepare_input(self):
        cp = self.root / "classpath.txt"
        self.command(
            ["mvn", "-B", "-f", HERE / "pom.xml",
             "org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath",
             "-Dmdep.outputFile=" + str(cp)],
            "resolve-java-classpath",
            extra_env={key: os.environ[key] for key in ("JAVA_HOME", "MAVEN_OPTS")
                       if key in os.environ},
        )
        artifacts = []
        for entry in cp.read_text().strip().split(os.pathsep):
            path = Path(entry).resolve(strict=True)
            with path.open("rb") as source:
                artifacts.append({"path": str(path), "sha256": hashlib.file_digest(source, "sha256").hexdigest()})
        write_json(self.root / "writer-classpath.json", artifacts)
        keys = {
            "FIXTURE_ICEBERG_REST_URI": "NOVAROCKS_ICEBERG_REST_URI",
            "FIXTURE_ICEBERG_WAREHOUSE": "NOVAROCKS_ICEBERG_REST_WAREHOUSE",
            "FIXTURE_S3_ENDPOINT": "AWS_S3_ENDPOINT",
            "FIXTURE_S3_ACCESS": "AWS_S3_ACCESS_KEY_ID",
            "FIXTURE_S3_SECRET": "AWS_S3_SECRET_ACCESS_KEY",
        }
        receipt = self.root / "writer.json"
        self.command(["java", "--class-path", cp.read_text().strip(),
                      HERE / "ManifestPruningWriter.java", self.args.namespace, receipt],
                     "write-parquet-fixtures", extra_env={key: self.values[source] for key, source in keys.items()})
        document = json.loads(receipt.read_text())
        if "1.12.0" not in document["iceberg"] or document["namespace"] != self.args.namespace:
            raise ProbeFailure("The independent writer used a different owned namespace or Iceberg version")
        return document["fixtures"]

    def start_reference(self):
        backend = runtime.Docker(timeout=min(90, self.timeout()))
        source = backend.inspect("image", self.image)
        image_id = source["Id"]
        write_json(self.root / "container-intent.json", {
            "name": self.args.name, "alias": self.image, "image_id": image_id,
        })
        self.oracle = trino_run.start(self.env_file, image_id, self.args.name,
                                      REPO / "tests/datasketches-tck/interop/trino/rest-catalog",
                                      backend=backend)
        write_json(self.root / "container-id.json", {"id": self.oracle, "image_id": image_id})
        while True:
            status = self.command(["docker", "exec", self.oracle, "curl", "-fsS",
                                   "http://localhost:8080/v1/info"], "ready", check=False)
            if not status.returncode and json.loads(status.stdout)["starting"] is False:
                write_json(self.root / "reported-trino.json", json.loads(status.stdout))
                return
            time.sleep(min(0.25, self.timeout()))

    def cleanup_reference(self):
        intent_path = self.root / "container-intent.json"
        if not intent_path.exists():
            return
        intent = json.loads(intent_path.read_text())
        if (intent.get("name") != self.args.name or intent.get("alias") != self.image
                or not re.fullmatch("sha256:[0-9a-f]{64}", intent.get("image_id", ""))):
            raise ProbeFailure("Trino cleanup found a different container intent")
        id_path = self.root / "container-id.json"
        backend = runtime.Docker(timeout=min(90, self.timeout(cleanup=True)))
        if id_path.exists():
            actual_id = json.loads(id_path.read_text())["id"]
            info = backend.inspect("container", actual_id, absent_ok=True)
        else:
            # Start may disappear after Docker accepts create. Reconcile only
            # the original run-owned name and verify the original image/label.
            info = backend.inspect("container", self.args.name, absent_ok=True)
            actual_id = info["Id"] if info else None
        if info:
            if (info.get("Id") != actual_id or info.get("Name") != "/" + self.args.name
                    or info.get("Image") != intent["image_id"]
                    or (info.get("Config", {}).get("Labels") or {}).get("org.novarocks.test") != "trino-fixture"):
                raise ProbeFailure("Refusing cleanup of a different Trino instance")
            backend.command(["container", "rm", "--force", actual_id])
            if backend.inspect("container", actual_id, absent_ok=True):
                raise ProbeFailure("Trino container still exists after cleanup")
        write_json(self.root / "container-exit.json", {"id": actual_id, "observed_absent": True})

    def paired(self, case, relation, version, predicate, expected):
        results = {}
        for engine, catalog in [("nova", self.args.nova_catalog), ("trino", "iceberg")]:
            sql = f"SELECT payload FROM {catalog}.{self.args.namespace}.{relation}"
            if version is not None:
                sql += f" FOR VERSION AS OF {version}"
            if predicate:
                sql += f" WHERE {predicate}"
            page = self.query(engine, sql, case, extra_headers={"X-Trino-Time-Zone": "UTC"})
            profile = None
            if "error" not in page:
                profile = self.query(engine, "EXPLAIN ANALYZE " + sql, case + "-executed-plan",
                                     extra_headers={"X-Trino-Time-Zone": "UTC"})
                if "error" in profile:
                    raise ProbeFailure(f"{engine} profile failed after SELECT for {case}: {profile['error']}")
            results[engine] = {"sql": sql, "select": page, "profile": profile}
        write_json(self.root / "comparison" / (case + ".json"), {"nova_expected": expected, **results})
        if results["nova"]["select"].get("error") or bag(results["nova"]["select"]) != expected:
            raise ProbeFailure(f"NovaRocks row bag differs from original inputs for {case}")
        return results["trino"]["select"]

    def verify(self, fixtures):
        clock = self.query("trino", "SELECT version(), current_timezone()", "version-timezone",
                           extra_headers={"X-Trino-Time-Zone": "UTC"})
        if clock.get("error") or clock["data"] != [["484", "UTC"]]:
            raise ProbeFailure(f"Expected Trino 484 in UTC: {clock}")
        write_json(self.root / "trino-version-timezone.json", clock)

        predicates = {
            "negative_day": ("ts = TIMESTAMP '1969-12-30 23:59:59.500000'",
                             lambda x: x == -86_400_500_000),
            "wide_integer": ("x = 1000000000", lambda x: x == 1_000_000_000),
            "minimum_integer": ("x < 100", lambda x: x < 100),
            "wrapped_hour": ("ts >= TIMESTAMP '1970-01-01 00:00:00'", lambda x: x >= 0),
            "promoted_integer": ("x = 1000000000", lambda x: x == 1_000_000_000),
            "bucketed_integer": ("x = 42", lambda x: x == 42),
            "recent_hour": ("ts >= TIMESTAMP '2026-05-03 09:00:00'",
                            lambda x: x >= 1_777_798_800_000_000),
            "fractional_negative_day": ("ts >= TIMESTAMP '1969-12-31 00:00:00'",
                                        lambda x: x >= -86_400_000_000),
        }
        for relation, (sql, matches) in predicates.items():
            all_rows = fixtures[relation]
            historical, current = all_rows
            if historical["snapshot"] == current["snapshot"]:
                raise ProbeFailure(f"{relation} lacks an actual historical endpoint")
            if relation == "promoted_integer":
                if historical["file"]["spec_id"] != current["file"]["spec_id"]:
                    raise ProbeFailure("INT and BIGINT inputs changed partition spec")
                if historical["file"]["schema_id"] == current["file"]["schema_id"]:
                    raise ProbeFailure("INT and BIGINT sources have the same schema identity")
            endpoints = [("current", None, all_rows)]
            if relation == "promoted_integer":
                endpoints.append(("explicit-current", current["snapshot"], all_rows))
            else:
                endpoints.append(("historical", historical["snapshot"], [historical]))
            for label, snapshot, rows in endpoints:
                name = f"{relation}-{label}"
                full = expected_bag(rows)
                require_reference(self.paired(name + "-full", relation, snapshot, None, full), full, name + "-full")
                selected = expected_bag(row for row in rows if matches(row["value"]))
                comparison = self.paired(name + "-filtered", relation, snapshot, sql, selected)
                trino = {
                    "minimum_integer": [],
                    "wrapped_hour": ["later"] if snapshot is None else [],
                    "promoted_integer": ["new_long"],
                    # Iceberg Java stores 1969-12-31 00:00:00.999999 in day -2.
                    "fractional_negative_day": ["noon"] if snapshot is None else [],
                }.get(relation, selected)
                require_reference(comparison, trino, name + "-filtered")
                if relation in ("minimum_integer", "wide_integer", "promoted_integer", "bucketed_integer"):
                    needle = historical["value"]
                    equality = expected_bag(row for row in rows if row["value"] == needle)
                    inclusion = self.paired(name + "-in", relation, snapshot, f"x IN ({needle}, 7)", equality)
                    if relation == "promoted_integer":
                        if inclusion.get("error"):
                            raise ProbeFailure(f"Trino promoted IN control could not be observed: {inclusion['error']}")
                    else:
                        require_reference(inclusion, equality, name + "-in")
                    if relation == "minimum_integer":
                        require_reference(self.paired(name + "-equal", relation, snapshot, f"x = {needle}", equality), equality, name + "-equal")

        old = fixtures["promoted_integer"][0]
        for name, predicate in [("unfiltered", ""), ("filtered", " WHERE x = 1000000000")]:
            stem = "promoted-old-" + name
            sql = (f"SELECT payload FROM iceberg.{self.args.namespace}.promoted_integer"
                   f" FOR VERSION AS OF {old['snapshot']}{predicate}")
            for prefix, end in [("", "-select"), ("EXPLAIN ANALYZE ", "-profile")]:
                result = self.query("trino", prefix + sql, stem + end,
                                    extra_headers={"X-Trino-Time-Zone": "UTC"})
                if result.get("error", {}).get("errorName") != "GENERIC_INTERNAL_ERROR":
                    raise ProbeFailure(f"Trino 484 old metadata comparison differs: {result}")
                write_json(self.root / "comparison" / (stem + end + ".json"), result)
        for label, predicate in [("full", None), ("filtered", "x = 1000000000")]:
            result = self.paired("pre-promotion-registration-" + label, "promoted_before_evolution", old["snapshot"], predicate, ["old_int"])
            require_reference(result, ["old_int"], "pre-promotion-registration-" + label)


def bag(page):
    if not all(len(row) == 1 and isinstance(row[0], str) for row in page["data"]):
        raise ProbeFailure(f"Expected one projected payload column: {page}")
    return sorted(row[0] for row in page["data"])


def expected_bag(rows):
    return sorted(row["payload"] for row in rows)


def require_reference(page, expected, label):
    if page.get("error") or bag(page) != sorted(expected):
        raise ProbeFailure(f"Unexpected Trino 484 row bag for {label}: {page}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("run", "cleanup"))
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--nova", required=True)
    parser.add_argument("--nova-catalog", required=True)
    parser.add_argument("--work-deadline-ms", type=int, required=True)
    parser.add_argument("--complete-deadline-ms", type=int, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]+", args.namespace):
        parser.error("invalid owned namespace")
    reference = Reference(args)
    if args.mode == "cleanup":
        reference.cleanup_reference()
        return
    fixtures = reference.prepare_input()
    reference.start_reference()
    reference.verify(fixtures)


if __name__ == "__main__":
    main()
