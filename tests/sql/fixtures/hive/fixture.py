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


"""Own one ordinary Hive reference input on the shared MinIO and HMS services."""

import argparse
from dataclasses import dataclass
import functools
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import uuid
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import object_store as store

ROWS = {
    "hive": [[[3, None], [3, None], [8, "NULL"]], [[1, 7]], [[1, 10], [2, 25]], [[1, 2]], [[1, 11], [2, 24]]],
    "hive_named": [[[30, "named"], [80, None]], [[1, 70]], [[1, 100], [2, 250], [3, 50]], [[1, 20]], [[1, 110], [2, 240]]],
}


@dataclass(frozen=True)
class ProtocolService:
    version: str
    container: str
    name: str
    port: int


def endpoints(service=None):
    env = os.environ
    if env["NOVA_ENV_OBJECT_STORE_KIND"] != "minio" or env["NOVA_ENV_COMPOSE_PROJECT"] != "nr-fixture-shared":
        raise ValueError("The ordinary Hive fixture requires the shared MinIO deployment")
    if env["NOVA_ENV_HIVE_COMPOSE_PROJECT"] != "nr-fixture-hms":
        raise ValueError("Expected the dedicated shared HMS project")
    return {
        "network": env["NOVA_ENV_COMPOSE_NETWORK"],
        "s3": env["NOVAROCKS_SPARK_S3_ENDPOINT"],
        "s3_host": env["AWS_S3_ENDPOINT"],
        "hms": f"thrift://{service.name}:9083" if service else env["NOVAROCKS_HIVE_CONTAINER_URI"],
        "hms_host": f"thrift://127.0.0.1:{service.port}" if service else env["NOVAROCKS_ICEBERG_HMS_URI"],
    }


def definition(run, service=None):
    if uuid.UUID(hex=run).hex != run:
        raise ValueError("Invalid fixture run ID")
    catalogs = {}
    for alias, records in ROWS.items():
        prefix = f"nr-hive/{run}/{alias}"
        root = f"s3a://warehouse/{prefix}"
        files = {}
        for (name, fmt, location), rows in zip([
            ("flat_orders", "parquet", root + "/flat"),
            ("2025-12-31", "orc", root + "/orders/old"),
            ("2026-01-01", "parquet", f"s3a://novarocks/{prefix}/run-17"),
            ("refunds", "iceberg", root + "/refunds"),
            ("projected_orders", "parquet", root + "/projected/cn/03/2024/02/29/a"),
        ], records, strict=True):
            files[name] = {"format": fmt, "location": location, "rows": rows}
        files["nested_orders"] = {
            "format": "parquet", "location": root + "/nested",
            "rows": [[1, None, None, None],
                     [2, [7 if alias == "hive" else 70], [], {}],
                     [3, [None], [None, 5], {"x": 4, "y": None}]],
        }
        files["scalar_orders"] = {
            "format": "parquet", "location": root + "/scalar",
            "rows": [[2, 25 if alias == "hive" else 250, "é山z", "2500-01-01 00:00:00.123456"],
                     [3, 7 if alias == "hive" else 70, None, None]],
        }
        catalogs[alias] = {"catalog": "hive" if alias == "hive" else "nrh_" + run,
                           "location": root, "files": files}
    return {"run_id": run, "schema": f"sales_{run}", "catalogs": catalogs, "endpoints": endpoints(service)}


def inventory(run):
    objects = {}
    prefix = f"nr-hive/{run}/"
    for bucket in ("warehouse", "novarocks"):
        uri = f"s3://{bucket}"
        query = [("list-type", "2"), ("prefix", prefix)]
        tokens = set()
        while True:
            page = ET.fromstring(store.call("GET", uri, query=query))
            for entry in page.findall("s3:Contents", store.XML):
                key = entry.findtext("s3:Key", namespaces=store.XML)
                etag = entry.findtext("s3:ETag", namespaces=store.XML)
                path = f"{uri}/{key}"
                if not key or not key.startswith(prefix) or path in objects or not etag:
                    raise ValueError("Incomplete or out-of-scope fixture inventory")
                objects[path] = {"etag": etag, "size": int(entry.findtext("s3:Size", namespaces=store.XML))}
            if page.findtext("s3:IsTruncated", namespaces=store.XML) == "false":
                break
            token = page.findtext("s3:NextContinuationToken", namespaces=store.XML)
            if not token or token in tokens:
                raise ValueError("Invalid S3 inventory continuation")
            tokens.add(token)
            query = query[:2] + [("continuation-token", token)]
    return objects


def publish(path, value):
    with tempfile.TemporaryDirectory(dir=path.parent) as scratch:
        temp = Path(scratch) / "receipt"
        temp.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")
        os.link(temp, path)


def compose(service):
    key = "NOVA_ENV_HIVE_COMPOSE_" if service == "hms" else "NOVA_ENV_COMPOSE_"
    return ["docker", "compose", "--env-file", os.environ[key + "ENV"],
            "-p", os.environ[key + "PROJECT"], "-f", os.environ[key + "FILE"], "exec", "-T", service]


def run_service(service, command, payload, action, program, files):
    # Each invocation has its own working directory, even on shared services.
    bundle = io.BytesIO()
    with tarfile.open(fileobj=bundle, mode="w") as archive:
        for name, data in {"input.json": json.dumps(payload).encode(), **files}.items():
            entry = tarfile.TarInfo(name)
            entry.mode = 0o600
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))
    script = """
set -eu
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
tar xf -
""" + program
    result = subprocess.run([*command, "bash", "-c", script, "hive-input", action],
                            input=bundle.getvalue(), stdout=subprocess.PIPE)
    result.check_returncode()
    facts = [line[len("HIVE_FACTS="):] for line in result.stdout.decode().splitlines()
             if line.startswith("HIVE_FACTS=")]
    if len(facts) != 1:
        raise RuntimeError(f"Expected exactly one readback from {service}")
    return json.loads(facts[0])


def files(data, action):
    defaults = Path(os.environ["NOVAROCKS_SPARK_DEFAULTS"]).read_bytes()
    return run_service("spark", compose("spark"), data, action,
                       '/opt/spark/bin/spark-submit --properties-file spark.conf files.py input.json "$1"',
                       {"files.py": (HERE / "files.py").read_bytes(), "spark.conf": defaults})


def hms_command(service):
    return ["docker", "exec", "-i", service.container] if service else compose("hms")


@functools.cache
def client_jar(service, source=None):
    # Compile against the exact service distribution. Hive 3 does not accept
    # the engine parameter on column statistics requests.
    versions = json.loads((HERE.parents[3] / "docker/fixture-inputs/versions.json").read_text())
    builder = versions["images"]["gradle-builder"]["variants"]["linux/amd64"]["alias"]
    version = service.version if service else versions["images"]["hive-base"]["version"]
    collect = """
set -eu
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
tar xf -
test -f "/opt/hive/lib/hive-common-$1.jar"
tar -chf - Catalogs.java Statistics.java /opt/hive/lib/hive-standalone-metastore*.jar \
    /opt/hive/lib/{libthrift,jackson-annotations,jackson-core,jackson-databind}-*.jar \
    /opt/hadoop/share/hadoop/common/hadoop-common-*.jar
"""
    compile_client = """
set -eu
cd "$(mktemp -d)"
tar xf -
javac --release 8 -proc:none -cp 'opt/hive/lib/*:opt/hadoop/share/hadoop/common/*' Catalogs.java Statistics.java
jar cf admin.jar Catalogs.class Statistics.class && cat admin.jar
"""
    sources = io.BytesIO()
    with tarfile.open(fileobj=sources, mode="w") as archive:
        archive.add(source or HERE / "Catalogs.java", arcname="Catalogs.java")
        archive.add(HERE / ("v" + version.split(".")[0]) / "Statistics.java", arcname="Statistics.java")
    with tempfile.TemporaryFile() as bundle:
        subprocess.run([*hms_command(service), "bash", "-c", collect, "collect", version],
                       input=sources.getvalue(), stdout=bundle, check=True)
        bundle.seek(0)
        bytecode = subprocess.check_output([
            "docker", "run", "--rm", "--pull", "never", "--platform", "linux/amd64", "--network", "none",
            "-i", "--entrypoint", "/bin/bash", builder, "-c", compile_client,
        ], stdin=bundle)
    if not bytecode.startswith(b"PK"):
        raise ValueError("HMS builder returned invalid jar data")
    return bytecode


def metastore(data, action, service):
    return run_service("hms", hms_command(service), data, action, """
cp="/opt/hive/conf:/opt/hive/lib/*:$(/opt/hadoop/bin/hadoop classpath --glob)"
java -cp "admin.jar:$cp" Catalogs input.json "$1"
""", {"admin.jar": client_jar(service)})


def prepare(folder, service=None):
    folder.mkdir(mode=0o700)
    data = definition(uuid.uuid4().hex, service)
    if inventory(data["run_id"]):
        raise RuntimeError("Hive run prefix already exists")
    publish(folder / "owned.json", data)
    physical = files(data, "create")
    publish(folder / "files.json", physical)
    if physical["hive"]["refunds"]["table_uuid"] == physical["hive_named"]["refunds"]["table_uuid"]:
        raise ValueError("Expected two independent Iceberg tables")
    data["physical"] = physical
    publish(folder / "registering.json", {"run_id": data["run_id"]})
    metadata = metastore(data, "create-protocol" if service else "create", service)
    if service:
        removed = metadata.pop("removed")
        if removed != {alias: "2026-01-02" for alias in ROWS}:
            raise ValueError("Incomplete partition removal probe")
        publish(folder / "removed.json", removed)
    publish(folder / "hms.json", metadata)
    if files(data, "read") != physical:
        raise ValueError("Files or current Iceberg pointer changed during preparation")
    objects = inventory(data["run_id"])
    for alias, side in data["catalogs"].items():
        for obj in side["files"].values():
            prefix = obj["location"].replace("s3a:", "s3:", 1) + "/"
            if not any(key.startswith(prefix) and value["size"] for key, value in objects.items()):
                raise ValueError(f"Missing objects for {alias}: {prefix}")
    # Source rows are private to the producer. Readers never derive expected answers from this file.
    publish(folder / "ready.json", {
        "version": 1, "run_id": data["run_id"], "schema": data["schema"],
        "endpoints": data["endpoints"], "catalogs": metadata, "objects": objects,
        "evidence": ["owned.json", "files.json", "hms.json"],
    })


def cleanup(folder, service=None):
    if (folder / "cleaned.json").exists():
        return
    owned = json.loads((folder / "owned.json").read_text())
    data = definition(owned["run_id"], service)
    if data != owned:
        raise ValueError("Run ownership or service endpoints changed")
    ready = folder / "ready.json"
    if ready.exists():
        ready.rename(folder / "retired.json")
    attempt = folder / ("cleanup-" + uuid.uuid4().hex)
    attempt.mkdir()
    objects = inventory(data["run_id"])
    publish(attempt / "before.json", objects)
    if (folder / "retired.json").exists() and not (folder / "dropping.json").exists():
        receipt = json.loads((folder / "retired.json").read_text())
        data["physical"] = json.loads((folder / "files.json").read_text())
        actual = metastore(data, "verify", service)
        publish(attempt / "hms.json", actual)
        if objects != receipt["objects"] or actual != receipt["catalogs"]:
            raise ValueError("Hive input changed during use; inventory retained for investigation")
    if (folder / "registering.json").exists():
        if not (folder / "dropping.json").exists():
            publish(folder / "dropping.json", {"run_id": data["run_id"]})
        metastore(data, "cleanup", service)
    for uri in inventory(data["run_id"]):
        store.call("DELETE", uri)
    remaining = inventory(data["run_id"])
    publish(attempt / "after.json", remaining)
    if remaining:
        raise RuntimeError("Cleanup left objects in the owned Hive prefixes")
    publish(folder / "cleaned.json", {"run_id": data["run_id"]})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "cleanup"))
    parser.add_argument("--run-dir", required=True, type=Path)
    args = parser.parse_args()
    {"prepare": prepare, "cleanup": cleanup}[args.action](args.run_dir)
