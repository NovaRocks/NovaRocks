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

"""Explicit, isolated HMS catalog fixture. All table data comes from the independent writer."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import uuid

HERE = Path(__file__).resolve().parent
VERSION = "4.0.1"
ROOTS = {"allowed/default": [11], "allowed/imports": [21, 22],
         "allowed/replacement": [31, 32], "outside": [91]}


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


writer = module("paimon_hms_writer", HERE / "fixture.py")


def sql(rows):
    values = ", ".join(f"({n}, 'one')" for n in rows)
    return f"""CREATE NAMESPACE paimon.sales;
CREATE TABLE paimon.sales.orders (order_id INT, dt STRING) PARTITIONED BY (dt)
TBLPROPERTIES ('file.format'='parquet','write-only'='true');
INSERT INTO paimon.sales.orders VALUES {values};
SELECT concat('PAIMON_HMS=', cast(order_id as string)) FROM paimon.sales.orders ORDER BY order_id;
"""


def publish_data(runtime, root):
    versions = writer.load_versions()
    image = writer.prepare_writer_image()["image_id"]
    answer = {}
    for prefix, rows in ROOTS.items():
        env = dict(os.environ, AWS_ACCESS_KEY_ID=runtime.access_key, AWS_SECRET_ACCESS_KEY=runtime.secret_key,
                   PAIMON_WAREHOUSE=root + "/" + prefix, PAIMON_S3_ENDPOINT=runtime.minio_endpoint_container)
        output = writer.run_command(writer.spark_command(runtime, versions, image), env=env, stdin=sql(rows),
                                    redactions=(runtime.access_key, runtime.secret_key)).stdout
        actual = [int(line.split("=")[1]) for line in output.splitlines() if line.startswith("PAIMON_HMS=")]
        if actual != rows:
            raise ValueError("Independent writer readback differs")
        answer[prefix] = actual
    return image, answer


def snapshots(runtime, root, inventory):
    facts = {}
    for prefix in ROOTS:
        table = prefix + "/sales.db/orders/"
        keys = [o["key"] for o in inventory if o["key"].startswith(table + "snapshot/snapshot-")]
        if len(keys) != 1:
            raise ValueError("Expected exactly one snapshot per table")
        raw = json.loads(writer.read_remote_object(runtime, root, keys[0]))
        fields = json.loads(writer.read_remote_object(runtime, root, table + "schema/schema-" + str(raw["schemaId"])))
        if raw["id"] < 1 or keys[0] != table + "snapshot/snapshot-" + str(raw["id"]):
            raise ValueError("Invalid snapshot identity")
        facts[prefix] = {"id": raw["id"], "fields": fields["fields"]}
    if facts["allowed/replacement"] != facts["allowed/imports"]:
        raise ValueError("Replacement must reuse the schema and snapshot number")
    return facts


def register(protocol, service, owner, action):
    hive = protocol.fixture
    files = {"admin.jar": hive.client_jar(service, HERE / "hms/Catalogs.java")}
    facts = hive.run_service("hms", hive.hms_command(service), owner, action, """
cp="/opt/hive/conf:/opt/hive/lib/*:$(/opt/hadoop/bin/hadoop classpath --glob)"
java -cp "admin.jar:$cp" Catalogs input.json "$1"
""", files)
    for catalog, prefix in [("hive", "default"), ("eu", "replacement" if action == "redirect" else "imports")]:
        if (facts[catalog]["catalog"] != catalog or
                facts[catalog]["location"] != owner["root"] + "/allowed/" + prefix + "/sales.db/orders"):
            raise ValueError("Wrong namespace or registered location")
    return facts


def prepare(protocol, folder, runtime):
    folder.mkdir(mode=0o700)
    config = {k: json.loads(v) for k, v in (line.split("=", 1) for line in
              Path(os.environ["NOVA_ENV_HIVE_COMPOSE_ENV"]).read_text().splitlines()
              if line and not line.startswith("#"))}
    if config["NOVA_HMS_SHARED_NETWORK"] != runtime.docker_network or not Path(config["NOVA_HMS_CONFIG"]).is_file():
        raise ValueError("HMS must run in the isolated writer environment")
    run = "hms-" + uuid.uuid4().hex
    definition = writer.sha256_file(Path(__file__))
    root = writer.make_scope(run, runtime.env_id, definition).warehouse_uri
    owner = {"root": root, "run": run, "definition": definition, "binding": writer.runtime_binding(runtime)}
    with writer.prefix_lock(root):
        if writer.collect_objects(runtime, root, allow_empty=True):
            raise ValueError("HMS sample root is not empty")
        protocol.fixture.publish(folder / "owner.json", owner)
        service = protocol.start(folder / VERSION, VERSION, config, prepare_tables=False)
        try:
            image, rows = publish_data(runtime, root)
        finally:
            inventory = writer.collect_objects(runtime, root, allow_empty=True)
            protocol.fixture.publish(folder / "inventory.json", inventory)
        facts = snapshots(runtime, root, inventory)
        registered = register(protocol, service, owner, "create")
        payload = dict(owner, version=VERSION, port=service.port, tables=registered, image=image,
                       snapshots=facts, rows=rows, inventory=writer.sha256_file(folder / "inventory.json"))
        protocol.fixture.publish(folder / "manifest.json", payload)
        writer.assert_artifacts_secret_free(folder, runtime)
        (folder / "READY").write_text(writer.sha256_file(folder / "manifest.json") + "\n")


def manage(protocol, folder, runtime, action):
    owner = protocol.read(folder / "owner.json")
    writer.require_binding(owner, runtime)
    root = writer.make_scope(owner["run"], runtime.env_id, owner["definition"]).warehouse_uri
    if root != owner["root"]:
        raise ValueError("HMS warehouse ownership changed")
    with writer.prefix_lock(root):
        service_root = folder / VERSION
        if action == "cleanup":
            protocol.retire(service_root, VERSION)
        inventory = folder / "inventory.json"
        current = writer.collect_objects(runtime, root, allow_empty=True)
        if current and (not inventory.is_file() or current != protocol.read(inventory)):
            raise ValueError("HMS fixture inventory drift")
        if action == "cleanup":
            (folder / "READY").unlink(missing_ok=True)
            if current:
                writer.cleanup_and_assert_empty(runtime, root, report_path=folder / "cleanup.json")
            return
        if not current or (folder / "READY").read_text().strip() != writer.sha256_file(folder / "manifest.json"):
            raise ValueError("Missing or modified publication")
        name = protocol.read(service_root / "owner.json")["name"]
        container = protocol.container_id(name)
        if not container or container != protocol.read(service_root / "server.json")["container"]:
            raise ValueError("HMS service ownership changed")
        service = protocol.service_at(VERSION, name, container)
        manifest = protocol.read(folder / "manifest.json")
        if (service.port != manifest["port"] or writer.sha256_file(inventory) != manifest["inventory"]
                or manifest["root"] != root or owner["definition"] != writer.sha256_file(Path(__file__))):
            raise ValueError("Different HMS publication")
        if action == "redirect":
            receipt = folder / "redirect.json"
            if receipt.exists():
                raise ValueError("Already redirected")
            protocol.fixture.publish(receipt, register(protocol, service, owner, action))
        elif register(protocol, service, owner, action) != manifest["tables"]:
            raise ValueError("HMS registrations changed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("prepare", "verify", "redirect", "cleanup"))
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args()
    backend = module("paimon_hms_protocol", HERE.parent / "iceberg-hive/protocol.py")
    runtime = writer.load_runtime(args.env_file.resolve())
    if args.action == "prepare":
        prepare(backend, args.run_dir.resolve(), runtime)
    else:
        manage(backend, args.run_dir.resolve(), runtime, args.action)
