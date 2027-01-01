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

"""Prepare or retire three isolated Hive Metastores on the shared MinIO network."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests/sql/fixtures/hive"))
import fixture

VERSIONS = ("3.1.3", "4.0.0", "4.0.1")
LABEL = "novarocks.hive.protocol"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def read(file):
    return json.loads(file.read_text())


def image(version):
    key = "hive-metastore" + ("" if version == "4.0.0" else "-" + version.replace(".", ""))
    recipes = read(ROOT / "docker/fixture-inputs/versions.json")["derived_images"]
    return recipes[key]["variants"]["linux/amd64"]["alias"]


def container_id(name):
    ids = docker("ps", "--all", "--no-trunc", "--filter", f"label={LABEL}={name}",
                 "--format", "{{.ID}}").splitlines()
    if not ids:
        return None
    if len(ids) != 1 or docker("inspect", "-f", "{{.Name}}", ids[0]) != "/" + name:
        raise ValueError(f"Ambiguous protocol fixture ownership for {name}")
    return ids[0]


def service_at(version, name, container):
    host, port = docker("port", container, "9083/tcp").split(":")
    if host != "127.0.0.1":
        raise ValueError("HMS must use a dedicated loopback port")
    return fixture.ProtocolService(version, container, name, int(port))


def start(folder, version, config, *, prepare_tables=True):
    folder.mkdir(mode=0o700)
    name = "nr-hms-" + uuid.uuid4().hex
    reference = image(version)
    image_id = docker("image", "inspect", "-f", "{{.Id}}", reference)
    # Save the owner before docker create so interrupted starts are recoverable.
    fixture.publish(folder / "owner.json", {"name": name, "version": version, "image_id": image_id})
    options = ("-Djavax.jdo.option.ConnectionURL=jdbc:derby:/opt/hive/data/metastore_db;create=true "
               "-Dhive.metastore.warehouse.dir=file:///opt/hive/data/warehouse "
               "-Dmetastore.warehouse.dir=file:///opt/hive/data/warehouse")
    container = docker(
        "create", "--pull", "never", "--platform", "linux/amd64", "--name", name,
        "--network", config["NOVA_HMS_SHARED_NETWORK"], "--label", f"{LABEL}={name}",
        "-p", "127.0.0.1::9083", "-e", "SERVICE_NAME=metastore", "-e", "SERVICE_OPTS=" + options,
        "--mount", f"type=bind,src={config['NOVA_HMS_CONFIG']},dst=/opt/hive/conf/core-site.xml,readonly",
        image_id,
    )
    if container_id(name) != container:
        raise ValueError("HMS container ownership changed")
    docker("start", container)
    service = service_at(version, name, container)
    # Match the existing Compose health window. Use the container's listener
    # as the readiness signal, not Docker's host-side TCP forwarder.
    for _ in range(24):
        if subprocess.run(["docker", "exec", container, "bash", "-c", "echo >/dev/tcp/127.0.0.1/9083"],
                          stderr=subprocess.DEVNULL).returncode == 0:
            break
        if docker("inspect", "-f", "{{.State.Running}}", container) != "true":
            raise RuntimeError(f"HMS {version} exited before startup")
        time.sleep(5)
    else:
        raise TimeoutError(f"HMS {version} did not become ready")
    actual = docker("exec", container, "bash", "-c",
                    'java -cp "/opt/hive/conf:/opt/hive/lib/*:$(/opt/hadoop/bin/hadoop classpath --glob)" '
                    'org.apache.hive.common.util.HiveVersionInfo')
    reported = [line for line in actual.splitlines() if line.startswith("Hive ")]
    if reported != [f"Hive {version}"] or docker("inspect", "-f", "{{.Image}}", container) != image_id:
        raise ValueError(f"Unexpected HMS distribution for {version}")
    fixture.publish(folder / "server.json", {"distribution": reported[0], "container": container,
                                              "image_id": image_id, "port": service.port})
    if not prepare_tables:
        return service
    data = folder / "input"
    fixture.prepare(data, service)
    return {"version": version, "image_id": image_id, "container": container,
            "removed": read(data / "removed.json")["hive"], "prepared": read(data / "ready.json")}


def prepare(root):
    endpoints = fixture.endpoints()
    lines = Path(os.environ["NOVA_ENV_HIVE_COMPOSE_ENV"]).read_text().splitlines()
    config = {key: json.loads(value) for key, value in
              (line.split("=", 1) for line in lines if line and not line.startswith("#"))}
    if config["NOVA_HMS_SHARED_NETWORK"] != endpoints["network"] or not Path(config["NOVA_HMS_CONFIG"]).is_file():
        raise ValueError("Load the generated HMS and MinIO environment for this deployment")
    root.mkdir(mode=0o700)
    services = [start(root / v, v, config) for v in VERSIONS]
    fixture.publish(root / "matrix.json", {"version": 1, "services": services})


def retire(folder, version):
    owner_file = folder / "owner.json"
    if not owner_file.exists() or (folder / "cleaned.json").exists():
        return
    owner = read(owner_file)
    name = owner["name"]
    if owner["version"] != version or name != "nr-hms-" + uuid.UUID(hex=name.removeprefix("nr-hms-")).hex:
        raise ValueError("Unexpected HMS fixture identity")
    container = container_id(name)
    data = folder / "input"
    if container and docker("inspect", "-f", "{{.Image}}", container) != owner["image_id"]:
        raise ValueError("HMS service image changed during use")
    if (data / "owned.json").exists() and not (data / "cleaned.json").exists():
        server = read(folder / "server.json")
        if container != server["container"]:
            raise ValueError("Cannot retire data without the original HMS service")
        fixture.cleanup(data, service_at(version, name, container))
    if container:
        docker("rm", "--force", "--volumes", container)
    fixture.publish(folder / "cleaned.json", owner)


def cleanup(root):
    if not root.is_dir():
        raise ValueError("Missing HMS matrix directory")
    ready = root / "matrix.json"
    if ready.exists():
        ready.rename(root / "retired.json")
    failures = []
    for version in reversed(VERSIONS):
        try:
            retire(root / version, version)
        except (OSError, subprocess.SubprocessError, KeyError, ValueError, RuntimeError) as error:
            failures.append(f"{version}: {error}")
    if failures:
        raise RuntimeError("HMS cleanup incomplete: " + ", ".join(failures))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "cleanup"))
    parser.add_argument("--run-dir", required=True, type=Path)
    args = parser.parse_args()
    {"prepare": prepare, "cleanup": cleanup}[args.action](args.run_dir)
