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

"""Pure fixture entry rendering and worktree-side requests to the runtime owner."""
"""Render ordinary role inputs, without external fixture operations."""

import hashlib
import json
from pathlib import Path
import re
import socket
from tempfile import NamedTemporaryFile

LOCAL_RANGES = {
    "trino": 8640, "fe_http": 8240,
    "be_grpc": 9280, "be_control_grpc": 9480, "be_http": 8440,
    "be1_grpc": 9680, "be1_control_grpc": 9880, "be1_http": 10080,
    "be2_grpc": 10280, "be2_control_grpc": 10480, "be2_http": 10680,
}
STABLE_ROLE_SLOTS = {
    "coordinator": "fe",
    "worker0": "be0",
    "worker1": "be1",
    "worker2": "be2",
}


class PortUnavailable(ValueError):
    pass


def cloud_base(config):
    return f"s3://{config['bucket']}/{config['root_prefix']}"


def text_file(directory: Path, name: str, text: str) -> None:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", dir=path.parent, encoding="utf-8", delete=False) as handle:
            temporary = Path(handle.name)
            handle.write(text)
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def write_properties(root, filename, properties, *, launcher=False):
    def escape(value):
        text = (str(value).replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r")
                .replace("\t", "\\t").replace("\f", "\\f"))
        if launcher:
            return text
        # Java Properties.load(InputStream) reads Latin-1. The Launcher node
        # reader keeps UTF-8 instead and does not combine surrogate escapes.
        return "".join(
            c if ord(c) < 128 else "".join(
                f"\\u{int.from_bytes(octets[i:i + 2], 'big'):04x}"
                for octets in [c.encode("utf-16-be")] for i in range(0, len(octets), 2)
            )
            for c in text
        )

    text_file(root, filename, "".join(f"{key}={escape(value)}\n" for key, value in sorted(properties.items())))


def fixture_environment(env_id):
    return "fixture_" + hashlib.sha256(env_id.encode()).hexdigest()[:16]


def fixture_role_endpoints(env_id, ports):
    environment = fixture_environment(env_id)
    endpoints = {}
    for instance, slot in STABLE_ROLE_SLOTS.items():
        port_prefix = "be" if slot == "be0" else slot
        facts = {"installation_id": f"{environment}-{slot}",
                 "http_port": ports[port_prefix + "_http"]}
        if instance == "coordinator":
            facts.update(local_sql_port=ports["trino"], local_sql_user="root")
        else:
            facts["native_port"] = ports[port_prefix + "_grpc"]
            facts["control_port"] = ports[port_prefix + "_control_grpc"]
        endpoints[instance] = facts
    return endpoints


def render_roles(role_paths: dict[str, Path], data_paths: dict[str, Path], env_id: str, ports: dict, *,
                 state_store_path, rest, rest_mv, region, path_style, object_store=None, native_endpoint=None) -> None:
    storage = {"fs.s3.enabled": "true", "s3.endpoint": "${ENV:AWS_S3_ENDPOINT}",
               "s3.region": region, "s3.path-style-access": path_style}
    extension = {}
    scopes = []
    if object_store:
        scopes = [cloud_base(object_store)]
        storage["s3.endpoint"] = native_endpoint
        extension.update({"s3.storage-protocol": "oss", "s3.credential-source": "aliyun-ecs-ram-role", "s3.role-name": object_store["role_name"],
                          "s3.metadata.scope-prefixes-file": "storage-scope.json",
                          "s3.data.scope-prefixes-file": "storage-scope.json"})
    else:
        storage.update({"s3.aws-access-key": "${ENV:AWS_S3_ACCESS_KEY_ID}",
                        "s3.aws-secret-key": "${ENV:AWS_S3_SECRET_ACCESS_KEY}"})

    environment = fixture_environment(env_id)
    for instance, endpoint in fixture_role_endpoints(env_id, ports).items():
        front = instance == "coordinator"
        root = role_paths[instance]
        settings = {
            "coordinator": str(front).lower(),
            "http-server.http.port": endpoint["http_port"],
            "discovery.uri": "${ENV:NOVA_TRINO_DISCOVERY_URI}",
            "internal-communication.shared-secret": "${ENV:NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET}",
            "catalog.management": "static",
        }
        if front:
            settings["node-scheduler.include-coordinator"] = "false"
        if rest_mv is None:
            settings["catalog.disabled-catalogs"] = "ice_rest_mv"
        write_properties(root, "config.properties", settings)
        write_properties(root, "node.properties", {
            "node.environment": environment,
            "node.id": endpoint["installation_id"],
            "node.data-dir": data_paths[instance],
            "node.internal-address": "${ENV:NOVA_TRINO_NODE_ADDRESS}",
            "node.bind-ip": "0.0.0.0",
        }, launcher=True)
        sidecar = {
            "novarocks.public-source.node.internal-address": "env:NOVA_TRINO_NODE_ADDRESS",
        }
        if front:
            sidecar.update({
                "novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms": 1000,
                "novarocks.runtime.query-control-task-update-rpc-timeout-ms": 5000,
                "novarocks.runtime.query-control-task-update-retry-error-duration-ms": 30000,
                "novarocks.runtime.query-control-task-update-retry-initial-backoff-ms": 100,
                "novarocks.runtime.query-control-task-update-retry-max-backoff-ms": 1000,
                "novarocks.state-store.path": state_store_path,
                "novarocks.state-store.cluster-id": env_id,
                "novarocks.local-client.port": endpoint["local_sql_port"],
                "novarocks.local-client.user": endpoint["local_sql_user"],
            })
        else:
            sidecar.update({
                "novarocks.internal-communication.control-port": endpoint["control_port"],
                "novarocks.internal-communication.port": endpoint["native_port"],
            })
        write_properties(root, "novarocks.properties", sidecar)
        text_file(root, "jvm.config",
                  "-server\n-XX:+ExitOnOutOfMemoryError\n-Djdk.attach.allowAttachSelf=true\n")

        for name, catalog, uri in (
            ("ice_rest", rest, "${ENV:NOVAROCKS_ICEBERG_REST_URI}"),
            ("ice_rest_mv", rest_mv, "${ENV:NOVAROCKS_ICEBERG_REST_MV_URI}"),
        ):
            if catalog is not None:
                write_properties(root, f"catalog/{name}.properties", {
                    "connector.name": "iceberg", "iceberg.catalog.type": "rest",
                    "iceberg.rest-catalog.uri": uri,
                    "iceberg.rest-catalog.warehouse": catalog["warehouse"], **storage,
                })
                write_properties(root, f"novarocks/catalog-extensions/{name}.properties", extension)
        text_file(root, "novarocks/catalog-extensions/storage-scope.json", json.dumps(scopes) + "\n")
        # The stock image uses its own UID. Role inputs expose references, so
        # only the separately published environment needs owner-only access.
        root.chmod(0o755)
        for path in root.rglob("*"):
            path.chmod(0o755 if path.is_dir() else 0o644)


def environment_identity(workspace: Path) -> str:
    slug = re.sub('[^a-z0-9]+', '-', workspace.name.lower()).strip('-')[:24] or 'novarocks'
    return slug + '-' + hashlib.sha1(str(workspace).encode()).hexdigest()[:8]


def port_available(port: int) -> bool:
    with socket.socket() as probe:
        try:
            probe.bind(('127.0.0.1', port))
            return True
        except OSError:
            return False


def choose_ports(names: dict[str, int], offset: int, ranges: dict[str, int] | None = None, *, reserved: set[int] | None = None) -> dict[str, int]:
    result = {}
    reserved = reserved or set()
    for name, base in names.items():
        count = (ranges or {}).get(name, 199) + 1
        for index in range(count):
            port = base + (offset + index) % count
            if port not in result.values() and port not in reserved and port_available(port):
                result[name] = port
                break
        else:
            raise PortUnavailable(name)
    return result
