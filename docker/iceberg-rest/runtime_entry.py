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

"""Pure fixture entry rendering and worktree-side requests to the runtime owner."""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import socket
import subprocess
import sys
import time
from typing import Any
from urllib.parse import urlsplit

import fixture_runtime as runtime
import machine_runtime as machine
import entry_publication as publication
import oss_ops

HERE = Path(__file__).resolve().parent
LOCAL_RANGES = {
    "trino": 8640, "fe_grpc": 9080, "fe_http": 8240,
    "be_grpc": 9280, "be_control_grpc": 9480, "be_http": 8440,
    "be1_grpc": 9680, "be1_control_grpc": 9880, "be1_http": 10080,
    "be2_grpc": 10280, "be2_control_grpc": 10480, "be2_http": 10680,
}
ROLE_ETC_VARIABLES = {
    "fe": "NOVAROCKS_FE_ETC_DIR",
    "be0": "NOVAROCKS_BE_ETC_DIR",
    "be1": "NOVAROCKS_BE1_ETC_DIR",
    "be2": "NOVAROCKS_BE2_ETC_DIR",
}
MANAGED = """NOVA_ENV_CONFIG_FILE NOVA_ENV_ID NOVA_ENV_SHARED_DOCKER NOVA_ENV_COMPOSE_PROJECT
NOVA_ENV_RUNTIME_DIR NOVA_ENV_CURRENT_DIR NOVA_ENV_REST_ENV_FILE NOVA_ENV_MANIFEST NOVA_ENV_README
NOVA_ENV_COMPOSE_FILE NOVA_ENV_COMPOSE_ENV NOVA_ENV_MINIO_PORT NOVA_ENV_MINIO_CONSOLE_PORT
NOVA_ENV_REST_PORT NOVA_ENV_SPARK_UI_PORT NOVA_ENV_TRINO_PORT NOVA_ENV_MYSQL_PORT NOVA_ENV_FE_GRPC_PORT
NOVA_ENV_REST_MV_PORT NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI NOVAROCKS_SPARK_REST_MV_URI
NOVAROCKS_ICEBERG_REST_MV_URI NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE
NOVA_ENV_FE_HTTP_PORT NOVA_ENV_BE_GRPC_PORT NOVA_ENV_BE_CONTROL_GRPC_PORT NOVA_ENV_BE_HTTP_PORT NOVAROCKS_NATIVE_SHARED_SECRET
AWS_S3_ENDPOINT AWS_S3_ACCESS_KEY_ID AWS_S3_SECRET_ACCESS_KEY MINIO_ROOT_USER MINIO_ROOT_PASSWORD
AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
AWS_REQUEST_CHECKSUM_CALCULATION AWS_RESPONSE_CHECKSUM_VALIDATION
iceberg_object_store_credential_name iceberg_object_store_credential_generation CATALOG_WAREHOUSE_URI
NOVAROCKS_ICEBERG_TEST_WAREHOUSE NOVAROCKS_ICEBERG_REST_URI NOVA_ENV_REST_SERVER_WAREHOUSE_URI
NOVA_ENV_REST_WAREHOUSE_URI NOVAROCKS_ICEBERG_REST_WAREHOUSE NOVA_ENV_SHARED_BENCHMARK_ROOT
NOVA_ENV_BENCHMARK_BUILD_TIMEOUT_SECONDS
NOVAROCKS_STATE_STORE_PATH NOVAROCKS_SQL_TEST_CONFIG NOVAROCKS_ICE_REST_CATALOG_SQL
NOVA_TRINO_NODE_ADDRESS NOVA_TRINO_DISCOVERY_URI
NOVAROCKS_SPARK_IMAGE NOVA_ENV_SPARK_VERSION NOVA_ENV_ICEBERG_VERSION NOVAROCKS_SPARK_UI
NOVAROCKS_SPARK_REST_URI NOVAROCKS_SPARK_S3_ENDPOINT NOVAROCKS_SPARK_DEFAULTS
NOVAROCKS_SPARK_V3_SMOKE_SQL NOVAROCKS_SPARK_SQL NOVA_FIXTURE_INPUT_BOM NOVA_FIXTURE_INPUT_LOCK_SHA256
NOVA_ENV_OBJECT_STORE_RUNTIME NOVA_ENV_CATALOG_RUNTIME NOVA_ENV_OBJECT_STORE_CONTAINER
NOVA_ENV_SHARED_COMPOSE_PROJECT NOVA_ENV_SHARED_REST_WAREHOUSE_URI NOVA_ENV_PUBLICATION_HOOK_CONTROL_URI
NOVA_FIXTURE_MACHINE_ID NOVA_FIXTURE_MACHINE_DAEMON NOVA_FIXTURE_MACHINE_VERSION NOVA_FIXTURE_MACHINE_GENERATION
NOVA_FIXTURE_MACHINE_ROOT NOVAROCKS_PAIMON_DOCKER_NETWORK NOVA_FIXTURE_SCRATCH_TTL_SECONDS
NOVA_FIXTURE_MAX_RUN_SECONDS NOVA_FIXTURE_CLEANUP_GRACE_SECONDS""".split()
MANAGED += list(ROLE_ETC_VARIABLES.values())
MANAGED += ["NOVA_ENV_" + name.upper() + "_PORT" for name in LOCAL_RANGES if name.startswith(("be1_", "be2_"))]
MANAGED += "NOVA_ENV_OBJECT_STORE_CONFIG NOVA_ENV_OBJECT_STORE_KIND NOVA_OSS_ROLE_NAME NOVA_OSS_OPS_PYTHON iceberg_object_store_credential_mode iceberg_object_store_metadata_credential_name iceberg_object_store_data_credential_name oss_region oss_path_style".split()


def cloud_generation(config):
    return "v1-" + hashlib.sha256(json.dumps(config, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def cloud_base(config):
    return f"s3://{config['bucket']}/{config['root_prefix']}"


def text_file(directory: Path, name: str, text: str) -> None:
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o600)


def json_string(value: Any) -> str:
    return json.dumps(str(value), ensure_ascii=False)


def model_hash(repo: Path) -> str:
    result = hashlib.sha256()
    for relative in sorted(("docker/iceberg-rest/templates/catalog.yml", "docker/iceberg-rest/templates/object-store.yml", "docker/iceberg-rest/spark/Dockerfile")):
        name, content = relative.encode(), (repo / relative).read_bytes()
        result.update(len(name).to_bytes(8, "little")); result.update(name)
        result.update(len(content).to_bytes(8, "little")); result.update(content)
    return result.hexdigest()


def storage_root(uri: str) -> str:
    """Canonical directory spelling without changing the physical S3 key."""
    if not isinstance(uri, str) or any(ord(char) <= 32 or char.isspace() for char in uri):
        raise runtime.RuntimeFailure("InvalidConfiguration", "storage root must be an S3 directory")
    parsed = urlsplit(uri)
    if (parsed.scheme != "s3" or not parsed.netloc or parsed.query or parsed.fragment
            or any(char in uri for char in "%*?#") or "@" in parsed.netloc or ":" in parsed.netloc):
        raise runtime.RuntimeFailure("InvalidConfiguration", "storage root must be an unambiguous s3://bucket/prefix")
    key = parsed.path.removeprefix("/")
    if key.endswith("/"):
        key = key[:-1]
    if not key or any(part in ("", ".", "..") for part in key.split("/")):
        raise runtime.RuntimeFailure("InvalidConfiguration", "storage root contains an ambiguous path component")
    return f"s3://{parsed.netloc}/{key}/"


def root_contains(root: str, child: str) -> bool:
    outer, inner = urlsplit(storage_root(root)), urlsplit(storage_root(child))
    left, right = outer.path.strip("/").split("/"), inner.path.strip("/").split("/")
    return outer.netloc == inner.netloc and right[:len(left)] == left


def storage_domains(config: dict, record: dict, *, shared: bool) -> dict:
    """Validate only known roots on the same object store, never common ancestors."""
    owner = record if shared else record.get("external_minio")
    if not owner:
        return {}
    independent = {service: storage_root(uri) for service, uri in owner["server_warehouses"].items()}
    independent["benchmark"] = storage_root(owner["config"]["benchmark_root"])
    owned_children = {}
    if shared:
        env_id = config["env_id"]
        cloud = owner["config"].get("object_store")
        independent.update(worktree=storage_root(cloud_base(cloud) + f"worktrees/{env_id}" if cloud else f"s3://novarocks/{env_id}"),
                           private_catalog=storage_root(cloud_base(cloud) + f"catalogs/{env_id}" if cloud else f"s3://warehouse/{env_id}"))
        for name, uri in config["warehouses"].items():
            base = independent["private_catalog" if name in ("rest_client", "rest_mv_client") else "worktree"]
            if not root_contains(base, uri):
                raise runtime.RuntimeFailure("InvalidConfiguration", "configured warehouse leaves its exact worktree storage root")
    else:
        # A private REST stack using shared MinIO owns children of the original
        # run root; those are intentional containment, not independent domains.
        run_root = storage_root(record["run_context"]["identity"]["scope_root"])
        independent["run_root"] = run_root
        for name, uri in config["warehouses"].items():
            canonical = storage_root(uri)
            if not root_contains(run_root, canonical):
                raise runtime.RuntimeFailure("InvalidConfiguration", "private warehouse leaves its original run storage root")
            owned_children[name] = canonical
    items = list(independent.items())
    for index, (name, root) in enumerate(items):
        for other, candidate in items[index + 1:]:
            if root_contains(root, candidate) or root_contains(candidate, root):
                raise runtime.RuntimeFailure("InvalidConfiguration", f"independent storage domains overlap: {name}, {other}")
    return {"independent": independent, "owned_children": owned_children}


def render_entry(context: dict[str, Any], staging_dir: Path) -> list[str]:
    """Write text only. Paths name the final immutable publication."""
    staging = Path(staging_dir)
    staging.mkdir(parents=True, exist_ok=True)
    config = context["config"]
    publication_dir = Path(context["publication_dir"])
    stable = Path(context["stable_runtime_dir"])
    role_paths = {instance: publication_dir / publication.role_etc_path(instance)
                  for instance in publication.ROLE_INSTANCES}
    data_paths = {instance: stable / "data" / instance for instance in publication.ROLE_INSTANCES}
    env_id = context.get("env_id", context["worktree"])
    ready = bool(context["ready"])
    shared = config.get("shared_docker", True)
    repo = Path(config["repo_root"])
    manifest = {
        "ready": ready, "workspace_root": config["workspace_root"], "config_file": config["config_file"],
        "env_id": env_id, "shared_docker": shared, "runtime_dir": str(stable),
        "current_dir": config["current_link"] if config["update_current"] else str(stable),
        "benchmark_fixture": config["benchmark"], "fixture_inputs": config["fixture_inputs"],
        "runtime": {"profile": context.get("profile", "stock"), "control_uri": context.get("control_uri"),
                    "template_model_sha256": context.get("template_model_sha256"),
                    "publication_dir": str(publication_dir), "entry_root": str(stable),
                    "producer_receipt": context.get("producer_receipt")},
    }
    exports = {
        "NOVAROCKS_WORKSPACE_ROOT": config["workspace_root"], "NOVA_ENV_CONFIG_FILE": config["config_file"],
        "NOVA_ENV_ID": env_id, "NOVA_ENV_SHARED_DOCKER": str(shared).lower(),
        "NOVA_ENV_READY": str(ready).lower(), "NOVA_ENV_RUNTIME_DIR": str(stable),
        "NOVA_ENV_CURRENT_DIR": manifest["current_dir"], "NOVA_ENV_REST_ENV_FILE": str(publication_dir / "env.sh"),
        "NOVA_ENV_MANIFEST": str(publication_dir / "manifest.json"), "NOVA_ENV_README": str(publication_dir / "README.md"),
        "NOVA_ENV_SHARED_BENCHMARK_ROOT": config["benchmark"]["shared_root"],
        "NOVA_ENV_BENCHMARK_BUILD_TIMEOUT_SECONDS": config["benchmark"]["build_timeout_seconds"],
    }
    files = publication.files_for_renderer(context.get("renderer_revision", publication.RENDERER_REVISION))
    for name in files:
        text_file(staging, name, "# Fixture is not ready; run docker/iceberg-rest/up.sh.\n")
    if ready:
        record = context["machine"] if shared else context["private_record"]
        external = record.get("external_minio")
        machine_record = record if shared else external
        endpoint = machine.endpoints(record) if shared else runtime.endpoints(record)
        cloud = record["config"].get("object_store") if shared else None
        if cloud and cloud != config.get("object_store"):
            raise runtime.RuntimeFailure("MachineVersionMismatch", "worktree object store differs from machine configuration")
        credentials = None if cloud else (record["credentials"] if shared else record["config"]["credentials"])
        server_warehouses = {service: storage_root(uri) for service, uri in
            (record["server_warehouses"] if shared else {service: runtime.server_warehouse(record, service) for service in runtime.rest_services(record)}).items()}
        domains = storage_domains(config, record, shared=shared)
        ak, sk = (None, None) if cloud else (credentials["access_key"], credentials["secret_key"])
        store_endpoint = endpoint["object_store_endpoint"] if cloud else endpoint["minio_endpoint"]
        native_endpoint = f"https://oss-{cloud['region']}-internal.aliyuncs.com" if cloud else None
        bucket_preflight = context.get("bucket_preflight")
        if cloud:
            validate_bucket_preflight(bucket_preflight, cloud)
        container_endpoint = store_endpoint if cloud else endpoint["container_minio_endpoint"]
        region, path_style = (cloud["region"], "false") if cloud else ("us-east-1", "true")
        mode = "node-local" if cloud else "static"
        generation = cloud_generation(cloud) if cloud else "v1"
        metadata_name, data_name = ("iceberg-oss-metadata", "iceberg-oss-data") if cloud else ("iceberg-test-data", "iceberg-test-data")
        warehouse = config["warehouses"]
        ports, trust = config["local_ports"], config["native_trust"]
        rest = warehouse["rest_client"]
        versions = record.get("actual_versions", {"spark": "unknown", "iceberg": "unknown"})
        compose = {"compose_project": record["project"], "compose_file": record["compose_file"], "compose_env": record["compose_env"]}
        manifest.update(compose)
        manifest["runtime"]["machine" if shared else "catalog"] = copy.deepcopy(record)
        if shared:
            manifest["runtime"]["producer_receipt"] = record["producer_receipt"]
        elif external:
            manifest["runtime"]["machine"] = copy.deepcopy(external)
        if cloud:
            manifest["object_store"] = {"config": cloud, "endpoint": store_endpoint,
                "native_endpoint": native_endpoint, "bucket_preflight": bucket_preflight,
                "config_file": record["object_store_config_file"], "ops_python": record["oss_ops_python"]}
        else:
            manifest["minio"] = {"endpoint": endpoint["minio_endpoint"], "console": endpoint["minio_console"],
                              "access_key_id": ak, "secret_access_key": sk, "volume": machine_record["config"]["minio_volume"] if machine_record else record["volumes"][0]}
        if machine_record:
            manifest["storage_owner"] = copy.deepcopy(record["storage_owner"]) if cloud else {"daemon_id": machine_record["daemon_id"],
                                         "minio_volume": machine_record["config"]["minio_volume"]}
            manifest["storage_domains"] = domains
        manifest["iceberg_rest"] = {"uri": endpoint["rest_uri"], "warehouse": rest, "server_default_warehouse": server_warehouses["rest"]}
        if "rest-mv" in record["images"]:
            manifest["iceberg_rest_mv"] = {"uri": endpoint["rest_mv_uri"], "warehouse": warehouse["rest_mv_client"],
                                           "server_default_warehouse": server_warehouses["rest-mv"]}
        manifest["spark"] = {"image": record["images"]["spark"]["tag"], "spark_version": versions["spark"], "iceberg_version": versions["iceberg"],
            "ui": endpoint["spark_ui"], "container_rest_uri": endpoint["container_rest_uri"], "object_store_endpoint": container_endpoint,
            "defaults_file": str(publication_dir / "spark-defaults.conf"), "v3_smoke_sql": str(publication_dir / "spark-iceberg-v3-smoke.sql"), "helper": str(repo / "docker/iceberg-rest/spark-sql.sh")}
        manifest["novarocks"] = {**{name + "_port": value for name, value in ports.items()},
            "node_environment": fixture_environment(env_id),
            "role_etc_dirs": {instance: str(path) for instance, path in role_paths.items()},
            "role_data_dirs": {instance: str(path) for instance, path in data_paths.items()},
            "role_endpoints": fixture_role_endpoints(env_id, ports),
            "state_store_path": str(stable / "frontend-state.sqlite"),
            "sql_test_config": str(publication_dir / "sql-test.toml"),
            "iceberg_catalog_warehouse": warehouse["catalog"], "iceberg_test_warehouse": warehouse["test"]}
        exports.update({
            "NOVA_ENV_COMPOSE_PROJECT": record["project"], "NOVA_ENV_COMPOSE_FILE": record["compose_file"], "NOVA_ENV_COMPOSE_ENV": record["compose_env"],
            "NOVA_ENV_REST_PORT": record["ports"]["rest"], "NOVA_ENV_SPARK_UI_PORT": record["ports"]["spark"],
            "NOVA_ENV_OBJECT_STORE_RUNTIME": (machine_record or record)["id"], "NOVA_ENV_CATALOG_RUNTIME": record["id"],
            "NOVA_ENV_OBJECT_STORE_CONTAINER": (machine_record or record).get("containers", {}).get("minio", ""),
            "NOVAROCKS_NATIVE_SHARED_SECRET": trust["shared_secret"],
            "AWS_S3_ENDPOINT": store_endpoint,
            "iceberg_object_store_credential_name": data_name, "iceberg_object_store_credential_generation": generation,
            "iceberg_object_store_metadata_credential_name": metadata_name, "iceberg_object_store_data_credential_name": data_name,
            "iceberg_object_store_credential_mode": mode, "oss_region": region, "oss_path_style": path_style,
            "CATALOG_WAREHOUSE_URI": warehouse["catalog"], "NOVAROCKS_ICEBERG_TEST_WAREHOUSE": warehouse["test"],
            "NOVAROCKS_ICEBERG_REST_URI": endpoint["rest_uri"], "NOVA_ENV_REST_SERVER_WAREHOUSE_URI": server_warehouses["rest"],
            "NOVA_ENV_REST_WAREHOUSE_URI": rest, "NOVAROCKS_ICEBERG_REST_WAREHOUSE": rest,
            **{variable: str(role_paths[instance]) for instance, variable in ROLE_ETC_VARIABLES.items()},
            "NOVA_TRINO_NODE_ADDRESS": "127.0.0.1",
            "NOVA_TRINO_DISCOVERY_URI": f"http://127.0.0.1:{ports['fe_http']}",
            "NOVAROCKS_STATE_STORE_PATH": str(stable / "frontend-state.sqlite"), "NOVAROCKS_SQL_TEST_CONFIG": str(publication_dir / "sql-test.toml"),
            "NOVAROCKS_SPARK_IMAGE": record["images"]["spark"]["tag"],
            "NOVA_ENV_SPARK_VERSION": versions["spark"], "NOVA_ENV_ICEBERG_VERSION": versions["iceberg"],
            "NOVAROCKS_SPARK_UI": endpoint["spark_ui"], "NOVAROCKS_SPARK_REST_URI": endpoint["container_rest_uri"],
            "NOVAROCKS_SPARK_S3_ENDPOINT": container_endpoint, "NOVAROCKS_SPARK_DEFAULTS": str(publication_dir / "spark-defaults.conf"),
            "NOVAROCKS_SPARK_V3_SMOKE_SQL": str(publication_dir / "spark-iceberg-v3-smoke.sql"), "NOVAROCKS_SPARK_SQL": manifest["spark"]["helper"],
        })
        if cloud:
            exports.update(NOVA_ENV_OBJECT_STORE_KIND="aliyun-oss", NOVA_ENV_OBJECT_STORE_CONFIG=record["object_store_config_file"],
                NOVA_OSS_ROLE_NAME=cloud["role_name"], NOVA_OSS_OPS_PYTHON=record["oss_ops_python"],
                AWS_REQUEST_CHECKSUM_CALCULATION="WHEN_REQUIRED", AWS_RESPONSE_CHECKSUM_VALIDATION="WHEN_REQUIRED")
        else:
            exports.update(NOVA_ENV_MINIO_PORT=record["ports"]["minio"], NOVA_ENV_MINIO_CONSOLE_PORT=record["ports"]["minio_console"],
                AWS_S3_ACCESS_KEY_ID=ak, AWS_S3_SECRET_ACCESS_KEY=sk, MINIO_ROOT_USER=ak, MINIO_ROOT_PASSWORD=sk)
            manifest["spark"]["container_minio_endpoint"] = container_endpoint
        exports.update({"NOVA_ENV_" + name.upper() + "_PORT": value for name, value in ports.items()})
        if machine_record:
            exports.update(NOVA_FIXTURE_MACHINE_ID=machine_record["id"], NOVA_FIXTURE_MACHINE_DAEMON=machine_record["daemon_id"],
                NOVA_FIXTURE_MACHINE_VERSION=machine_record["version"], NOVA_FIXTURE_MACHINE_GENERATION=machine_record["generation"],
                NOVA_FIXTURE_MACHINE_ROOT=machine_record["control_root"],
                NOVAROCKS_PAIMON_DOCKER_NETWORK=machine_record["network"],
                NOVA_FIXTURE_SCRATCH_TTL_SECONDS=machine_record["policy"]["scratch_ttl_seconds"],
                NOVA_FIXTURE_MAX_RUN_SECONDS=machine_record["policy"]["max_run_seconds"],
                NOVA_FIXTURE_CLEANUP_GRACE_SECONDS=machine_record["policy"]["cleanup_grace_seconds"])
        if "rest-mv" in record["images"]:
            exports.update({
                "NOVA_ENV_REST_MV_PORT": record["ports"]["rest_mv"],
                "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI": manifest["iceberg_rest_mv"]["server_default_warehouse"],
                "NOVAROCKS_ICEBERG_REST_MV_URI": endpoint["rest_mv_uri"],
                "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE": warehouse["rest_mv_client"],
                "NOVAROCKS_SPARK_REST_MV_URI": endpoint["container_rest_mv_uri"],
            })
        if context.get("control_uri"):
            exports["NOVA_ENV_PUBLICATION_HOOK_CONTROL_URI"] = context["control_uri"]
        render_role_configs(staging, stable, env_id, ports,
                            rest=manifest["iceberg_rest"], rest_mv=manifest.get("iceberg_rest_mv"),
                            hadoop_warehouse=warehouse["catalog"],
                            region=region, path_style=path_style, object_store=cloud,
                            native_endpoint=native_endpoint,
                            declare_conditional_create=bool(cloud and bucket_preflight["decision"] == "DeclareConditionalCreate"))
        values = {"url": "http://127.0.0.1:8030", "oss_endpoint": store_endpoint,
                  "iceberg_catalog_type": "hadoop", "iceberg_catalog_warehouse": warehouse["catalog"], "iceberg_test_warehouse": warehouse["test"],
                  "iceberg_rest_uri": endpoint["rest_uri"], "iceberg_rest_warehouse": rest, "iceberg_object_store_credential_name": "iceberg-test-data",
                  "iceberg_object_store_credential_generation": generation, "benchmark_shared_root": config["benchmark"]["shared_root"], "fixture_env_file": str(publication_dir / "env.sh"),
                  "fixture_object_store_kind": "aliyun-oss" if cloud else "minio", "oss_region": region, "oss_path_style": path_style,
                  "iceberg_object_store_credential_mode": mode, "iceberg_object_store_metadata_credential_name": metadata_name,
                  "iceberg_object_store_data_credential_name": data_name}
        values["iceberg_object_store_credential_name"] = data_name
        if cloud:
            values.update(oss_native_endpoint=native_endpoint,
                          oss_conditional_create=str(bucket_preflight["decision"] == "DeclareConditionalCreate").lower())
        else:
            values.update(oss_ak=ak, oss_sk=sk)
        if "rest-mv" in record["images"]:
            values.update(iceberg_rest_mv_uri=endpoint["rest_mv_uri"], iceberg_rest_mv_warehouse=warehouse["rest_mv_client"])
        text_file(staging, "sql-test.toml", '[cluster]\nhost = "127.0.0.1"\ntrino_port = ' + json_string(ports["trino"]) + '\nuser = "root"\n\n[env]\n' + ''.join(f'{key} = {json_string(value)}\n' for key, value in sorted(values.items())))
        spark_catalog = "rest-mv" if context.get("profile") in ("rest-mv", "publication-mv-hook") else "rest"
        spark_uri = endpoint["container_rest_mv_uri"] if spark_catalog == "rest-mv" else endpoint["container_rest_uri"]
        spark_warehouse = warehouse["rest_mv_client"] if spark_catalog == "rest-mv" else rest
        manifest["spark"]["container_rest_uri"] = spark_uri
        exports["NOVAROCKS_SPARK_REST_URI"] = spark_uri
        spark = {"spark.master": "local[*]", "spark.app.name": "NovaRocksIcebergSpark", "spark.ui.bindAddress": "0.0.0.0", "spark.driver.bindAddress": "0.0.0.0",
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions", "spark.sql.catalog.ice_rest": "org.apache.iceberg.spark.SparkCatalog",
            "spark.sql.catalog.ice_rest.type": "rest", "spark.sql.catalog.ice_rest.uri": spark_uri, "spark.sql.catalog.ice_rest.warehouse": spark_warehouse,
            "spark.sql.catalog.ice_rest.io-impl": "org.apache.iceberg.aws.s3.S3FileIO", "spark.sql.catalog.ice_rest.s3.endpoint": container_endpoint,
            "spark.sql.catalog.ice_rest.s3.path-style-access": "true", "spark.sql.catalog.ice_rest.s3.access-key-id": ak, "spark.sql.catalog.ice_rest.s3.secret-access-key": sk,
            "spark.sql.catalog.ice_rest.s3.region": "us-east-1", "spark.sql.defaultCatalog": "ice_rest", "spark.hadoop.fs.s3a.endpoint": container_endpoint,
            "spark.hadoop.fs.s3a.access.key": ak, "spark.hadoop.fs.s3a.secret.key": sk, "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false", "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"}
        if cloud:
            for key in list(spark):
                if key.endswith((".access-key-id", ".secret-access-key", ".access.key", ".secret.key")):
                    del spark[key]
            spark.update({
                "spark.sql.catalog.ice_rest.s3.endpoint": container_endpoint,
                "spark.sql.catalog.ice_rest.s3.path-style-access": path_style,
                "spark.sql.catalog.ice_rest.s3.region": region,
                "spark.sql.catalog.ice_rest.client.region": region,
                "spark.sql.catalog.ice_rest.client.credentials-provider": "org.novarocks.fixture.auth.AliyunEcsCredentialsProvider",
                "spark.sql.catalog.ice_rest.client.credentials-provider.role-name": cloud["role_name"],
                "spark.hadoop.fs.s3a.endpoint": container_endpoint,
                "spark.hadoop.fs.s3a.endpoint.region": region,
                "spark.hadoop.fs.s3a.path.style.access": path_style,
                "spark.hadoop.fs.s3a.connection.ssl.enabled": "true",
                "spark.hadoop.fs.s3a.aws.credentials.provider": "org.novarocks.fixture.auth.AliyunEcsV1CredentialsProvider",
            })
        if "rest-mv" in record["images"]:
            spark.update({key.replace("spark.sql.catalog.ice_rest", "spark.sql.catalog.ice_rest_mv", 1): value
                          for key, value in spark.items() if key.startswith("spark.sql.catalog.ice_rest")})
            spark.update({"spark.sql.catalog.ice_rest_mv.uri": endpoint["container_rest_mv_uri"],
                          "spark.sql.catalog.ice_rest_mv.warehouse": warehouse["rest_mv_client"]})
        text_file(staging, "spark-defaults.conf", ''.join(f'{key} {value}\n' for key, value in sorted(spark.items())))
        smoke_sql = "CREATE NAMESPACE IF NOT EXISTS ice_rest.nr_v3;\n\nDROP TABLE IF EXISTS ice_rest.nr_v3.spark_v3_smoke;\n\nCREATE TABLE ice_rest.nr_v3.spark_v3_smoke (\n  id BIGINT,\n  data STRING,\n  category STRING,\n  ts TIMESTAMP\n) USING iceberg\nTBLPROPERTIES (\n  'format-version' = '3',\n  'write.row-lineage' = 'true',\n  'write.format.default' = 'parquet'\n);\n\nINSERT INTO ice_rest.nr_v3.spark_v3_smoke VALUES\n  (1, 'spark-v3-a', 'alpha', TIMESTAMP '2026-05-07 00:00:00'),\n  (2, 'spark-v3-b', 'beta', TIMESTAMP '2026-05-07 00:01:00'),\n  (3, 'spark-v3-c', 'alpha', TIMESTAMP '2026-05-07 00:02:00');\n\nSELECT * FROM ice_rest.nr_v3.spark_v3_smoke ORDER BY id;\n"
        if machine_record:
            # Run identity belongs to the caller, never to this stable publication.
            smoke_sql = smoke_sql.replace("CREATE NAMESPACE IF NOT EXISTS ice_rest.nr_v3;", "CREATE NAMESPACE ice_rest.__NOVA_SMOKE_NAMESPACE__;")
            smoke_sql = smoke_sql.replace("DROP TABLE IF EXISTS ice_rest.nr_v3.spark_v3_smoke;\n\n", "")
            smoke_sql = smoke_sql.replace("ice_rest.nr_v3", "ice_rest.__NOVA_SMOKE_NAMESPACE__")
            smoke_sql = "-- novarocks-generated-shared-spark-v3-smoke-v1\n" + smoke_sql
        text_file(staging, "spark-iceberg-v3-smoke.sql", smoke_sql)
    text_file(staging, "env.sh", '# Generated fixture publication.\nunset ' + ' '.join(MANAGED) + '\n' + ''.join(f'export {key}={shlex.quote(str(value))}\n' for key, value in sorted(exports.items())))
    text_file(staging, "manifest.json", json.dumps(manifest, indent=2, sort_keys=True) + '\n')
    text_file(staging, "README.md", f'# NovaRocks fixture {env_id}\n\nReady: {str(ready).lower()}\n\nPublication: `{publication_dir}`\n\nStable runtime data: `{stable}`\n\n' + (f'REST: {manifest["iceberg_rest"]["uri"]}\n\nObject store: {store_endpoint}\n' if ready else 'Run `docker/iceberg-rest/up.sh` to bind this worktree.\n') +
              ('\nShared writers use run names, location checks, the original budget, and catalog-first cleanup. Node-local cloud credentials do not grant per-run IAM isolation or TTL deletion rights. Run identity and deadlines belong to the caller.\n' if ready and machine_record and cloud else '\nShared REST and Spark use shared storage credentials. Run IAM policies constrain only writers using the run credentials; shared writers rely on run names, location checks, the original budget, and catalog-first cleanup. Run identity and deadlines belong to the caller and are not stored in this publication.\n' if ready and machine_record else ''))
    return list(files)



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
    for instance in publication.ROLE_INSTANCES:
        port_prefix = "be" if instance == "be0" else instance
        facts = {"installation_id": f"{environment}-{instance}",
                 "http_port": ports[port_prefix + "_http"],
                 "native_port": ports[port_prefix + "_grpc"]}
        if instance == "fe":
            facts.update(local_sql_port=ports["trino"], local_sql_user="root")
        else:
            facts["control_port"] = ports[port_prefix + "_control_grpc"]
        endpoints[instance] = facts
    return endpoints


def render_role_configs(staging: Path, stable: Path, env_id: str, ports: dict, *,
                        rest, rest_mv, hadoop_warehouse, region, path_style, object_store=None,
                        native_endpoint=None, declare_conditional_create=False) -> None:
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
        front = instance == "fe"
        root = staging / publication.role_etc_path(instance)
        settings = {
            "coordinator": str(front).lower(),
            "http-server.http.port": endpoint["http_port"],
            "discovery.uri": "${ENV:NOVA_TRINO_DISCOVERY_URI}",
            "internal-communication.shared-secret": "${ENV:NOVAROCKS_NATIVE_SHARED_SECRET}",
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
            "node.data-dir": stable / "data" / instance,
            "node.internal-address": "${ENV:NOVA_TRINO_NODE_ADDRESS}",
            "node.bind-ip": "0.0.0.0",
        }, launcher=True)
        sidecar = {
            "novarocks.native.port": endpoint["native_port"],
            "novarocks.public-source.node.internal-address": "env:NOVA_TRINO_NODE_ADDRESS",
        }
        if front:
            sidecar.update({
                "novarocks.runtime.connector-split-initial-dynamic-filter-wait-cap-ms": 1000,
                "novarocks.runtime.query-control-task-update-rpc-timeout-ms": 5000,
                "novarocks.runtime.query-control-task-update-retry-error-duration-ms": 30000,
                "novarocks.runtime.query-control-task-update-retry-initial-backoff-ms": 100,
                "novarocks.runtime.query-control-task-update-retry-max-backoff-ms": 1000,
                "novarocks.state-store.path": stable / "frontend-state.sqlite",
                "novarocks.state-store.cluster-id": env_id,
                "novarocks.local-client.port": endpoint["local_sql_port"],
                "novarocks.local-client.user": endpoint["local_sql_user"],
            })
        else:
            sidecar.update({
                "novarocks.native.control-port": endpoint["control_port"],
                "novarocks.native.frontend-endpoint": f"127.0.0.1:{ports['fe_grpc']}",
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
        hadoop_extension = {key: "../catalog-extensions/" + value if key.endswith(".scope-prefixes-file") else value
                            for key, value in extension.items()}
        if object_store and declare_conditional_create:
            hadoop_extension["s3.oss.conditional-create.enabled"] = "true"
        write_properties(root, "novarocks/catalog/ice_hadoop.properties", {
            "connector.name": "iceberg", "iceberg.catalog.type": "hadoop",
            "iceberg.catalog.warehouse": hadoop_warehouse, **storage, **hadoop_extension,
        })
        # The stock image uses its own UID. Role inputs expose references, so
        # only the separately published environment needs owner-only access.
        root.chmod(0o755)
        for path in root.rglob("*"):
            path.chmod(0o755 if path.is_dir() else 0o644)


def sections(text: str) -> dict[str, str]:
    """Split the small, checked-in Compose templates without a YAML dependency."""
    result: dict[str, str] = {}
    section = "header"
    for line in text.splitlines(keepends=True):
        match = re.match(r'^(x-owner-labels|services|volumes|networks):', line)
        if match:
            section = match[1]
        result[section] = result.get(section, "") + line
    return result


def blocks(section: str) -> dict[str, str]:
    result: dict[str, str] = {}
    name = ""
    for line in section.splitlines(keepends=True)[1:]:
        match = re.match(r'^  ([a-zA-Z0-9_-]+):', line)
        if match:
            name = match[1]
        if not name:
            raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "invalid template section")
        result[name] = result.get(name, "") + line
    return result


PUBLICATION_HOOK_SERVICES = {
    "publication-hook": "rest",
    "publication-mv-hook": "rest-mv",
}


def private_catalog_images(bom: dict, profile: str, hook_image: str | None) -> dict:
    images = {
        "rest": bom["images"]["iceberg-rest"]["alias"],
        "rest-mv": bom["derived_images"]["rest-mv"]["image_id"],
    }
    if service := PUBLICATION_HOOK_SERVICES.get(profile):
        images[service] = hook_image
    return images


def build_rest_mv_publication_hook(repo: Path, bom: dict, backend: runtime.Docker) -> str:
    hook_root = repo / "tests/fixtures/iceberg-rest-publication"
    inputs = [hook_root / "Dockerfile", *sorted((hook_root / "src").rglob("*.java"))]
    rest_mv = bom["derived_images"]["rest-mv"]
    # A cached Spark output need not retain a separate receipt for its base.
    # The prepared Spark JDK17 image itself is the exact local compiler.
    builder = bom["derived_images"]["iceberg-spark"]
    source = {str(path.relative_to(hook_root)): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in inputs}
    digest = runtime.digest({"sources": source, "rest-mv": rest_mv["image_id"],
                             "builder": builder["image_id"]})
    image = "novarocks/iceberg-rest-publication-fixture:mv-" + digest[:24]
    if backend.command(["image", "inspect", "--format", "{{.Id}}", image], absent_ok=True):
        return image
    for input_image in (rest_mv, builder):
        if backend.image_id(input_image["alias"]) != input_image["image_id"]:
            raise runtime.RuntimeFailure("FixtureBuildFailed", "publication hook base image changed")
    backend.command(["build", "--pull=false", "-t", image, "--build-arg", f'REST_IMAGE={rest_mv["alias"]}',
                     "--build-arg", f'BUILDER_IMAGE={builder["alias"]}', str(hook_root)])
    for input_image in (rest_mv, builder):
        if backend.image_id(input_image["alias"]) != input_image["image_id"]:
            raise runtime.RuntimeFailure("FixtureBuildFailed", "publication hook base image changed during build")
    return image


def render_isolated_stack(bom: dict, project: str, ports: dict, out: Path, config: dict,
                          *, profile: str = "stock", hook_image: str | None = None) -> dict:
    """Merge the owner's exact two templates; do not inspect or start Docker."""
    if not project.startswith("nr-isolated-rest-"):
        raise runtime.RuntimeFailure("InvalidIdentity", "isolated project must use nr-isolated-rest- prefix")
    if profile not in ("stock", "rest-mv", *PUBLICATION_HOOK_SERVICES):
        raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "unknown isolated profile")
    out = Path(out).resolve(); out.mkdir(parents=True, exist_ok=True)
    templates = {kind: sections((HERE / "templates" / name).read_text()) for kind, name in (("os", "object-store.yml"), ("cat", "catalog.yml"))}
    services = blocks(templates["os"]["services"])
    external = config.get("shared_minio")
    for name, definition in blocks(templates["cat"]["services"]).items():
        if name in services and services[name] != definition:
            raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "conflicting template service")
        services[name] = definition
    if templates["os"]["networks"] != templates["cat"]["networks"]:
        raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "conflicting template network")
    hook_service = PUBLICATION_HOOK_SERVICES.get(profile)
    if hook_service:
        if not hook_image or not 0 < int(ports.get("control", 0)) < 65536:
            raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "publication hook needs image and control port")
        port = "${NOVA_ENV_" + hook_service.upper().replace("-", "_") + "_PORT}:8181"
        service = services[hook_service]
        if service.count(f"ports: ['{port}']") != 1 or service.count("org.apache.iceberg.aws.s3.S3FileIO") != 1:
            raise runtime.RuntimeFailure("RuntimeDefinitionMissing", "publication hook service template changed")
        services[hook_service] = service.replace(
            "org.apache.iceberg.aws.s3.S3FileIO",
            "org.apache.iceberg.rest.fixture.TracingFileIO\n      UEA7_DELEGATE_FILE_IO: s3",
        ).replace(
            f"ports: ['{port}']",
            f"ports: ['{port}', '127.0.0.1:${{NOVA_ENV_PUBLICATION_HOOK_CONTROL_PORT}}:8182']",
        )
    if external:
        for name in ("minio", "mc-init"):
            services.pop(name)
        from private_deadline import guard_service
        for name in ("rest", "rest-mv", "spark"):
            services[name] = guard_service(services[name], config["writer_commands"][name], config["run_context"])
    text = templates["os"]["header"] + templates["os"]["x-owner-labels"] + "services:\n" + ''.join(services.values())
    text += "volumes:\n" + ("" if external else ''.join(blocks(templates["os"]["volumes"]).values())) + ''.join(blocks(templates["cat"]["volumes"]).values()) + templates["os"]["networks"]
    images = {"minio": bom["derived_images"]["minio"]["image_id"], "mc": bom["derived_images"]["minio-mc"]["image_id"],
              **private_catalog_images(bom, profile, hook_image),
              "spark": bom["derived_images"]["iceberg-spark"]["image_id"]}
    images["mc-init"] = images["mc"]
    if external:
        images.pop("minio")
        images.pop("mc-init")
        images = {name: config["writer_images"][name] for name in images}
    rest_services = runtime.rest_services({"images": images})
    for key in ("minio", "minio_console", "rest", "rest_mv", "spark"):
        if not 0 < int(ports[key]) < 65536:
            raise runtime.RuntimeFailure("PortUnavailable", key)
    key = runtime.digest({"project": project, "templates": text, "images": images, "profile": profile})
    credentials = config["credentials"]
    values = {"NOVA_FIXTURE_OWNER": project, "NOVA_FIXTURE_KEY": key, "NOVA_FIXTURE_KIND": "isolated", "NOVA_FIXTURE_PROJECT": project,
              "MINIO_ROOT_USER": credentials["access_key"], "MINIO_ROOT_PASSWORD": credentials["secret_key"],
              "NOVA_ENV_REST_SERVER_WAREHOUSE_URI": config["warehouses"]["rest_client"],
              "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI": config["warehouses"]["rest_mv_client"]}
    values.update({service.upper().replace('-', '_') + '_IMAGE': image for service, image in images.items()})
    values.update({'NOVA_ENV_' + name.upper() + '_PORT': value for name, value in ports.items() if name != 'control'})
    if hook_service:
        values["NOVA_ENV_PUBLICATION_HOOK_CONTROL_PORT"] = ports["control"]
    text_file(out, "compose.yml", text)
    text_file(out, "compose.env", ''.join(f"{name}='{str(value).replace(chr(39), chr(92) + chr(39))}'\n" for name, value in sorted(values.items())))
    record = {"id": project, "key": key, "kind": "isolated", "namespace": project, "project": project,
        "network": project + "_iceberg_net", "ports": ports, "compose_file": str(out / "compose.yml"), "compose_env": str(out / "compose.env"),
        "images": {name: {"tag": image, "image_id": image} for name, image in images.items()}, "config": {"credentials": credentials},
        "volumes": [project + "_minio-data"] + [project + "_" + service + "-catalog" for service in rest_services],
        "required_services": ["minio", "mc-init", *rest_services, "spark"],
        "service_ports": {"minio": {"9000/tcp": ports["minio"], "9001/tcp": ports["minio_console"]}, "spark": {"4040/tcp": ports["spark"]},
                          **{service: {"8181/tcp": ports[service.replace('-', '_')]} for service in rest_services}},
        "health_urls": [f'http://127.0.0.1:{ports["minio"]}/minio/health/live'] +
                       [f'http://127.0.0.1:{ports[service.replace("-", "_")]}/v1/config' for service in rest_services],
        "server_warehouse": config["warehouses"]["rest_client"]}
    if external:
        record["external_minio"] = copy.deepcopy(external)
        record["run_context"] = copy.deepcopy(config["run_context"])
        record["volumes"] = [project + "_" + service + "-catalog" for service in rest_services]
        record["required_services"] = [*rest_services, "spark"]
        record["service_ports"].pop("minio")
    if hook_service:
        record['service_ports'][hook_service]['8182/tcp'] = ports['control']
    context = {"ready": True, "worktree": config["env_id"], "env_id": config["env_id"],
        "config": config, "publication_dir": str(out), "stable_runtime_dir": str(out), "entry_root": str(out),
        "private_record": record,
        "producer_receipt": dict(bom["derived_images"]["iceberg-spark"]),
        "profile": profile, "control_uri": f'http://127.0.0.1:{ports["control"]}' if hook_service else None,
        "template_model_sha256": model_hash(Path(config["repo_root"]))}
    return {"record": record, "context": context, "compose_file": record["compose_file"], "compose_env": record["compose_env"]}


def load_settings(path: Path) -> dict[str, str]:
    allowed = {"NOVA_ENV_SHARED_DOCKER", "NOVA_ENV_COMPOSE_PROJECT", "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "NOVA_ENV_SPARK_VERSION", "NOVA_ENV_ICEBERG_VERSION", "NOVA_ENV_SHARED_BENCHMARK_ROOT", "NOVA_ENV_BENCHMARK_BUILD_TIMEOUT_SECONDS", "NOVA_ENV_RUNTIME_PORT_START", "NOVA_ENV_RUNTIME_PORT_END"}
    allowed.add("NOVA_ENV_OBJECT_STORE_CONFIG")
    for name in LOCAL_RANGES:
        allowed.update({"NOVA_ENV_" + name.upper() + "_PORT_START", "NOVA_ENV_" + name.upper() + "_PORT_RANGE"})
    values = {}
    for line in path.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        key, separator, value = line.partition('=')
        key = key.strip()
        if not separator or key not in allowed:
            raise runtime.RuntimeFailure("InvalidConfiguration", f"unsupported setting {key}")
        parsed = shlex.split(value, comments=True)
        if len(parsed) != 1:
            raise runtime.RuntimeFailure("InvalidConfiguration", key)
        values[key] = parsed[0]
    return values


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
            raise runtime.RuntimeFailure('PortUnavailable', name)
    return result


def request_config(workspace: Path, settings: dict, config_file: Path, entry: Path, *, shared: bool, update_current: bool) -> dict:
    previous = previous_publication(entry) if shared else None
    old_config = previous.get('config', {}) if previous else {}
    env_id = entry.name
    offset = int(hashlib.sha1(str(workspace).encode()).hexdigest()[:8], 16)
    starts = {name: int(settings.get('NOVA_ENV_' + name.upper() + '_PORT_START', base)) for name, base in LOCAL_RANGES.items()}
    ranges = {name: int(settings.get('NOVA_ENV_' + name.upper() + '_PORT_RANGE', '199')) for name in LOCAL_RANGES}
    ports = {name: value for name, value in (old_config.get('local_ports') or {}).items() if name in LOCAL_RANGES}
    missing = {name: base for name, base in starts.items() if name not in ports}
    if missing:
        ports.update(choose_ports(missing, offset, ranges, reserved=set(ports.values())))
    cloud_path = os.environ.get('NOVA_ENV_OBJECT_STORE_CONFIG', settings.get('NOVA_ENV_OBJECT_STORE_CONFIG'))
    cloud = old_config.get('object_store')
    if cloud_path:
        if not Path(cloud_path).is_absolute():
            raise runtime.RuntimeFailure('InvalidConfiguration', 'object store configuration path must be absolute')
        try:
            cloud = oss_ops.validate_config(runtime.read_json(Path(cloud_path)))
        except (OSError, ValueError, oss_ops.OpsError) as error:
            raise runtime.RuntimeFailure('InvalidConfiguration', 'invalid object store configuration') from error
    if cloud and not shared:
        raise runtime.RuntimeFailure('UnsupportedFixtureProvider', 'private MinIO fixture profiles do not support OSS')
    benchmark_root = storage_root(settings.get('NOVA_ENV_SHARED_BENCHMARK_ROOT', cloud_base(cloud) + 'benchmarks' if cloud else 's3://novarocks/shared/benchmarks'))
    if cloud:
        machine.machine_config({'object_store': cloud, 'benchmark_root': benchmark_root})
    timeout = int(settings.get('NOVA_ENV_BENCHMARK_BUILD_TIMEOUT_SECONDS', '3600'))
    if timeout < 1:
        raise runtime.RuntimeFailure('InvalidConfiguration', 'benchmark timeout must be positive')
    store = Path(os.environ.get('NOVA_FIXTURE_STORE', str(Path(os.environ.get('XDG_CACHE_HOME', str(Path.home() / '.cache'))) / 'novarocks/fixture-inputs'))).resolve()
    trust = old_config.get('native_trust') or {}
    if 'deployment_id' in trust or 'shared_secret' not in trust:
        trust = {'shared_secret': secrets.token_urlsafe(32)}
    result = {'workspace_root': str(workspace), 'repo_root': str(HERE.parent.parent), 'config_file': str(config_file),
            'env_id': env_id, 'shared_docker': shared, 'current_link': str(entry.parent / 'current'), 'update_current': update_current,
            'credentials': None if cloud else {'access_key': settings['MINIO_ROOT_USER'], 'secret_key': settings['MINIO_ROOT_PASSWORD']}, 'buckets': ['warehouse', 'novarocks'],
            'local_ports': ports, 'native_trust': trust,
            'benchmark': {'shared_root': benchmark_root, 'build_timeout_seconds': timeout},
            'versions': machine.recommended_versions(),
            'fixture_inputs': {'recommendations': str(workspace / 'docker/fixture-inputs/versions.json')},
            'warehouses': {'catalog': f's3://novarocks/{env_id}/iceberg-catalog', 'test': f's3://novarocks/{env_id}/novarocks-sql-test-iceberg-extra',
                           'rest_client': f's3://warehouse/{env_id}/rest', 'rest_mv_client': f's3://warehouse/{env_id}/rest-mv'}}
    if cloud:
        result.pop('credentials')
        result['object_store'] = cloud
        result['buckets'] = [cloud['bucket']]
        base = cloud_base(cloud)
        result['warehouses'] = {'catalog': base + f'worktrees/{env_id}/iceberg-catalog',
            'test': base + f'worktrees/{env_id}/novarocks-sql-test-iceberg-extra',
            'rest_client': base + f'catalogs/{env_id}/rest', 'rest_mv_client': base + f'catalogs/{env_id}/rest-mv'}
    return result


def build_inputs(config: dict) -> dict:
    consumer = 'iceberg-rest-oss' if config.get('object_store') else 'iceberg-rest'
    store = os.environ.get('NOVA_FIXTURE_STORE')
    return machine.prepare_inputs(Path(config['repo_root']), Path(store) if store else None, consumer=consumer)


def isolated_start(config: dict, project: str, entry: Path, profile: str, hook_image: str | None, bom: dict | None = None) -> dict:
    if os.environ.get("NOVA_ENV_PRIVATE_SHARED_MINIO") == "true":
        from scratch import ScratchIdentity, RunBudget
        inherited = json.loads(os.environ.get("NOVA_FIXTURE_RUN_CONTEXT", "null"))
        if not isinstance(inherited, dict):
            raise runtime.RuntimeFailure("RunBudgetRejected", "shared MinIO requires the original run context")
        binding = {name: os.environ.get("NOVA_FIXTURE_MACHINE_" + name) for name in ("ROOT", "DAEMON", "GENERATION")}
        if not all(binding.values()):
            raise runtime.RuntimeFailure("RunBudgetRejected", "shared MinIO requires its original machine binding")
        # The frozen daemon identity permits a saved-state read without Docker.
        # Admit before image/daemon/health probes, not after waiting for them.
        owner = machine.MachineOwner(binding["ROOT"], daemon=binding["DAEMON"])
        saved = owner.read_saved_state()
        if not saved:
            raise runtime.RuntimeFailure("MachineUnavailable", "shared MinIO has no saved authority")
        identity = ScratchIdentity.from_dict(inherited["identity"])
        budget = RunBudget.admit(saved, identity, inherited=inherited)
        # Missing inputs are built only after the original run budget is admitted.
        # Do not hold the machine operation lock while building them.
        if bom is None:
            bom = build_inputs(config)
        budget.check(work=True)
        deadline = budget.deadline - budget.cleanup_grace_seconds
        previous_deadline = getattr(owner.backend, "operation_deadline", None)
        owner.backend.operation_deadline = min(previous_deadline, deadline) if previous_deadline is not None else deadline
        try:
            with owner.operation_snapshot(deadline=deadline,
                                      expected_generation=binding["GENERATION"]) as snapshot:
                budget.check(work=True)
                config = copy.deepcopy(config)
                config["shared_minio"] = snapshot
                config["credentials"] = snapshot["credentials"]
                config["run_context"] = budget.as_dict()
                config["warehouses"] = {"catalog": identity.scope_root + "/catalog", "test": identity.scope_root + "/test",
                    "rest_client": identity.scope_root + "/rest", "rest_mv_client": identity.scope_root + "/rest-mv"}
                return start_private_stack(config, project, entry, profile, hook_image, bom, budget=budget)
        finally:
            owner.backend.operation_deadline = previous_deadline
    if bom is None:
        bom = build_inputs(config)
    return start_private_stack(config, project, entry, profile, hook_image, bom)


def start_private_stack(config, project, entry, profile, hook_image, bom, *, budget=None):
    offset = int(hashlib.sha1(config['env_id'].encode()).hexdigest()[:8], 16)
    ports = choose_ports({'minio': 19000, 'minio_console': 20000, 'rest': 21000, 'spark': 22000, 'rest_mv': 24000}, offset)
    if config.get("shared_minio"):
        for name in ("minio", "minio_console"):
            ports[name] = config["shared_minio"]["ports"][name]
    if profile in PUBLICATION_HOOK_SERVICES:
        ports['control'] = int(os.environ.get('NOVA_ENV_PUBLICATION_HOOK_CONTROL_PORT', '0'))
    backend = runtime.Docker(timeout=min(120, budget.remaining_seconds(work=True)) if budget else 120)
    if budget:
        backend.operation_deadline = budget.deadline - budget.cleanup_grace_seconds
    if profile == "publication-mv-hook":
        if hook_image:
            raise runtime.RuntimeFailure("InvalidConfiguration", "MV publication hook uses the prepared rest-mv image")
        hook_image = build_rest_mv_publication_hook(Path(config["repo_root"]), bom, backend)
    if config.get("shared_minio"):
        # Inspect exact locally supplied images before creating any writer.
        # The default image entrypoint is data, never a guessed Java command.
        references = {**private_catalog_images(bom, profile, hook_image),
            "spark": bom["derived_images"]["iceberg-spark"]["image_id"], "mc": bom["derived_images"]["minio-mc"]["image_id"]}
        config["writer_images"], config["writer_commands"] = {}, {}
        for service, reference in references.items():
            budget.check(work=True)
            backend.timeout = min(120, budget.remaining_seconds(work=True))
            info = backend.inspect("image", reference)
            config["writer_images"][service] = info["Id"]
            if service == "spark":
                config["writer_commands"][service] = ["/bin/bash", "-lc", "trap 'exit 0' TERM INT; sleep infinity & wait"]
            elif service != "mc":
                image_config = info.get("Config") or {}
                config["writer_commands"][service] = (image_config.get("Entrypoint") or []) + (image_config.get("Cmd") or [])
    result = render_isolated_stack(bom, project, ports, entry, config, profile=profile, hook_image=hook_image)
    record, context = result['record'], result['context']
    # Resolve exact image facts before activation; no image pull or build occurs here.
    for image in record['images'].values():
        image['image_id'] = backend.image_id(image['tag'])
    # A generated manifest also identifies partial startup for harness teardown.
    record["creation_state"] = "starting"
    render_entry(context, entry)
    if config.get("shared_minio"):
        backend.compose(record, ['create'])
        record["object_store_container"] = backend.attach(config["shared_minio"], record)
        render_entry(context, entry)
    backend.compose(record, ['up', '-d'])
    previous_deadline = getattr(backend, 'operation_deadline', None)
    deadline = time.monotonic() + min(120, backend.timeout)
    if previous_deadline is not None:
        deadline = min(deadline, previous_deadline)
    backend.operation_deadline = deadline
    try:
        record['containers'] = {}
        for service in record['required_services']:
            container = backend.container(record, service)
            if not container:
                raise runtime.RuntimeFailure('RuntimeStateUnreadable', f'private creation omitted its {service} container')
            record['containers'][service] = container['Id']
        # Bucket initialization belongs to this owner, alongside the mc one-shot.
        # Shared MinIO has no private initializer in its required services.
        for service in ('mc-init', 'mc'):
            if service == 'mc-init' and service not in record['required_services']:
                continue
            container = backend.container(record, service)
            if not container:
                raise runtime.RuntimeFailure('RuntimeStateUnreadable', f'private creation omitted its {service} container')
            if container.get('State', {}).get('Status') != 'exited':
                result = backend.command(['wait', container['Id']]).strip()
                if result != '0':
                    raise runtime.RuntimeFailure('RuntimeCreationFailed', f'private {service} command did not exit successfully')
            elif container.get('State', {}).get('ExitCode') != 0:
                raise runtime.RuntimeFailure('RuntimeCreationFailed', f'private {service} command did not exit successfully')
            record['containers'][service] = container['Id']
        # Only newly created REST services need their first serving handoff.
        # Existing fixtures do not pass through this creation owner.
        for service in runtime.rest_services(record):
            url = f'http://127.0.0.1:{record["ports"][service.replace("-", "_")]}/v1/config'
            while True:
                if budget:
                    budget.check(work=True)
                if time.monotonic() >= deadline:
                    raise runtime.RuntimeFailure('ReadinessTimeout', project)
                serving = backend.http_ready(url)
                if budget:
                    budget.check(work=True)
                now = time.monotonic()
                if now >= deadline:
                    raise runtime.RuntimeFailure('ReadinessTimeout', project)
                if serving:
                    break
                time.sleep(min(0.1, deadline - now))
    finally:
        backend.operation_deadline = previous_deadline
    record['creation_state'] = 'ready'
    render_entry(context, entry)
    return {'published_dir': str(entry), 'private_record': record, 'producer_receipt': context['producer_receipt']}


def existing_private_entry(entry: Path, project: str):
    path = entry / 'manifest.json'
    if not path.exists():
        return None
    manifest = runtime.read_json(path)
    record = manifest.get('runtime', {}).get('catalog')
    if record is None and not manifest.get('ready'):
        return None
    if not isinstance(record, dict) or record.get('project') != project or manifest.get('shared_docker') is not False:
        raise runtime.RuntimeFailure('RuntimeIdentityMismatch', 'private fixture configuration belongs to another owner')
    complete = record.get('creation_state') == 'ready'
    if record.get('creation_state') is None:
        # Older owners published their actual target IDs only after creation returned.
        complete = set(record.get('required_services', ())).issubset(record.get('containers', {})) and bool(record.get('containers'))
    if not complete:
        raise runtime.RuntimeFailure('RuntimeUnavailable', 'private fixture creation is incomplete; maintain it manually')
    return {'published_dir': str(entry), 'private_record': record,
            'producer_receipt': manifest.get('runtime', {}).get('producer_receipt')}


def isolated_down(entry: Path, project: str, *, volumes: bool, purge: bool) -> dict:
    if not project.startswith('nr-isolated-rest-'):
        raise runtime.RuntimeFailure('InvalidIdentity', 'refusing a non-isolated Docker project')
    if volumes and (os.environ.get('NOVA_ENV_ALLOW_VOLUME_DELETE') != 'true' or os.environ.get('NOVA_ENV_EXPECTED_COMPOSE_PROJECT') != project or os.environ.get('NOVA_ENV_EXPECTED_MINIO_VOLUME') != project + '_minio-data'):
        raise runtime.RuntimeFailure('OwnerMismatch', 'isolated volume deletion needs exact project and volume confirmation')
    manifest_path = entry / 'manifest.json'
    if manifest_path.exists():
        manifest = runtime.read_json(manifest_path)
        if manifest['shared_docker'] or manifest['env_id'] != entry.name:
            raise runtime.RuntimeFailure('OwnerMismatch', 'isolated manifest belongs to another project')
        if manifest['ready']:
            if manifest['compose_project'] != project:
                raise runtime.RuntimeFailure('OwnerMismatch', 'isolated manifest belongs to another project')
            record = manifest['runtime']['catalog']
            backend = runtime.Docker(timeout=120)
            if record.get("external_minio"):
                from scratch import ScratchIdentity, RunBudget
                context = record["run_context"]
                budget = RunBudget.admit(record["external_minio"], ScratchIdentity.from_dict(context["identity"]),
                                         inherited=context, cleanup=True)
                backend.operation_deadline = budget.deadline
            backend.validate_resources(record)
            if record.get("external_minio"):
                identity = record.get("object_store_container") or record["external_minio"]["containers"]["minio"]
                info = backend.inspect("container", identity, absent_ok=True)
                if info:
                    expected = record["external_minio"]
                    if info.get("Image") != expected["images"]["minio"]["image_id"] or any(
                        info.get("Config", {}).get("Labels", {}).get(k) != v for k, v in machine.MachineDocker.labels(expected).items()
                    ):
                        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "shared MinIO teardown identity changed")
                    network = backend.own_network(record)
                    if network and identity in network.get("Containers", {}):
                        backend.command(["network", "disconnect", record["network"], identity])
            backend.compose(record, ['down'] + (['-v'] if volumes else []))
            if record.get("external_minio"):
                if backend.command(["ps", "-a", "--filter", f"label=com.docker.compose.project={project}", "-q"]):
                    raise runtime.RuntimeFailure("ResourcesStillPresent", "private project containers remain")
                if backend.inspect("network", record["network"], absent_ok=True):
                    raise runtime.RuntimeFailure("ResourcesStillPresent", "private project network remains")
                if volumes:
                    for name in record["volumes"]:
                        if backend.inspect("volume", name, absent_ok=True):
                            raise runtime.RuntimeFailure("ResourcesStillPresent", "private project volume remains")
    if purge and entry.exists():
        shutil.rmtree(entry)
    return {'project': project, 'removed_entry': purge}


def previous_publication(entry):
    """Old owner publications are deliberately not read or treated as authority."""
    pointer = Path(entry) / 'published'
    if not pointer.is_symlink():
        return publication.read(Path(entry))
    target = pointer.resolve(strict=False)
    if target.parent != (Path(entry) / 'publications').resolve():
        raise runtime.RuntimeFailure('RuntimeIdentityMismatch', 'invalid publication pointer')
    if not (target / 'entry.json').exists():
        return None
    return publication.read(Path(entry))


def validate_bucket_preflight(facts, cloud):
    expected = {"operation", "bucket", "request_id", "hierarchical_namespace", "versioning", "decision"}
    if (not isinstance(facts, dict) or set(facts) != expected or facts["bucket"] != cloud["bucket"]
            or facts["operation"] != "GetBucketInfo" or not isinstance(facts["request_id"], str)
            or not re.fullmatch(r"[a-zA-Z0-9_.-]+", facts["request_id"])):
        raise runtime.RuntimeFailure("BucketPreflightUnconfirmed", "missing result for the exact OSS bucket")
    actual = (facts["hierarchical_namespace"], facts["versioning"], facts["decision"])
    if actual not in (("Disabled", "Absent", "DeclareConditionalCreate"),
                      ("Disabled", "Enabled", "WithholdConditionalCreate"),
                      ("Disabled", "Suspended", "WithholdConditionalCreate")):
        public_categories = {"Disabled", "Enabled", "Suspended", "Absent", "Unrecognized",
                             "RejectHierarchicalNamespace", "RejectUnknownNamespace", "RejectUnknownVersioning"}
        public = dict(facts)
        for key in ("hierarchical_namespace", "versioning", "decision"):
            if not isinstance(public[key], str) or public[key] not in public_categories:
                public[key] = "Unrecognized"
        raise runtime.RuntimeFailure("BucketPreflightRejected", json.dumps(public, sort_keys=True))


def read_bucket_preflight(backend, snapshot, deadline):
    try:
        result = json.loads(backend.preflight_oss_bucket(snapshot, deadline=deadline))
    except runtime.RuntimeFailure as error:
        sdk_error = getattr(error, "stdout", "")
        if sdk_error:
            raise runtime.RuntimeFailure(error.code, f"{error}; GetBucketInfo: {sdk_error.strip()}") from error
        raise
    except ValueError as error:
        raise runtime.RuntimeFailure("BucketPreflightUnconfirmed", "invalid GetBucketInfo receipt") from error
    if not isinstance(result, dict) or result.pop("ok", None) is not True:
        raise runtime.RuntimeFailure("BucketPreflightUnconfirmed", "GetBucketInfo did not succeed")
    validate_bucket_preflight(result, snapshot["config"]["object_store"])
    return result


def attach_entry(owner, env_id, entry, config):
    entry = Path(entry).resolve()
    with runtime.file_lock(entry / '.entry.lock'):
        try:
            started = time.monotonic()
            deadline = started + owner.timeout
            inherited = None
            scope = None
            raw_context = os.environ.get('NOVA_FIXTURE_RUN_CONTEXT')
            if raw_context is not None:
                if len(raw_context) > 16384:
                    raise runtime.RuntimeFailure('RunBudgetRejected', 'inherited context exceeds its input bound')
                try:
                    inherited = json.loads(raw_context)
                except ValueError as error:
                    raise runtime.RuntimeFailure('RunBudgetRejected', 'invalid inherited run context JSON') from error
            if inherited is not None:
                from scratch import RunBudget, RunStorageScope, ScratchIdentity, RUN_STORAGE_ENV
                if not isinstance(inherited, dict) or 'identity' not in inherited:
                    raise runtime.RuntimeFailure('RunBudgetRejected', 'attach requires the original run context')
                saved = owner.read_saved_state()
                if not saved or saved['phase'] != 'ready':
                    raise runtime.RuntimeFailure('MachineUnavailable', 'shared fixture has no ready saved authority')
                identity = ScratchIdentity.from_dict(inherited['identity'])
                budget = RunBudget.admit(saved, identity, inherited=inherited,
                                         wall_clock=time.time, monotonic=time.monotonic)
                deadline = min(deadline, budget.deadline - budget.cleanup_grace_seconds)
                raw_scope = os.environ.get(RUN_STORAGE_ENV)
                if raw_scope is None or len(raw_scope) > 16384:
                    raise runtime.RuntimeFailure('InvalidScratchScope', 'attach requires its original bounded storage scope')
                try:
                    scope = RunStorageScope.from_dict(json.loads(raw_scope)).validate_against(identity, saved)
                except ValueError as error:
                    raise runtime.RuntimeFailure('InvalidScratchScope', 'invalid inherited storage scope JSON') from error
            previous = getattr(owner.backend, 'operation_deadline', None)
            owner.backend.operation_deadline = min(previous, deadline) if previous is not None else deadline
            try:
                # The lock protects configuration publication, not environment health.
                with owner.operation_snapshot(deadline=deadline,
                                          expected_generation=scope.machine['generation'] if scope else None,
                                          lock_deadline=time.monotonic() + 2) as snapshot:
                    if inherited is not None:
                        scope.validate_against(identity, snapshot)
                        RunBudget.admit(snapshot, identity, inherited=inherited,
                                        wall_clock=time.time, monotonic=time.monotonic).check(work=True)
                    metadata = {'worktree': env_id, 'ready': True, 'machine': snapshot,
                                'config': config, 'producer_receipt': snapshot['producer_receipt']}
                    cloud = snapshot["config"].get("object_store")
                    if cloud:
                        if config.get("object_store") != cloud:
                            raise runtime.RuntimeFailure("MachineVersionMismatch", "worktree object store differs from machine configuration")
                        if inherited is None:
                            metadata["bucket_preflight"] = read_bucket_preflight(owner.backend, snapshot, deadline)
                        else:
                            bound = previous_publication(entry)
                            if not bound or not bound['ready'] or bound["producer_receipt"] != snapshot["producer_receipt"]:
                                raise runtime.RuntimeFailure("BucketPreflightUnconfirmed", "original run lacks a bucket preflight from this activation")
                            metadata["bucket_preflight"] = bound.get("bucket_preflight")
                    return publication.publish(entry, metadata, render_entry)
            finally:
                owner.backend.operation_deadline = previous
        except runtime.RuntimeFailure:
            # Failed operation binding also invalidates discovery.
            # Pinned immutable publications stay readable for existing owners.
            unavailable = copy.deepcopy(config)
            publication.publish(entry, {'worktree': env_id, 'ready': False,
                'machine': None, 'config': unavailable, 'producer_receipt': None}, render_entry)
            raise


def prepare_entry(env_id, entry, config):
    # Offline preparation never labels saved facts as live readiness.
    config = copy.deepcopy(config)
    with runtime.file_lock(Path(entry) / '.entry.lock'):
        return publication.publish(Path(entry), {'worktree': env_id, 'ready': False,
            'machine': None, 'config': config, 'producer_receipt': None}, render_entry)


def release_entry(env_id, entry, *, purge=False):
    with runtime.file_lock(Path(entry) / '.entry.lock'):
        previous = previous_publication(entry)
        if not previous:
            return {'ready': False, 'published_dir': None}
        if previous['worktree'] != env_id:
            raise runtime.RuntimeFailure('RuntimeIdentityMismatch', 'entry belongs to another worktree')
        result = publication.publish(Path(entry), {'worktree': env_id, 'ready': False,
            'machine': None, 'config': previous['config'], 'producer_receipt': None}, render_entry)
        # Another run may still consume any immutable input. Without consumer
        # leases, releasing this entry does not authorize deleting those files.
        if purge:
            result['retained_publications'] = True
        return result


def worktree_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['up', 'down', 'status'])
    parser.add_argument('--prepare-only', '--no-docker', action='store_true')
    parser.add_argument('--profile', choices=['stock', 'rest-mv', *PUBLICATION_HOOK_SERVICES], default='stock')
    parser.add_argument('--hook-image')
    parser.add_argument('--runtime-only', action='store_true')
    parser.add_argument('--docker', action='store_true')
    parser.add_argument('--purge', action='store_true')
    parser.add_argument('--volumes', action='store_true')
    runtime.install_signal_handlers()
    args = parser.parse_args(argv)
    try:
        workspace = Path(os.environ.get('NOVAROCKS_WORKSPACE_ROOT', HERE.parent.parent)).resolve()
        config_file = Path(os.environ.get('NOVA_ENV_CONFIG_FILE', HERE / 'shared.env')).resolve()
        if args.operation == 'down' and not config_file.exists() and os.environ.get('NOVA_ENV_SHARED_DOCKER') == 'false':
            # Teardown retains exact caller ownership even after its temporary workspace vanished.
            settings = {'NOVA_ENV_SHARED_DOCKER': 'false', 'NOVA_ENV_COMPOSE_PROJECT': os.environ['NOVA_ENV_COMPOSE_PROJECT']}
        else:
            settings = load_settings(config_file)
        shared_value = settings.get('NOVA_ENV_SHARED_DOCKER', 'true')
        if shared_value not in ('true', 'false'):
            raise runtime.RuntimeFailure('InvalidConfiguration', 'NOVA_ENV_SHARED_DOCKER')
        shared = shared_value == 'true'
        update_value = os.environ.get('NOVA_ENV_UPDATE_CURRENT', 'true')
        if update_value not in ('true', 'false'):
            raise runtime.RuntimeFailure('InvalidConfiguration', 'NOVA_ENV_UPDATE_CURRENT')
        if not shared and update_value != 'false':
            raise runtime.RuntimeFailure('InvalidConfiguration', 'isolated requests must set NOVA_ENV_UPDATE_CURRENT=false')
        env_id = environment_identity(workspace)
        if not shared and args.operation != 'up' and os.environ.get('NOVA_ENV_ID'):
            env_id = runtime.safe_component(os.environ['NOVA_ENV_ID'])
            if env_id in ('.', '..'):
                raise runtime.RuntimeFailure('InvalidIdentity', env_id)
        # A shared publication and its W lock belong to the consumer worktree,
        # regardless of which checkout supplies this request's declarations.
        fixture_root = workspace / 'docker' / 'iceberg-rest' if shared else HERE
        entry = fixture_root / 'runtime' / env_id
        if args.operation == 'status':
            result = previous_publication(entry) if shared else (runtime.read_json(entry / 'manifest.json') if (entry / 'manifest.json').exists() else None)
        elif args.operation == 'down':
            if shared:
                if args.docker or args.volumes:
                    raise runtime.RuntimeFailure('ExplicitRuntimeManagementRequired', 'shared services are maintained only by fixture-runtime.sh')
                result = release_entry(env_id, entry, purge=args.purge)
            else:
                project = settings['NOVA_ENV_COMPOSE_PROJECT']
                result = isolated_down(entry, project, volumes=args.volumes or args.purge, purge=args.purge)
        else:
            if not workspace.is_dir():
                raise runtime.RuntimeFailure('InvalidConfiguration', 'workspace directory does not exist')
            config = request_config(workspace, settings, config_file, entry, shared=shared, update_current=update_value == 'true')
            if args.prepare_only:
                if shared:
                    result = prepare_entry(env_id, entry, config)
                else:
                    entry.mkdir(parents=True, exist_ok=True)
                    render_entry({'ready': False, 'worktree': env_id, 'config': config, 'publication_dir': str(entry), 'stable_runtime_dir': str(entry)}, entry)
                    result = {'ready': False, 'published_dir': str(entry)}
            else:
                if shared:
                    if args.profile != 'stock' or args.hook_image:
                        raise runtime.RuntimeFailure('InvalidConfiguration', 'hook profile requires an isolated request')
                    original_daemon = None
                    if os.environ.get("NOVA_FIXTURE_RUN_CONTEXT") not in (None, "null"):
                        from scratch import RunStorageScope
                        raw_scope = os.environ.get("NOVA_FIXTURE_RUN_STORAGE")
                        try:
                            if raw_scope is None or len(raw_scope) > 16384:
                                raise ValueError("missing bounded original storage binding")
                            original_daemon = RunStorageScope.from_dict(json.loads(raw_scope)).machine["daemon_id"]
                        except (ValueError, runtime.RuntimeFailure) as error:
                            prepare_entry(env_id, entry, config)
                            raise runtime.RuntimeFailure("RunBudgetRejected", "inherited attach requires its original storage binding") from error
                    # Resolve saved authority without a daemon query before budget admission.
                    owner = machine.MachineOwner(os.environ.get("NOVA_FIXTURE_MACHINE_ROOT"), daemon=original_daemon)
                    store = os.environ.get("NOVA_FIXTURE_STORE")
                    # An inherited run cannot create a replacement for its original fixture.
                    if os.environ.get("NOVA_FIXTURE_RUN_CONTEXT") in (None, "null"):
                        owner.ensure_created(store=Path(store) if store else None)
                    result = attach_entry(owner, env_id, entry, config)
                else:
                    with runtime.file_lock(entry / '.entry.lock'):
                        result = existing_private_entry(entry, settings['NOVA_ENV_COMPOSE_PROJECT'])
                        if result is None:
                            result = isolated_start(config, settings['NOVA_ENV_COMPOSE_PROJECT'], entry, args.profile, args.hook_image)
        if result is None:
            output = None
        else:
            output = {key: result[key] for key in ('ready', 'published_dir', 'project', 'removed_entry') if key in result}
            if result.get('machine'):
                output['machine'] = {key: result['machine'][key] for key in ('id', 'daemon_id', 'version', 'generation', 'phase')}
        print(json.dumps(output, sort_keys=True))
        return 0
    except runtime.RuntimeFailure as error:
        print(str(error), file=sys.stderr)
        return 75 if error.code in machine.BLOCKED else 1
    except (KeyError, OSError, ValueError) as error:
        print(f'InvalidConfiguration: {error}', file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'compose':
        os.execvpe('docker', ['docker', 'compose', *sys.argv[2:]], runtime.controlled_environment())
    raise SystemExit(worktree_main())
