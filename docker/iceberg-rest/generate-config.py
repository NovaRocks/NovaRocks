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

"""Render local NovaRocks and Spark inputs for document-managed services."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys

from oss_ops import OpsError, validate_config
from role_fixture import (
    LOCAL_RANGES, STABLE_ROLE_SLOTS, choose_ports, cloud_base, environment_identity,
    render_roles, text_file,
)

FIXTURE = Path(__file__).resolve().parent
ROLE_VARIABLES = {
    "coordinator": "NOVAROCKS_COORDINATOR_ETC_DIR",
    "worker0": "NOVAROCKS_WORKER_ETC_DIR",
    "worker1": "NOVAROCKS_WORKER1_ETC_DIR",
    "worker2": "NOVAROCKS_WORKER2_ETC_DIR",
}


SERVICE_OVERRIDES = (
    "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "NOVA_ENV_MINIO_PORT",
    "NOVA_ENV_MINIO_CONSOLE_PORT", "NOVA_ENV_REST_PORT", "NOVA_ENV_REST_MV_PORT",
    "NOVA_ENV_SPARK_PORT", "NOVA_ENV_HOOK_CONTROL_PORT",
    "NOVA_ENV_REST_SERVER_WAREHOUSE_URI", "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI",
)


def read_compose_env(path):
    """Read literal KEY=VALUE lines, matching the provisioner's output."""
    values = {}
    for line in path.read_text().splitlines():
        entry = line.strip()
        if not entry or entry.startswith("#"):
            continue
        key, separator, raw = entry.partition("=")
        if not separator or not re.fullmatch("[A-Za-z_][A-Za-z0-9_]*", key) or key in values:
            raise ValueError(f"invalid or duplicate Compose env key in {path}")
        raw = raw.strip()
        if raw.startswith("'") and raw.endswith("'") and "'" not in raw[1:-1]:
            value = raw[1:-1]
        elif re.fullmatch(r"[^\s'\x22#\x24\\]*", raw):
            value = raw
        else:
            raise ValueError(f"{key} in {path} must be an unquoted or single-quoted literal")
        values[key] = value
    return values


def port(values, name, fallback):
    value = int(values.get(name) or fallback)
    if not 0 < value < 65536:
        raise ValueError(f"{name} must be a valid TCP port")
    return value


def write_shell(output, name, overrides):
    cross_profile = {
        "AWS_REQUEST_CHECKSUM_CALCULATION", "AWS_RESPONSE_CHECKSUM_VALIDATION",
        "AWS_S3_ACCESS_KEY_ID", "AWS_S3_SECRET_ACCESS_KEY",
        "NOVA_ENV_OBJECT_STORE_CONFIG", "NOVA_OSS_ROLE_NAME", "NOVA_OSS_OPS_PYTHON",
        "NOVA_OSS_REGION", "NOVA_OSS_S3_ENDPOINT",
    }
    clear = "".join(f"unset {key}\n" for key in sorted(cross_profile - overrides.keys()))
    text_file(output, name, clear + "".join(
        f"export {key}={shlex.quote(str(value))}\n" for key, value in sorted(overrides.items())
    ))


def local_role_bindings(output, workspace):
    state_path = output / "role-bindings.json"
    try:
        state = json.loads(state_path.read_text())
    except FileNotFoundError:
        offset = int(hashlib.sha1(str(workspace).encode()).hexdigest()[:8], 16)
        state = {"ports": choose_ports(LOCAL_RANGES, offset), "shared_secret": secrets.token_urlsafe(32)}
        text_file(output, state_path.name, json.dumps(state, sort_keys=True) + "\n")
    ports = state["ports"]
    if set(ports) != set(LOCAL_RANGES) or len(set(ports.values())) != len(ports):
        raise ValueError(f"invalid role port map in {state_path}")
    for key in ports:
        port(ports, key, 0)
    if not isinstance(state["shared_secret"], str) or not state["shared_secret"]:
        raise ValueError(f"missing role trust material in {state_path}")
    return state


def local_storage(values, ports, exclusive):
    access_key = values.get("MINIO_ROOT_USER") or "novarocks"
    secret_key = values.get("MINIO_ROOT_PASSWORD") or (
        "novarocks-fixture-exclusive" if exclusive else "novarocks-fixture-shared"
    )
    return {
        "endpoint": f'http://127.0.0.1:{ports["minio"]}', "container_endpoint": "http://minio:9000",
        "region": "us-east-1", "path_style": "true", "access_key": access_key, "secret_key": secret_key,
    }


def oss_storage(cloud):
    region = cloud["region"]
    endpoint = f"https://s3.oss-{region}-internal.aliyuncs.com"
    return {
        "endpoint": endpoint, "container_endpoint": endpoint, "region": region, "path_style": "false",
        "native_endpoint": f"https://oss-{region}-internal.aliyuncs.com", "role_name": cloud["role_name"],
    }


def render_spark(output, name, storage, endpoints):
    properties = {
        "spark.master": "local[*]",
        "spark.app.name": "NovaRocksIcebergSpark",
        "spark.ui.bindAddress": "0.0.0.0",
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": "ice_rest",
        "spark.hadoop.fs.s3a.endpoint": storage["container_endpoint"],
        "spark.hadoop.fs.s3a.path.style.access": storage["path_style"],
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str("role_name" in storage).lower(),
    }
    if "role_name" in storage:
        properties.update({
            "spark.hadoop.fs.s3a.endpoint.region": storage["region"],
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.novarocks.fixture.auth.AliyunEcsV1CredentialsProvider",
        })
    else:
        properties.update({
            "spark.hadoop.fs.s3a.access.key": storage["access_key"],
            "spark.hadoop.fs.s3a.secret.key": storage["secret_key"],
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        })
    for catalog, (uri, warehouse) in endpoints.items():
        prefix = f"spark.sql.catalog.{catalog}"
        config = {
            "type": "rest", "uri": uri, "warehouse": warehouse,
            "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            "s3.endpoint": storage["container_endpoint"], "s3.path-style-access": storage["path_style"],
            "s3.region": storage["region"],
        }
        if "role_name" in storage:
            config.update({
                "client.region": storage["region"],
                "client.credentials-provider": "org.novarocks.fixture.auth.AliyunEcsCredentialsProvider",
                "client.credentials-provider.role-name": storage["role_name"],
            })
        else:
            config.update({
                "s3.access-key-id": storage["access_key"],
                "s3.secret-access-key": storage["secret_key"],
            })
        properties[prefix] = "org.apache.iceberg.spark.SparkCatalog"
        properties.update({f"{prefix}.{key}": value for key, value in config.items()})
    text_file(output, name, "".join(f"{key} {value}\n" for key, value in sorted(properties.items())))


def fixture_inputs(output, fixture_dir, env_id, *, exclusive=False, cloud=None, render=True):
    exclusive_suffix = "-exclusive" if exclusive else ""
    # Both OSS projects use the same verified images, with separate ports,
    # networks, volumes and warehouse prefixes.
    compose_env = output / ("compose.env" if cloud else f"compose{exclusive_suffix}.env")
    values = read_compose_env(compose_env) | os.environ
    if exclusive:
        # The Compose project has its own overrides even when the caller has
        # already sourced the shared project's ordinary environment.
        for key in SERVICE_OVERRIDES:
            setting = "NOVA_EXCLUSIVE_" + key.removeprefix("NOVA_ENV_")
            values[key] = values.get(setting, "")
    project = "nr-fixture-exclusive" if exclusive else "nr-fixture-shared"
    template = "compose-oss.yml" if cloud else f"compose{exclusive_suffix}.yml"
    compose_file = fixture_dir / template
    defaults = 29000 if exclusive else 28000
    ports = {
        "minio": port(values, "NOVA_ENV_MINIO_PORT", defaults),
        "console": port(values, "NOVA_ENV_MINIO_CONSOLE_PORT", defaults + 1),
        "rest": port(values, "NOVA_ENV_REST_PORT", defaults + 2),
        "rest_mv": port(values, "NOVA_ENV_REST_MV_PORT", defaults + 3),
        "spark": port(values, "NOVA_ENV_SPARK_PORT", defaults + 4),
    }
    storage = oss_storage(cloud) if cloud else local_storage(values, ports, exclusive)
    group = "exclusive" if exclusive else "shared"
    if cloud:
        base = cloud_base(cloud)
        fixture_root = base + "worktrees/" + env_id
        server_root = base + "fixtures/" + group
        if exclusive:
            fixture_root = server_root + "/worktrees/" + env_id
        rest_warehouse, rest_mv_warehouse = fixture_root + "/rest", fixture_root + "/rest-mv"
        extra_warehouse = fixture_root + "/novarocks-sql-test-iceberg-extra"
        benchmark_root = base + "benchmarks"
    else:
        fixture_root = f"fixtures/{group}/worktrees/{env_id}"
        server_root = f"s3://warehouse/fixtures/{group}"
        rest_warehouse, rest_mv_warehouse = f"s3://warehouse/{fixture_root}/rest", f"s3://warehouse/{fixture_root}/rest-mv"
        extra_warehouse = f"s3://novarocks/{fixture_root}/novarocks-sql-test-iceberg-extra"
        benchmark_root = "s3://novarocks/shared/benchmarks"
    if exclusive:
        # The hook server assigns table locations below its project warehouse.
        # Spark and the document graph oracle must observe that same root.
        rest_warehouse = values.get("NOVA_ENV_REST_SERVER_WAREHOUSE_URI") or server_root + "/rest"
        rest_mv_warehouse = values.get("NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI") or server_root + "/rest-mv"
    benchmark_root = values.get("NOVA_ENV_SHARED_BENCHMARK_ROOT") or benchmark_root
    primary = ("http://rest:8181", rest_warehouse)
    mv = ("http://rest-mv:8181", rest_mv_warehouse)
    catalogs = {"ice_rest": mv if exclusive else primary, "ice_rest_mv": mv}
    if exclusive:
        catalogs["ice_rest_stock"] = primary
    spark_name = f"spark-defaults{exclusive_suffix}.conf"
    if render:
        render_spark(output, spark_name, storage, catalogs)
    spark_defaults = output / spark_name
    env_file = output / f"env{exclusive_suffix}.sh"
    env = {
        "iceberg_rest_uri": f'http://127.0.0.1:{ports["rest"]}',
        "iceberg_rest_warehouse": rest_warehouse,
        "iceberg_rest_mv_uri": f'http://127.0.0.1:{ports["rest_mv"]}',
        "iceberg_rest_mv_warehouse": rest_mv_warehouse,
        "iceberg_test_warehouse": extra_warehouse,
        "oss_endpoint": storage["endpoint"],
        "oss_region": storage["region"],
        "oss_path_style": storage["path_style"],
        "fixture_object_store_kind": "aliyun-oss" if cloud else "minio",
        "iceberg_object_store_credential_mode": "node-local" if cloud else "static",
        "iceberg_object_store_credential_name": "iceberg-oss-data" if cloud else "iceberg-test-data",
        "iceberg_object_store_metadata_credential_name": "iceberg-oss-metadata" if cloud else "iceberg-test-data",
        "iceberg_object_store_data_credential_name": "iceberg-oss-data" if cloud else "iceberg-test-data",
        "iceberg_object_store_credential_generation": "v1",
        "spark_compose_project": project,
        "spark_compose_file": str(compose_file),
        "spark_compose_env": str(compose_env),
        "spark_compose_network": f"{project}_iceberg_net",
        "spark_defaults": str(spark_defaults),
        "spark_env_file": str(env_file),
    }
    common = {
        "NOVA_ENV_REST_ENV_FILE": str(env_file),
        "NOVA_ENV_COMPOSE_PROJECT": project,
        "NOVA_ENV_COMPOSE_NETWORK": env["spark_compose_network"],
        "NOVA_ENV_COMPOSE_FILE": str(compose_file),
        "NOVA_ENV_COMPOSE_ENV": str(compose_env),
        "NOVA_ENV_RUNTIME_DIR": str(output),
        "NOVA_ENV_REST_PORT": ports["rest"],
        "NOVA_ENV_REST_MV_PORT": ports["rest_mv"],
        "NOVA_ENV_SPARK_PORT": ports["spark"],
        "NOVA_ENV_REST_SERVER_WAREHOUSE_URI": values.get("NOVA_ENV_REST_SERVER_WAREHOUSE_URI") or server_root + "/rest",
        "NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI": values.get("NOVA_ENV_REST_MV_SERVER_WAREHOUSE_URI") or server_root + "/rest-mv",
        "NOVA_ENV_SHARED_BENCHMARK_ROOT": benchmark_root,
        "AWS_S3_ENDPOINT": storage["endpoint"],
        "NOVAROCKS_ICEBERG_REST_URI": env["iceberg_rest_uri"],
        "NOVAROCKS_ICEBERG_REST_WAREHOUSE": rest_warehouse,
        "NOVAROCKS_ICEBERG_REST_MV_URI": env["iceberg_rest_mv_uri"],
        "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE": rest_mv_warehouse,
        "NOVAROCKS_ICEBERG_TEST_WAREHOUSE": extra_warehouse,
        "NOVAROCKS_SPARK_DEFAULTS": str(spark_defaults),
        "NOVAROCKS_SPARK_REST_URI": catalogs["ice_rest"][0],
        "NOVAROCKS_SPARK_REST_MV_URI": mv[0],
        "NOVAROCKS_SPARK_S3_ENDPOINT": storage["container_endpoint"],
        "NOVAROCKS_SPARK_UI": f'http://127.0.0.1:{ports["spark"]}',
        "NOVAROCKS_SPARK_SQL": str(fixture_dir / "spark-sql.sh"),
        "NOVAROCKS_PAIMON_DOCKER_NETWORK": env["spark_compose_network"],
    }
    if cloud:
        env.update(oss_native_endpoint=storage["native_endpoint"], oss_role_name=storage["role_name"])
        common.update(NOVA_OSS_REGION=storage["region"], NOVA_OSS_ROLE_NAME=storage["role_name"],
                      NOVA_OSS_S3_ENDPOINT=storage["endpoint"], NOVA_ENV_OBJECT_STORE_KIND="aliyun-oss",
                      NOVA_OSS_OPS_PYTHON=values["NOVA_OSS_OPS_PYTHON"],
                      AWS_REQUEST_CHECKSUM_CALCULATION="WHEN_REQUIRED",
                      AWS_RESPONSE_CHECKSUM_VALIDATION="WHEN_REQUIRED")
    else:
        # TOML carries explicit environment references. The shared and exclusive
        # references remain distinct even when both are present in one process.
        prefix = "NOVA_FIXTURE_EXCLUSIVE" if exclusive else "NOVA_FIXTURE_SHARED"
        access_name, secret_name = f"{prefix}_OSS_AK", f"{prefix}_OSS_SK"
        env.update(oss_ak="${ENV:" + access_name + "}", oss_sk="${ENV:" + secret_name + "}")
        common.update({access_name: storage["access_key"], secret_name: storage["secret_key"]})
        common.update(NOVA_ENV_OBJECT_STORE_KIND="minio",
                      MINIO_ROOT_USER=storage["access_key"], MINIO_ROOT_PASSWORD=storage["secret_key"],
                      AWS_S3_ACCESS_KEY_ID=storage["access_key"], AWS_S3_SECRET_ACCESS_KEY=storage["secret_key"],
                      NOVA_ENV_MINIO_PORT=ports["minio"], NOVA_ENV_MINIO_CONSOLE_PORT=ports["console"])
    if exclusive and not cloud:
        hook_port = port(values, "NOVA_ENV_HOOK_CONTROL_PORT", 29005)
        env["publication_hook_control_uri"] = f"http://127.0.0.1:{hook_port}"
        common.update(NOVA_ENV_HOOK_CONTROL_PORT=hook_port,
                      NOVA_ENV_PUBLICATION_HOOK_CONTROL_URI=env["publication_hook_control_uri"])
        for key in SERVICE_OVERRIDES:
            common["NOVA_EXCLUSIVE_" + key.removeprefix("NOVA_ENV_")] = common[key]
    return env, common, benchmark_root


def resolve_datasets(workspace, output, specs, benchmark_root):
    resolver = workspace / "tests/sql/fixtures/benchmarks/resolve_benchmark_fixture.py"
    datasets = {}
    for spec in specs:
        suite, separator, scale = spec.partition("=")
        if not separator or not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value) for value in (suite, scale)):
            raise ValueError("--dataset requires SUITE=SCALE")
        scales = datasets.setdefault(suite, {})
        if scale in scales:
            raise ValueError(f"duplicate prepared dataset {suite} at scale {scale}")
        relative = f"datasets/{suite}-{scale}.json"
        result = subprocess.run(
            [sys.executable, str(resolver), "--workspace-root", str(workspace),
             "--suite", suite, "--scale", scale, "--shared-root", benchmark_root],
            check=True, stdout=subprocess.PIPE, text=True,
        )
        text_file(output, relative, result.stdout)
        scales[scale] = relative
    return datasets


def append_section(sections, name, values):
    sections.append(f"[{name}]\n" + "".join(
        f"{json.dumps(key)} = {json.dumps(value, ensure_ascii=False)}\n"
        for key, value in sorted(values.items())
    ))


def generate(workspace, output, *, include_exclusive, object_store_config, datasets):
    fixture_dir = workspace / "docker/iceberg-rest"
    if object_store_config and not object_store_config.is_absolute():
        raise ValueError("--object-store-config requires an absolute path")
    cloud = validate_config(json.loads(object_store_config.read_text())) if object_store_config else None
    if cloud and datasets:
        raise ValueError("prepared datasets require shared MinIO")
    env_id = environment_identity(workspace)
    role = local_role_bindings(output, workspace)
    ports = role["ports"]
    shared, exports, benchmark_root = fixture_inputs(output, fixture_dir, env_id, cloud=cloud)
    role_paths = {name: output / "roles" / name for name in STABLE_ROLE_SLOTS}
    data_paths = {name: output / "data" / slot for name, slot in STABLE_ROLE_SLOTS.items()}
    render_roles(role_paths, data_paths, env_id, ports,
                 rest={"warehouse": shared["iceberg_rest_warehouse"]},
                 rest_mv={"warehouse": shared["iceberg_rest_mv_warehouse"]},
                 region=shared["oss_region"], path_style=shared["oss_path_style"],
                 object_store=cloud, native_endpoint=shared.get("oss_native_endpoint"))
    exports.update({key: role_paths[name] for name, key in ROLE_VARIABLES.items()})
    shared.update({f"{name}_etc_dir": str(path) for name, path in role_paths.items()})
    exports.update({
        "NOVAROCKS_WORKSPACE_ROOT": workspace,
        "NOVA_ENV_ID": env_id,
        "NOVA_TRINO_DISCOVERY_URI": f'http://127.0.0.1:{ports["fe_http"]}',
        "NOVA_TRINO_NODE_ADDRESS": "127.0.0.1",
        "NOVAROCKS_SQL_TEST_CONFIG": output / "sql-test.toml",
        "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": role["shared_secret"],
        "NOVA_ENV_TRINO_PORT": ports["fe_http"],
        **{f"NOVA_ENV_{name.upper()}_PORT": value for name, value in ports.items()},
    })
    if cloud:
        exports["NOVA_ENV_OBJECT_STORE_CONFIG"] = object_store_config
    sections = []
    append_section(sections, "cluster", {"host": "127.0.0.1", "trino_port": str(ports["fe_http"]), "user": "root"})
    append_section(sections, "env", shared)
    if include_exclusive:
        exclusive, exclusive_exports, _ = fixture_inputs(output, fixture_dir, env_id, exclusive=True, cloud=cloud)
        if cloud:
            exclusive.update({f"{name}_etc_dir": str(path) for name, path in role_paths.items()})
            exclusive_exports["NOVA_ENV_OBJECT_STORE_CONFIG"] = object_store_config
        else:
            for key in ("NOVA_FIXTURE_EXCLUSIVE_OSS_AK", "NOVA_FIXTURE_EXCLUSIVE_OSS_SK"):
                exports[key] = exclusive_exports[key]
        write_shell(output, "env-exclusive.sh", exclusive_exports)
        append_section(sections, "exclusive_fixture", exclusive)
    for suite, scales in resolve_datasets(workspace, output, datasets, benchmark_root).items():
        append_section(sections, "prepared_datasets." + json.dumps(suite), scales)
    smoke = "spark-iceberg-v3-smoke.sql"
    text_file(output, smoke, (FIXTURE / "templates" / smoke).read_text(encoding="utf-8"))
    exports["NOVAROCKS_SPARK_V3_SMOKE_SQL"] = output / smoke
    text_file(output, "sql-test.toml", "\n".join(sections))
    write_shell(output, "env.sh", exports)
    return output / "sql-test.toml"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-root", type=Path, default=FIXTURE.parents[1])
    parser.add_argument("--output", type=Path)
    parser.add_argument("--with-exclusive", action="store_true")
    parser.add_argument("--object-store-config", type=Path)
    parser.add_argument("--dataset", action="append", default=[])
    args = parser.parse_args()
    workspace = args.workspace_root.resolve()
    output = (args.output or workspace / "docker/iceberg-rest/runtime/local").resolve()
    try:
        print(generate(workspace, output, include_exclusive=args.with_exclusive,
                       object_store_config=args.object_store_config, datasets=args.dataset))
    except (OSError, ValueError, KeyError, OpsError, subprocess.CalledProcessError) as error:
        print(f"FIXTURE CONFIGURATION FAILED: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
