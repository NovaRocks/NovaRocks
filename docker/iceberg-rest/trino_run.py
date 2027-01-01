#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Run Trino containers against the selected fixture and exact inputs."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys
import tempfile
import time

import trino_fixture as runtime

ROLE_VARIABLES = {
    "coordinator": "NOVAROCKS_COORDINATOR_ETC_DIR",
    "worker0": "NOVAROCKS_WORKER_ETC_DIR",
    "worker1": "NOVAROCKS_WORKER1_ETC_DIR",
    "worker2": "NOVAROCKS_WORKER2_ETC_DIR",
}


def image_command(info):
    config = info.get("Config") or {}
    parts = [config.get("Entrypoint") or [], config.get("Cmd") or []]
    if not all(isinstance(value, list) for value in parts):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino image entrypoint is not an argv array")
    argv = parts[0] + parts[1]
    if not argv or not all(isinstance(value, str) and value and "\0" not in value for value in argv):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino image has no exact saved entrypoint")
    return argv


def reference_catalogs(values, rest_uri):
    """The remaining endpoints behind the catalogs in reference-trino/."""
    mv_uri = runtime.required(values, "NOVAROCKS_SPARK_REST_MV_URI")
    return {
        "NOVA_TRINO_REST_MV_URI": mv_uri,
        "NOVA_TRINO_REST_MV_WAREHOUSE": runtime.required(values, "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE"),
        # The exclusive fixture serves ice_rest from the MV service. Its stock
        # catalog stays on the original service, which env.sh does not export.
        "NOVA_TRINO_REST_STOCK_URI": "http://rest:8181" if rest_uri == mv_uri else rest_uri,
        "NOVA_TRINO_REST_STOCK_WAREHOUSE": runtime.required(values, "NOVAROCKS_ICEBERG_REST_WAREHOUSE"),
    }


def start(env_file, image, name, config_directory, backend=None, *, cidfile=None, publish_http=False, mysql_network=None, without_rest=False):
    if not image or config_directory is None:
        raise runtime.RuntimeFailure("InvalidConfiguration", "Trino start requires an image and config directory")
    values = runtime.env_values(env_file) if env_file is not None else {}
    backend = backend or runtime.Docker(timeout=90)
    runtime.safe_component(name)
    config_directory = Path(config_directory).resolve(strict=True)
    if without_rest and (env_file is None or not publish_http):
        raise runtime.RuntimeFailure("InvalidConfiguration", "Hive requires a fixture and a managed HTTP reference")
    if mysql_network and not publish_http:
        raise runtime.RuntimeFailure("InvalidConfiguration", "MySQL requires a managed HTTP reference")
    if env_file is None:
        if not mysql_network:
            raise runtime.RuntimeFailure("InvalidConfiguration", "Trino requires a fixture network")
        network = mysql_network
        credentials = {}
    else:
        network = runtime.required(values, "NOVA_ENV_COMPOSE_NETWORK")
        credentials = {
            "NOVA_TRINO_S3_ACCESS_KEY": runtime.required(values, "AWS_S3_ACCESS_KEY_ID"),
            "NOVA_TRINO_S3_SECRET_KEY": runtime.required(values, "AWS_S3_SECRET_ACCESS_KEY"),
        }
        if not without_rest:
            rest_uri = runtime.required(values, "NOVAROCKS_SPARK_REST_URI")
            warehouse = ("NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE"
                         if rest_uri == values.get("NOVAROCKS_SPARK_REST_MV_URI")
                         else "NOVAROCKS_ICEBERG_REST_WAREHOUSE")
            credentials["NOVA_TRINO_REST_URI"] = rest_uri
            credentials["NOVA_TRINO_REST_WAREHOUSE"] = runtime.required(values, warehouse)
            if publish_http:
                credentials.update(reference_catalogs(values, rest_uri))
    if any(any(character in value for character in "\r\n\0") for value in credentials.values()):
        raise runtime.RuntimeFailure("InvalidConfiguration", "invalid private Trino environment")
    info = backend.inspect("image", image, absent_ok=True)
    argv = image_command(info) if info else []
    image_id = info["Id"] if info else image
    with tempfile.TemporaryDirectory(prefix="novarocks-trino-env-") as directory:
        env = Path(directory) / "container.env"
        cid = cidfile or Path(directory) / "container.id"
        runtime.atomic_bytes(env, "".join(key + "=" + value + "\n" for key, value in credentials.items()).encode())
        identity = None
        try:
            identity = backend.command(["run", "--detach", "--rm", "--pull", "never", "--name", name,
                "--cidfile", str(cid), "--label", "org.novarocks.test=trino-fixture", "--network", network,
                *(["--network", mysql_network] if mysql_network and env_file is not None else []),
                "--env-file", str(env), "--mount", "type=bind,src=" + str(config_directory) + ",dst=/etc/trino,readonly",
                *(["--publish", "127.0.0.1::8080"] if publish_http else []),
                *(["--entrypoint", argv[0]] if argv else []), image_id, *argv[1:]])
            if not re.fullmatch(r"[0-9a-f]{64}", identity):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino run must return a full container ID")
            actual = backend.inspect("container", identity)
            if not info or not actual or actual.get("Id") != identity or actual.get("Image") != image_id:
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino container differs from the captured image")
        except BaseException:
            if Path(cid).is_file():
                identity = Path(cid).read_text().strip() or identity
            if identity:
                stop_instance(backend, identity, expected_name=name)
            raise
    return identity


def role_mounts(values, deadline):
    mounts = {}
    node_hashes = {}
    for instance, key in ROLE_VARIABLES.items():
        etc = Path(runtime.required(values, key))
        if etc.resolve(strict=True) != etc or not etc.is_dir():
            raise runtime.RuntimeFailure("InvalidConfiguration", "role directory must be canonical")
        files = {}
        for path in migrated_paths(etc, deadline):
            if not stat.S_ISREG(path.lstat().st_mode):
                raise runtime.RuntimeFailure("InvalidConfiguration", "role directory contains a non-regular input")
            files[path.relative_to(etc).as_posix()] = input_hash(path, deadline)
        node = {}
        for line in (etc / "node.properties").read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                name, value = line.split("=", 1)
                node[name.strip()] = value.strip()
        data = Path(runtime.required(node, "node.data-dir"))
        if not data.is_absolute():
            raise runtime.RuntimeFailure("InvalidConfiguration", "role data directory must be absolute")
        mounts[instance] = {"etc_dir": str(etc), "data_dir": str(data),
                            "installation_id": runtime.required(node, "node.id"), "sha256": runtime.digest(files)}
        node_hashes[instance] = files["node.properties"]
    return mounts, node_hashes


def migrated_path(value, root):
    if not isinstance(value, str) or not value or "\0" in value:
        raise runtime.RuntimeFailure("InvalidConfiguration", "migrated Trino input path must be absolute")
    path = Path(value)
    try:
        canonical = path.is_absolute() and value == str(path) and path.resolve(strict=True) == path
    except (OSError, RuntimeError):
        canonical = False
    if not canonical or path == root or root not in path.parents:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino input must be canonical under the receipt directory")
    return path


def migrated_file(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise OSError("not a regular file")
    return os.fdopen(fd, "rb")


def migrated_paths(etc, budget):
    pending = [etc]
    while pending:
        budget.check()
        directory = pending.pop()
        if directory.resolve(strict=True) != directory:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino directory is no longer canonical")
        with os.scandir(directory) as entries:
            for entry in entries:
                budget.check()
                path = Path(entry.path)
                if entry.is_dir(follow_symlinks=False):
                    pending.append(path)
                else:
                    yield path


def input_hash(path, deadline):
    digest = hashlib.sha256()
    with migrated_file(path) as stream:
        for chunk in iter(lambda: stream.read(64 * 1024), b""):
            deadline.check()
            digest.update(chunk)
    return digest.hexdigest()


def migrated_inventory(etc, expected, budget):
    actual = {}
    try:
        for path in migrated_paths(etc, budget):
            if not stat.S_ISREG(path.lstat().st_mode):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino directory contains a non-regular input")
            relative = path.relative_to(etc).as_posix()
            if relative not in expected:
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino file inventory differs from its manifest")
            actual[relative] = input_hash(path, budget)
    except OSError as error:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino input became unreadable") from error
    if actual != expected:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino file inventory or hashes differ from its manifest")
    return runtime.digest(actual)


def unique_manifest_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate manifest key")
        obj[key] = value
    return obj


def migrated_role_mounts(manifest_path, receipt_path, mounts, node_hashes, budget):
    budget.check()
    receipt_root = receipt_path.parent.resolve(strict=True)
    path = migrated_path(str(manifest_path), receipt_root)
    try:
        with migrated_file(path) as stream:
            body = stream.read(1024 * 1024 + 1)
        if len(body) > 1024 * 1024:
            raise ValueError("migrated manifest exceeds its input bound")
        manifest = json.loads(body, object_pairs_hook=unique_manifest_keys)
    except (OSError, ValueError) as error:
        raise runtime.RuntimeFailure("InvalidConfiguration", "unreadable migrated Trino role manifest") from error
    budget.check()
    if (not isinstance(manifest, dict) or set(manifest) != {"schema_version", "roles"}
            or type(manifest["schema_version"]) is not int or manifest["schema_version"] != 2
            or not isinstance(manifest["roles"], dict) or set(manifest["roles"]) != set(mounts)):
        raise runtime.RuntimeFailure("InvalidConfiguration", "migrated Trino manifest requires schema 2 and four exact roles")
    directories = {Path(mount["etc_dir"]) for mount in mounts.values()}
    if any(directory in path.parents for directory in directories):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino manifest overlaps a selected role directory")
    inventories = {}
    for instance, mount in mounts.items():
        row = manifest["roles"][instance]
        if not isinstance(row, dict) or set(row) != {"etc_dir", "files"} or not isinstance(row["files"], dict):
            raise runtime.RuntimeFailure("InvalidConfiguration", "invalid migrated Trino role manifest row")
        etc = migrated_path(row["etc_dir"], receipt_root)
        if (not etc.is_dir() or any(character in str(etc) for character in ',"\r\n')
                or etc in path.parents or etc in directories
                or any(etc in other.parents or other in etc.parents for other in directories)):
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino role directories must be disjoint bind sources")
        expected = row["files"]
        for name, digest in expected.items():
            relative = PurePosixPath(name)
            if (not relative.parts or relative.is_absolute() or ".." in relative.parts
                    or relative.as_posix() != name or "\\" in name or "\0" in name
                    or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
                raise runtime.RuntimeFailure("InvalidConfiguration", "invalid migrated Trino relative file hash")
        if "node.properties" not in expected or expected["node.properties"] != node_hashes[instance]:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "migrated Trino node.properties differs from its selected role")
        mount.update(etc_dir=str(etc), sha256=migrated_inventory(etc, expected, budget))
        directories.add(etc)
        inventories[instance] = expected
    return {"path": str(path), "sha256": hashlib.sha256(body).hexdigest()}, inventories


def stock_environment(values, names, coordinator_port, instance):
    required = {
        "NOVAROCKS_SPARK_REST_URI", "NOVAROCKS_SPARK_S3_ENDPOINT",
        "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET", "AWS_S3_ACCESS_KEY_ID", "AWS_S3_SECRET_ACCESS_KEY",
    }
    missing = required.difference(values)
    if missing:
        raise runtime.RuntimeFailure(
            "FixturePrerequisiteMissing", "stock Trino environment requires " + ", ".join(sorted(missing)))
    settings = {
        "NOVA_TRINO_DISCOVERY_URI": f"http://{names['coordinator']}:{coordinator_port}",
        "NOVA_TRINO_NODE_ADDRESS": names[instance],
        "NOVAROCKS_ICEBERG_REST_URI": values["NOVAROCKS_SPARK_REST_URI"],
        "AWS_S3_ENDPOINT": values["NOVAROCKS_SPARK_S3_ENDPOINT"],
        "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET": values["NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET"],
        "AWS_S3_ACCESS_KEY_ID": values["AWS_S3_ACCESS_KEY_ID"],
        "AWS_S3_SECRET_ACCESS_KEY": values["AWS_S3_SECRET_ACCESS_KEY"],
    }
    if "NOVAROCKS_SPARK_REST_MV_URI" in values:
        settings["NOVAROCKS_ICEBERG_REST_MV_URI"] = values["NOVAROCKS_SPARK_REST_MV_URI"]
    if any("\n" in value or "\r" in value or "\0" in value for value in settings.values()):
        raise runtime.RuntimeFailure("InvalidConfiguration", "invalid private Trino environment")
    return settings


def stop_instance(backend, identity, *, expected_image=None, expected_name=None):
    if not identity or not re.fullmatch(r"[0-9a-f]{64}", identity):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino cleanup requires its full container ID")
    info = backend.inspect("container", identity, absent_ok=True)
    if info:
        if info.get("Id") != identity:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino cleanup requires its exact container ID")
        if ((expected_image is not None and info.get("Image") != expected_image)
                or (expected_name is not None and info.get("Name") != "/" + expected_name)):
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino cleanup identity differs from its launch")
        backend.command(["container", "rm", "--force", identity])
    if backend.inspect("container", identity, absent_ok=True):
        raise runtime.RuntimeFailure("ResourcesStillPresent", "Trino fixture did not exit")


def start_cluster(env_file, image, name, receipt_path, backend=None, *, migrated_role_manifest=None, remaining=90):
    if not image or not name or receipt_path is None:
        raise runtime.RuntimeFailure("InvalidConfiguration", "cluster start requires an image, name and new receipt")
    runtime.safe_component(name)
    env_file = Path(env_file).resolve(strict=True)
    values = runtime.env_values(env_file)
    network = runtime.required(values, "NOVA_ENV_COMPOSE_NETWORK")
    deadline = runtime.CommandDeadline(remaining)
    mounts, node_hashes = role_mounts(values, deadline)
    migrated = None
    if migrated_role_manifest is not None:
        migrated, inventories = migrated_role_mounts(
            migrated_role_manifest, receipt_path, mounts, node_hashes, deadline)
    backend = backend or runtime.Docker(timeout=90)
    backend.operation_deadline = deadline.deadline
    info = backend.inspect("image", image, absent_ok=True)
    if not info or not info.get("Id"):
        raise runtime.RuntimeFailure("FixturePrerequisiteMissing", f"pinned Trino image is absent: {image}")
    argv = image_command(info)
    names = {instance: f"{name}-{instance}" for instance in ROLE_VARIABLES}
    for alias in names.values():
        if len(alias) > 63 or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", alias):
            raise runtime.RuntimeFailure("InvalidConfiguration", "Trino fixture names must be DNS labels")
    coordinator_port = int(values["NOVA_ENV_FE_HTTP_PORT"])
    private = {instance: stock_environment(values, names, coordinator_port, instance) for instance in names}
    receipt = {"schema": 1, "env_file": str(env_file), "network": network,
               "image_id": info["Id"], "coordinator_port": coordinator_port,
               "instances": mounts, "started": False}
    if migrated is not None:
        receipt["migrated_role_manifest"] = migrated
    with receipt_path.open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream)
        stream.write("\n")

    try:
        for instance, alias in names.items():
            mount = mounts[instance]
            mount["network_host"] = alias
            published = ["--publish", f"127.0.0.1::{coordinator_port}"] if instance == "coordinator" else []
            with tempfile.TemporaryDirectory(prefix="novarocks-trino-env-") as directory:
                env = Path(directory) / "container.env"
                cid = Path(directory) / "container.id"
                runtime.atomic_bytes(env, "".join(key + "=" + value + "\n"
                    for key, value in private[instance].items()).encode())
                try:
                    identity = backend.command(["run", "--detach", "--rm", "--pull", "never",
                        "--cidfile", str(cid), "--name", alias, "--hostname", alias,
                        "--label", "org.novarocks.test=trino-fixture", "--network", network,
                        "--add-host", "novarocks-host:host-gateway",
                        "--env-file", str(env),
                        "--mount", "type=bind,src=" + mount["etc_dir"] + ",dst=/etc/trino,readonly",
                        "--mount", "type=tmpfs,tmpfs-mode=1777,dst=" + mount["data_dir"],
                        *published,
                        "--entrypoint", argv[0], info["Id"], *argv[1:]])
                except BaseException:
                    if cid.exists():
                        mount["container_id"] = cid.read_text().strip()
                    raise
            if not re.fullmatch(r"[0-9a-f]{64}", identity):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino run must return a full container ID")
            mount["container_id"] = identity
            runtime.atomic_json(receipt_path, receipt)
            actual = backend.inspect("container", identity)
            if not actual or actual.get("Id") != identity or actual.get("Image") != info["Id"]:
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino container differs from the captured image")
            bound = {binding["Destination"]: binding for binding in actual["Mounts"]}
            inputs = bound.get("/etc/trino", {})
            data = bound.get(mount["data_dir"], {})
            if (inputs.get("Type") != "bind" or inputs.get("Source") != mount["etc_dir"]
                    or inputs.get("RW") is not False or data.get("Type") != "tmpfs"
                    or data.get("RW") is not True):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino container has an unexpected role mount")
            if instance == "coordinator":
                ports = actual["NetworkSettings"]["Ports"].get(f"{coordinator_port}/tcp") or []
                if len(ports) != 1 or ports[0].get("HostIp") != "127.0.0.1":
                    raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino coordinator requires one loopback endpoint")
                host_port = int(ports[0]["HostPort"])
                if not 1 <= host_port <= 65535:
                    raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "invalid loopback Trino coordinator port")
                receipt["coordinator_host_port"] = host_port
            if migrated is not None:
                migrated_inventory(Path(mount["etc_dir"]), inventories[instance], deadline)
            mount.update(etc_read_only=True, data_private=True)
        receipt["started"] = True
        runtime.atomic_json(receipt_path, receipt)
        return receipt
    except BaseException as original:
        receipt["failure"] = str(original)
        backend.operation_deadline = time.monotonic() + 30
        settle_cluster(backend, receipt)
        runtime.atomic_json(receipt_path, receipt)
        raise


def settle_cluster(backend, receipt):
    for mount in reversed(list(receipt["instances"].values())):
        identity = mount.get("container_id")
        if identity and not mount.get("exited"):
            try:
                stop_instance(backend, identity, expected_image=receipt["image_id"],
                              expected_name=mount["network_host"])
                mount["exited"] = True
            except runtime.RuntimeFailure as error:
                mount["cleanup_error"] = str(error)
    return all(mount.get("exited") for mount in receipt["instances"].values()
               if mount.get("container_id"))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("start", "start-cluster", "exec", "stop", "stop-cluster", "cli", "protocol", "jdbc"))
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--mysql-network")
    parser.add_argument("--without-rest", action="store_true",
                        help="use only the selected fixture network and S3 for a Hive reference")
    parser.add_argument("--image")
    parser.add_argument("--remaining", type=float, default=90)
    parser.add_argument("--name")
    parser.add_argument("--config-dir", type=Path)
    parser.add_argument("--container")
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--cidfile", type=Path)
    parser.add_argument("--publish-http", action="store_true",
                        help="start: publish container port 8080 on a random 127.0.0.1 port and bind every reference catalog")
    parser.add_argument("--migrated-role-manifest")
    parser.add_argument("--evidence-dir", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--jdbc-jar", help="declared host JDBC driver mounted read-only at /probe/trino-jdbc.jar")
    args, rest = parser.parse_known_args(argv)
    if args.without_rest and not (args.operation == "start" and args.publish_http and args.env_file):
        parser.error("--without-rest requires start --publish-http --env-file")
    if args.mysql_network and not (args.operation == "start" and args.publish_http):
        parser.error("--mysql-network requires start --publish-http")
    if not args.env_file and not args.mysql_network and args.operation != "stop":
        parser.error("--env-file is required for this operation")
    rest = rest[1:] if rest[:1] == ["--"] else rest
    runtime.install_signal_handlers()
    if args.publish_http and args.operation != "start":
        raise runtime.RuntimeFailure("InvalidConfiguration", "--publish-http requires start")
    if args.migrated_role_manifest is not None and args.operation != "start-cluster":
        raise runtime.RuntimeFailure("InvalidConfiguration", "migrated Trino role manifest requires start-cluster")
    if args.operation in ("cli", "jdbc"):
        import trino_client_owner
        if not args.image or args.evidence_dir is None:
            raise runtime.RuntimeFailure("InvalidConfiguration", "client operation requires exact image and new evidence directory")
        if args.operation == "cli":
            result = trino_client_owner.cli(args.env_file, args.image, args.evidence_dir, rest, remaining=args.remaining)
        else:
            if args.source is None or not args.jdbc_jar:
                raise runtime.RuntimeFailure("InvalidConfiguration", "JDBC operation requires declared host driver and saved source")
            result = trino_client_owner.jdbc(args.env_file, args.image, args.evidence_dir, args.source, args.jdbc_jar, rest, remaining=args.remaining)
        sys.stdout.buffer.write(result.stdout)
        sys.stderr.buffer.write(result.stderr)
        return result.returncode
    if args.operation == "start":
        runtime.CommandDeadline(args.remaining)
        backend = runtime.Docker(timeout=args.remaining)
        print(start(args.env_file, args.image, args.name, args.config_dir, backend,
                    cidfile=args.cidfile, publish_http=args.publish_http, mysql_network=args.mysql_network,
                    without_rest=args.without_rest))
        return 0
    if args.operation == "start-cluster":
        receipt = start_cluster(args.env_file, args.image, args.name, args.receipt,
                                migrated_role_manifest=args.migrated_role_manifest, remaining=args.remaining)
        print(json.dumps(receipt, sort_keys=True))
        return 0
    receipt = None
    if args.operation == "stop-cluster":
        if args.receipt is None:
            raise runtime.RuntimeFailure("InvalidConfiguration", "cluster cleanup requires its launch receipt")
        receipt = runtime.read_json(args.receipt)
        if receipt.get("schema") != 1 or receipt.get("env_file") != str(args.env_file.resolve(strict=True)):
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "cluster receipt does not match the selected fixture environment")
    deadline = runtime.CommandDeadline(args.remaining)
    backend = runtime.Docker(timeout=args.remaining)
    backend.operation_deadline = deadline.deadline
    if receipt is not None:
        settled = settle_cluster(backend, receipt)
        runtime.atomic_json(args.receipt, receipt)
        if not settled:
            raise runtime.RuntimeFailure("ResourcesStillPresent", "Trino cluster did not exit")
        return 0
    if args.operation == "stop":
        stop_instance(backend, args.container)
        return 0
    if not args.container or not re.fullmatch(r"[0-9a-f]{64}", args.container):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino exec requires its exact container ID")
    info = backend.inspect("container", args.container)
    if not info or info.get("Id") != args.container:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino exec requires its exact container ID")
    if args.operation == "protocol":
        rest = ["curl", "--silent", "--show-error", "--include", "--header", "Expect:", *rest]
    result = runtime.communicate(["docker", "exec", args.container, *rest], timeout=deadline.remaining_seconds(),
                                    environment=runtime.controlled_environment())
    return result.returncode


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except runtime.RuntimeFailure as error:
        print(error, file=sys.stderr)
        raise SystemExit(75 if error.code == "FixturePrerequisiteMissing" else 1)
    except subprocess.TimeoutExpired:
        print("TrinoOperationTimeout: command exceeded its time limit", file=sys.stderr)
        raise SystemExit(124)
