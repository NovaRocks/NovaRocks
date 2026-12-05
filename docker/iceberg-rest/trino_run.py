#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Bind stock Trino containers to their exact image, inputs and fixture run."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import fixture_run
import fixture_runtime as runtime
import entry_publication as publication
from private_deadline import command_guard


def image_command(info):
    config = info.get("Config") or {}
    parts = [config.get("Entrypoint") or [], config.get("Cmd") or []]
    if not all(isinstance(value, list) for value in parts):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino image entrypoint is not an argv array")
    argv = parts[0] + parts[1]
    if not argv or not all(isinstance(value, str) and value and "\0" not in value for value in argv):
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino image has no exact saved entrypoint")
    return argv


def start(env_file, image, name, config_directory, backend=None):
    values, manifest, budget = fixture_run.admit(env_file)
    backend = backend or runtime.Docker(timeout=90)
    if budget:
        backend.timeout = min(backend.timeout, budget.remaining_seconds(work=True))
        backend.operation_deadline = budget.deadline - budget.cleanup_grace_seconds
    info = backend.inspect("image", image)
    if not info or not info.get("Id"):
        raise runtime.RuntimeFailure("FixturePrerequisiteMissing", "pinned Trino image is absent")
    record = manifest["runtime"]["machine"] if manifest.get("shared_docker") else manifest["runtime"]["catalog"]
    argv = image_command(info)
    if budget:
        budget.check()
        argv = command_guard(argv, budget.as_dict())
        backend.timeout = min(backend.timeout, budget.remaining_seconds(work=True))
        backend.operation_deadline = budget.deadline - budget.cleanup_grace_seconds
    runtime.safe_component(name)
    config_directory = Path(config_directory).resolve(strict=True)
    if budget:
        fixture_run.startup_sweep(env_file, budget=budget)
    with tempfile.TemporaryDirectory(prefix="novarocks-trino-env-") as directory:
        env = Path(directory) / "container.env"
        credentials = {"NOVA_TRINO_REST_WAREHOUSE": values["NOVA_ENV_REST_WAREHOUSE_URI"],
                       "NOVA_TRINO_S3_ACCESS_KEY": values["AWS_S3_ACCESS_KEY_ID"],
                       "NOVA_TRINO_S3_SECRET_KEY": values["AWS_S3_SECRET_ACCESS_KEY"]}
        if any("\n" in value or "\r" in value for value in credentials.values()):
            raise runtime.RuntimeFailure("InvalidConfiguration", "invalid private Trino environment")
        runtime.atomic_bytes(env, "".join(key + "=" + value + "\n" for key,value in credentials.items()).encode())
        identity = backend.command(["run", "--detach", "--rm", "--pull", "never", "--name", name,
            "--label", "org.novarocks.test=trino-fixture", "--network", record["network"],
            "--env-file", str(env), "--mount", "type=bind,src=" + str(config_directory) + ",dst=/etc/trino,readonly",
            "--entrypoint", argv[0], info["Id"], *argv[1:]])
    try:
        actual = backend.inspect("container", identity)
        if not actual or actual.get("Id") != identity or actual.get("Image") != info["Id"]:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino container differs from the captured image")
    except BaseException:
        if budget:
            backend.operation_deadline = budget.deadline
            backend.timeout = max(0.001, budget.remaining_seconds())
        # The returned full ID is our only cleanup target; never resolve a
        # mutable service or a reused container name after start.
        backend.command(["container", "rm", "--force", identity])
        if backend.inspect("container", identity, absent_ok=True):
            raise runtime.RuntimeFailure("ResourcesStillPresent", "failed Trino start did not actually exit")
        raise
    return identity


def role_mounts(env_file, manifest):
    directory = env_file.parent
    hashes = runtime.read_json(directory / "files.json")
    settings = manifest["novarocks"]
    mounts = {}
    for instance in publication.ROLE_INSTANCES:
        relative = publication.role_etc_path(instance)
        etc = (directory / relative).resolve(strict=True)
        if etc != directory / relative or Path(settings["role_etc_dirs"][instance]) != etc:
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "role directory is not in the selected publication")
        prefix = relative + "/"
        expected = {name.removeprefix(prefix): digest for name, digest in hashes.items()
                    if name.startswith(prefix)}
        actual = {str(path.relative_to(etc)): publication._hash(path)
                  for path in etc.rglob("*") if path.is_file() and not path.is_symlink()}
        if not expected or actual != expected or any(path.is_symlink() for path in etc.rglob("*")):
            raise runtime.RuntimeFailure("IncompletePublication", "role directory content changed")
        data = Path(settings["role_data_dirs"][instance])
        if not data.is_absolute():
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "role data directory is not absolute")
        mounts[instance] = {"etc_dir": str(etc), "data_dir": str(data),
                            "installation_id": settings["role_endpoints"][instance]["installation_id"],
                            "sha256": runtime.digest(actual)}
    return mounts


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
        "NOVA_TRINO_DISCOVERY_URI": f"http://{names['fe']}:{coordinator_port}",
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
    if not re.fullmatch(r"[0-9a-f]{64}", identity):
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


def start_cluster(env_file, image, name, receipt_path, backend=None):
    if not image or not name or receipt_path is None:
        raise runtime.RuntimeFailure("InvalidConfiguration", "cluster start requires an image, name and new receipt")
    runtime.safe_component(name)
    env_file = Path(env_file).resolve(strict=True)
    values, manifest, budget = fixture_run.admit(env_file)
    mounts = role_mounts(env_file, manifest)
    backend = backend or runtime.Docker(timeout=90)
    if budget:
        backend.timeout = min(backend.timeout, budget.remaining_seconds(work=True))
        backend.operation_deadline = budget.deadline - budget.cleanup_grace_seconds
    info = backend.inspect("image", image)
    if not info or not info.get("Id"):
        raise runtime.RuntimeFailure("FixturePrerequisiteMissing", "pinned Trino image is absent")
    record = manifest["runtime"]["machine"] if manifest.get("shared_docker") else manifest["runtime"]["catalog"]
    argv = image_command(info)
    if budget:
        argv = command_guard(argv, budget.as_dict())
    names = {instance: f"{name}-{instance}" for instance in publication.ROLE_INSTANCES}
    for alias in names.values():
        if len(alias) > 63 or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", alias):
            raise runtime.RuntimeFailure("InvalidConfiguration", "Trino fixture names must be DNS labels")
    coordinator_port = int(values["NOVA_ENV_FE_HTTP_PORT"])
    private = {instance: stock_environment(values, names, coordinator_port, instance) for instance in names}
    receipt = {"schema": 1, "env_file": str(env_file), "network": record["network"],
               "image_id": info["Id"], "coordinator_port": coordinator_port,
               "run_context": budget.as_dict() if budget else None,
               "instances": mounts, "started": False}
    with receipt_path.open("x", encoding="utf-8") as stream:
        json.dump(receipt, stream)
        stream.write("\n")
    if budget:
        fixture_run.startup_sweep(env_file, budget=budget)

    try:
        for instance, alias in names.items():
            mount = mounts[instance]
            mount["network_host"] = alias
            published = ["--publish", f"127.0.0.1::{coordinator_port}"] if instance == "fe" else []
            with tempfile.TemporaryDirectory(prefix="novarocks-trino-env-") as directory:
                env = Path(directory) / "container.env"
                cid = Path(directory) / "container.id"
                runtime.atomic_bytes(env, "".join(key + "=" + value + "\n"
                    for key, value in private[instance].items()).encode())
                if budget:
                    backend.timeout = min(90, budget.remaining_seconds(work=True))
                try:
                    identity = backend.command(["run", "--detach", "--rm", "--pull", "never",
                        "--cidfile", str(cid), "--name", alias, "--hostname", alias,
                        "--label", "org.novarocks.test=trino-fixture", "--network", record["network"],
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
            if instance == "fe":
                ports = actual["NetworkSettings"]["Ports"].get(f"{coordinator_port}/tcp") or []
                if len(ports) != 1 or ports[0].get("HostIp") != "127.0.0.1":
                    raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino coordinator requires one loopback endpoint")
                host_port = int(ports[0]["HostPort"])
                if not 1 <= host_port <= 65535:
                    raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "invalid loopback Trino coordinator port")
                receipt["coordinator_host_port"] = host_port
            mount.update(etc_read_only=True, data_private=True)
        receipt["started"] = True
        runtime.atomic_json(receipt_path, receipt)
        return receipt
    except BaseException as original:
        receipt["failure"] = str(original)
        settle_cluster(backend, budget, receipt)
        runtime.atomic_json(receipt_path, receipt)
        raise


def settle_cluster(backend, budget, receipt):
    for mount in reversed(list(receipt["instances"].values())):
        identity = mount.get("container_id")
        if identity and not mount.get("exited"):
            try:
                if budget:
                    backend.operation_deadline = budget.deadline
                    backend.timeout = min(90, budget.remaining_seconds())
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
    parser.add_argument("--env-file", required=True, type=Path)
    parser.add_argument("--image")
    parser.add_argument("--name")
    parser.add_argument("--config-dir", type=Path)
    parser.add_argument("--container")
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--evidence-dir", type=Path)
    parser.add_argument("--metrics")
    parser.add_argument("--source", type=Path)
    parser.add_argument("--jdbc-jar", help="declared host JDBC driver mounted read-only at /probe/trino-jdbc.jar")
    args, rest = parser.parse_known_args(argv)
    rest = rest[1:] if rest[:1] == ["--"] else rest
    runtime.install_signal_handlers()
    if args.operation in ("cli", "jdbc"):
        import trino_client_owner
        if not args.image or args.evidence_dir is None:
            raise runtime.RuntimeFailure("InvalidConfiguration", "client operation requires exact image and new evidence directory")
        if args.operation == "cli":
            result = trino_client_owner.cli(args.env_file, args.image, args.evidence_dir, rest, args.metrics)
        else:
            if args.source is None or not args.jdbc_jar:
                raise runtime.RuntimeFailure("InvalidConfiguration", "JDBC operation requires declared host driver and saved source")
            result = trino_client_owner.jdbc(args.env_file, args.image, args.evidence_dir, args.source, args.jdbc_jar, rest)
        sys.stdout.buffer.write(result.stdout)
        sys.stderr.buffer.write(result.stderr)
        return result.returncode
    if args.operation == "start":
        print(start(args.env_file, args.image, args.name, args.config_dir))
        return 0
    if args.operation == "start-cluster":
        print(json.dumps(start_cluster(args.env_file, args.image, args.name, args.receipt), sort_keys=True))
        return 0
    receipt = None
    if args.operation == "stop-cluster":
        if args.receipt is None:
            raise runtime.RuntimeFailure("InvalidConfiguration", "cluster cleanup requires its launch receipt")
        receipt = runtime.read_json(args.receipt)
        if receipt.get("schema") != 1 or receipt.get("env_file") != str(args.env_file.resolve(strict=True)):
            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "cluster receipt does not match its publication")
    if args.operation == "stop-cluster" or (args.operation == "stop"
            and os.environ.get("NOVA_FIXTURE_RUN_CONTEXT") not in (None, "null")):
        os.environ["NOVA_FIXTURE_CLEANUP_MODE"] = "true"
    _, _, budget = fixture_run.admit(args.env_file, inherited=receipt.get("run_context") if receipt else None)
    timeout = budget.remaining_seconds(work=os.environ.get("NOVA_FIXTURE_CLEANUP_MODE") != "true") if budget else 90
    backend = runtime.Docker(timeout=max(0.001, min(90, timeout)))
    if budget:
        backend.operation_deadline = budget.deadline - (0 if os.environ.get("NOVA_FIXTURE_CLEANUP_MODE") == "true" else budget.cleanup_grace_seconds)
    if receipt is not None:
        settled = settle_cluster(backend, budget, receipt)
        runtime.atomic_json(args.receipt, receipt)
        if not settled:
            raise runtime.RuntimeFailure("ResourcesStillPresent", "Trino cluster did not exit")
        return 0
    info = backend.inspect("container", args.container, absent_ok=args.operation == "stop")
    if args.operation == "stop":
        if info:
            if info.get("Id") != args.container:
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino cleanup requires its exact container ID")
            backend.command(["container", "rm", "--force", args.container])
            if backend.inspect("container", args.container, absent_ok=True):
                raise runtime.RuntimeFailure("ResourcesStillPresent", "Trino fixture did not exit")
        return 0
    if not info or info.get("Id") != args.container:
        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "Trino exec requires its exact container ID")
    if budget:
        timeout = budget.remaining_seconds(work=os.environ.get("NOVA_FIXTURE_CLEANUP_MODE") != "true")
    if args.operation == "protocol":
        rest = ["curl", "--silent", "--show-error", "--include", "--header", "Expect:", *rest]
    result = fixture_run.communicate(["docker", "exec", args.container, *rest], timeout=timeout,
                                    environment=runtime.controlled_environment())
    return result.returncode


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except runtime.RuntimeFailure as error:
        print(error, file=sys.stderr)
        raise SystemExit(75 if error.code in {"RunBudgetRejected", "FixturePrerequisiteMissing", "MachineUnavailable"} else 1)
    except subprocess.TimeoutExpired:
        print("RunBudgetExpired: original Trino fixture deadline expired", file=sys.stderr)
        raise SystemExit(124)
