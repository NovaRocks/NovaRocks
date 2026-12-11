#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.

"""Observe the released MySQL client's first-packet phase on the original SQL listener."""

import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[5] / "docker/iceberg-rest"))
import fixture_runtime as runtime
from private_deadline import command_guard

CONNECT_SECONDS = 3
CLIENT_LABEL = "org.novarocks.test.mysql-client-refusal"
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
NATIVE_ERROR = re.compile(r"ERROR ([0-9]+) \(([A-Z0-9]{5})\): (.+)")
CLIENT_COMMAND = r'''
set -eu
unset MYSQL_PWD
boot_id="$(cat /proc/sys/kernel/random/boot_id)"
network="$(readlink /proc/self/ns/net)"
printf 'NOVA_MYSQL_BOOT_ID=%s\n' "$boot_id"
printf 'NOVA_MYSQL_NETWORK_NAMESPACE=%s\n' "$network"
[ "$boot_id" = "$NOVA_TRINO_HOST_BOOT_ID" ] && [ "$network" = "$NOVA_TRINO_HOST_NETWORK" ] || exit 75
mysql --no-defaults --no-login-paths --version
code=0
mysql "$@" || code=$?
printf 'NOVA_MYSQL_CLIENT_EXIT=%s\n' "$code"
exit "$code"
'''


class ProbeFailure(RuntimeError):
    pass


def require(condition, detail):
    if not condition:
        raise ProbeFailure(detail)


def classify_client(exit_code, stderr):
    """A readiness timeout before the first read is distinct from a read failure."""
    if exit_code == 0:
        return "mysql-protocol"
    lines = stderr.strip().splitlines()
    failure = NATIVE_ERROR.fullmatch(lines[0]) if len(lines) == 1 else None
    if exit_code != 1 or failure is None:
        return "unconfirmed"
    code, state, message = failure.groups()
    if (code, state, message) == (
        "2013", "HY000", "Lost connection to MySQL server at 'waiting for initial communication packet', system error: 110"
    ):
        # MySQL csm_complete_connect emits this after connecting and before csm_read_greeting.
        return "connected-no-first-packet"
    if int(code) < 2000 or int(code) >= 3000 or int(code) in {2007, 2026, 2059, 2061}:
        return "mysql-protocol"
    return "unconfirmed"


def docker(root, stage, args, deadline):
    evidence = Path(tempfile.mkdtemp(prefix=f"{stage}-", dir=root))
    argv = ["docker", *args]
    runtime.atomic_json(evidence / "command.json", {"argv": argv})
    remaining = deadline - time.monotonic()
    require(remaining > 0, f"original work or cleanup deadline expired before {stage}")
    try:
        outcome = subprocess.run(argv, capture_output=True, timeout=remaining,
                                 env=runtime.controlled_environment())
    except subprocess.TimeoutExpired as error:
        runtime.atomic_bytes(evidence / "stdout", error.stdout or b"")
        runtime.atomic_bytes(evidence / "stderr", error.stderr or b"")
        runtime.atomic_json(evidence / "exit.json", {"timed_out": True})
        raise ProbeFailure(f"outer Docker deadline expired during {stage}") from error
    runtime.atomic_bytes(evidence / "stdout", outcome.stdout)
    runtime.atomic_bytes(evidence / "stderr", outcome.stderr)
    runtime.atomic_json(evidence / "exit.json", {
        "code": outcome.returncode, "timed_out": False, "actual_exit": True,
    })
    require(time.monotonic() < deadline, f"original work or cleanup deadline elapsed during {stage}")
    return outcome


def inspect(root, identity, deadline, *, required=True):
    result = docker(root, "inspect", ["container", "inspect", "--format", "{{json .}}", identity], deadline)
    if result.returncode:
        diagnostic = result.stderr.decode(errors="replace").strip()
        if not required and diagnostic in {
            f"Error: No such container: {identity}",
            f"Error response from daemon: No such container: {identity}",
        }:
            return None
        raise ProbeFailure(f"Docker did not inspect the owned MySQL client: {diagnostic}")
    return json.loads(result.stdout)


def verify_container(info, owner):
    require(
        CONTAINER_ID.fullmatch(info.get("Id", ""))
        and info.get("Name") == "/" + owner["name"]
        and info.get("Image") == owner["image_id"]
        and info["Config"]["Labels"].get(CLIENT_LABEL) == owner["token"]
        and info["HostConfig"]["NetworkMode"] == "host",
        "MySQL client container differs from the registered run resource",
    )


def launch(root, args, owner, work_deadline):
    cidfile = root / "container-id"
    address = urlsplit(args.nova)
    require(address.scheme == "http" and address.netloc == f"127.0.0.1:{address.port}"
            and address.port and not (address.path or address.query or address.fragment),
            "MySQL client target must be the original loopback SQL endpoint")
    command = [
        "/bin/sh", "-c", CLIENT_COMMAND, "mysql-client-refusal",
        "--no-defaults", "--no-login-paths", "--protocol=TCP",
        "--host=127.0.0.1", f"--port={address.port}", "--user=trc9_protocol_probe",
        f"--connect-timeout={CONNECT_SECONDS}", "--execute=SELECT 1",
    ]
    require(work_deadline - time.monotonic() > CONNECT_SECONDS,
            "original work window cannot accommodate the MySQL client's own deadline")
    guard_context = dict(owner["run_context"])
    guard_context["deadline_unix_ms"] = min(
        guard_context["deadline_unix_ms"],
        int((time.time() + work_deadline - time.monotonic()) * 1000)
        + 1000 * guard_context["cleanup_grace_seconds"],
    )
    guarded = command_guard(command, guard_context)
    actual_boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    actual_network = os.readlink("/proc/self/ns/net")
    intent = root / "owner.json"
    owner["phase"] = "creating"
    runtime.atomic_json(intent, owner)
    created = docker(root, "create", [
        "container", "create", "--pull", "never", "--network", "host",
        "--name", owner["name"], "--label", f"{CLIENT_LABEL}={owner['token']}",
        "--cidfile", str(cidfile), "--env", "LC_ALL=C",
        "--env", f"NOVA_TRINO_HOST_BOOT_ID={actual_boot}",
        "--env", f"NOVA_TRINO_HOST_NETWORK={actual_network}",
        "--entrypoint", guarded[0], owner["image_id"], *guarded[1:],
    ], work_deadline)
    require(created.returncode == 0, "Docker did not create the MySQL client container")
    identity = cidfile.read_text().strip()
    require(CONTAINER_ID.fullmatch(identity) and created.stdout.decode().strip() == identity,
            "Docker did not return the exact MySQL client container ID")
    owner.update(container_id=identity, phase="created")
    runtime.atomic_json(intent, owner)
    verify_container(inspect(root, identity, work_deadline), owner)

    require(work_deadline - time.monotonic() > CONNECT_SECONDS,
            "client cannot start within its own deadline before the original work deadline")
    exited = docker(root, "start", ["container", "start", "--attach", identity], work_deadline)
    status = inspect(root, identity, work_deadline)
    verify_container(status, owner)
    state = status["State"]
    stdout = exited.stdout.decode()
    lines = stdout.splitlines()
    image_version = owner["image_alias"].split("@", 1)[0].rsplit(":", 1)[-1]
    require(
        len(lines) == 4
        and lines[0] == f"NOVA_MYSQL_BOOT_ID={actual_boot}"
        and lines[1] == f"NOVA_MYSQL_NETWORK_NAMESPACE={actual_network}"
        and re.search(rf"\bVer {re.escape(image_version)} for Linux\b", lines[2])
        and lines[3] == f"NOVA_MYSQL_CLIENT_EXIT={exited.returncode}"
        and state["Status"] == "exited" and not state["Running"] and state["ExitCode"] == exited.returncode,
        "missing corroborated native MySQL client identity, shared network namespace, or exit status",
    )
    classification = classify_client(exited.returncode, exited.stderr.decode(errors="replace"))
    result = {
        "status": "PASS" if classification == "connected-no-first-packet" else "FAIL",
        "target": args.nova, "image": owner["image_id"], "alias": owner["image_alias"],
        "observation": classification, "client_exit": exited.returncode, "container_id": identity,
        "client_version": lines[2], "network_namespace": actual_network, "boot_id": actual_boot,
        "client_timeout_seconds": CONNECT_SECONDS, "stderr": exited.stderr.decode(errors="replace"),
    }
    runtime.atomic_json(root / "result.json", result)
    require(result["status"] == "PASS", f"MySQL listener refusal was not established: {classification}")


def cleanup(root, args, context, deadline):
    errors = []
    removed_id = None
    try:
        intent = root / "owner.json"
        if intent.is_file():
            owner = runtime.read_json(intent)
            token = owner["token"]
            require(
                re.fullmatch("[a-f0-9]{32}", token)
                and owner["name"] == "nr-trc9-mysql-" + token
                and owner["run_context"] == context
                and owner["image_id"] == args.image
                and owner["image_alias"] == args.image_alias
                and owner["target"] == args.nova,
                "MySQL cleanup inputs differ from the original registered resource",
            )
            if owner["phase"] != "registered":
                cidfile = root / "container-id"
                identity = owner["container_id"]
                if identity is None and cidfile.is_file():
                    # Docker opens the CID file before the daemon replies to create.
                    identity = cidfile.read_text().strip() or None
                require(identity is None or CONTAINER_ID.fullmatch(identity),
                        "invalid original MySQL client container ID")
                info = inspect(root, identity or owner["name"], deadline, required=False)
                if info is not None:
                    verify_container(info, owner)
                    require(identity is None or identity == info["Id"], "MySQL client container ID changed")
                    identity = info["Id"]
                    gone = docker(root, "remove", ["container", "rm", "--force", identity], deadline)
                    require(gone.returncode == 0, "Docker did not remove the exact MySQL client")
                    require(inspect(root, identity, deadline, required=False) is None,
                            "owned MySQL client container remains after removal")
                require(identity is not None, "MySQL client creation outcome is unknown")
                removed_id = identity
    except (Exception, KeyboardInterrupt) as error:
        errors.append(str(error) or type(error).__name__)
    finally:
        report = {"complete": not errors, "errors": errors, "container_absent": removed_id}
        runtime.atomic_json(root / "cleanup.json", report)
    return not errors


def deadlines(context, remaining, cleanup_only):
    now = time.monotonic()
    require(context["schema"] == 1 and type(context["cleanup_grace_seconds"]) is int
            and context["cleanup_grace_seconds"] > 0
            and type(context["deadline_unix_ms"]) is int
            and math.isfinite(remaining) and remaining > 0,
            "invalid inherited MySQL probe deadlines")
    complete = now + context["deadline_unix_ms"] / 1000 - time.time()
    if cleanup_only:
        return None, min(now + remaining, complete)
    return min(now + remaining, complete - context["cleanup_grace_seconds"]), complete


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("mysql-client-refusal", "cleanup"))
    for argument in ("image", "image-alias", "nova", "user"):
        parser.add_argument("--" + argument, required=True)
    parser.add_argument("--remaining", type=float, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    cleanup_only = args.mode == "cleanup"
    require(cleanup_only == (os.environ.get("NOVA_FIXTURE_CLEANUP_MODE") == "true"),
            "wrong inherited phase for MySQL client operation")
    require(IMAGE_ID.fullmatch(args.image), "MySQL client requires an exact local image ID")
    context = json.loads(os.environ["NOVA_FIXTURE_RUN_CONTEXT"])
    work_deadline, complete_deadline = deadlines(context, args.remaining, cleanup_only)
    root = args.output.resolve()
    root.mkdir(exist_ok=cleanup_only)
    runtime.install_signal_handlers()
    if cleanup_only:
        return 0 if cleanup(root, args, context, complete_deadline) else 1

    token = uuid4().hex
    owner = {"phase": "registered", "token": token, "name": "nr-trc9-mysql-" + token,
             "run_context": context, "target": args.nova,
             "image_id": args.image, "image_alias": args.image_alias, "container_id": None}
    runtime.atomic_json(root / "owner.json", owner)
    primary = None
    try:
        launch(root, args, owner, work_deadline)
    except (Exception, KeyboardInterrupt) as error:
        primary = str(error) or type(error).__name__
        print(primary, file=sys.stderr)
        runtime.atomic_json(root / "primary-failure.json", {"error": primary})
    clean = cleanup(root, args, context, complete_deadline)
    return 0 if primary is None and clean else 1


if __name__ == "__main__":
    sys.exit(main())
