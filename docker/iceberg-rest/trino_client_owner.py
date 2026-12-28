#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Own the original released client container and its local Docker process."""
import os
from pathlib import Path
import re
import signal
import subprocess
import time
import urllib.parse

import trino_fixture as runtime

# Docker maps host-gateway to the machine that runs NovaRocks on native Linux
# and Docker Desktop alike. A container on the host network only shares the
# loopback interface of that machine on native Linux.
SERVER_HOST = "novarocks.test"
SERVER_NETWORK = ("--add-host", SERVER_HOST + ":host-gateway")


def container_endpoint(endpoint):
    """Address the host's NovaRocks listener from a client container."""
    parsed = urllib.parse.urlsplit(endpoint)
    return urllib.parse.urlunsplit(parsed._replace(netloc=f"{SERVER_HOST}:{parsed.port}"))


def _wait_for_container_id(cidfile, child, budget):
    while True:
        # Docker opens the file before its create request returns a container ID.
        try:
            identity = cidfile.read_text().strip()
        except FileNotFoundError:
            identity = ""
        if identity:
            if not re.fullmatch("[0-9a-f]{64}", identity):
                raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "invalid client container ID")
            return identity
        if child.poll() is not None:
            raise runtime.RuntimeFailure("ContainerCreationUnknown", "Docker exited without returning an exact child identity")
        budget.check()
        time.sleep(0.025)


def run(env_file, image, directory, command, *, mounts=(), interact=None, remaining=90):
    """Own one exact child through actual exit."""
    env_file = Path(env_file).resolve(strict=True)
    budget = runtime.CommandDeadline(remaining, cleanup_seconds=min(5, remaining / 5))
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    cidfile = directory / "container-id"
    intent = {"schema": 1, "image_id": image, "server_host": SERVER_HOST, "cidfile": str(cidfile), "container_id": None,
              "state": "registered", "env_file": str(env_file)}
    runtime.atomic_json(directory / "owner.json", intent)
    argv = ["docker", "run", "--rm", "--pull", "never", *SERVER_NETWORK, "--user", str(os.getuid()) + ":" + str(os.getgid()), "--cidfile", str(cidfile)]
    for source, target in mounts:
        argv += ["--mount", "type=bind,src=" + str(Path(source).resolve(strict=True)) + ",dst=" + target + ",readonly"]
    argv += ["--entrypoint", command[0], image, *command[1:]]
    runtime.atomic_json(directory / "command.json", {"argv": argv})
    child = None
    errors = []
    code = None
    backend = runtime.Docker(timeout=min(90, budget.remaining_seconds()))
    backend.operation_deadline = budget.deadline
    try:
        with (directory / "stdout").open("xb") as stdout, (directory / "stderr").open("xb") as stderr:
            child = subprocess.Popen(argv, stdout=stdout, stderr=stderr, env=runtime.controlled_environment(), start_new_session=True)
            identity = _wait_for_container_id(cidfile, child, budget)
            intent.update(container_id=identity, state="created")
            runtime.atomic_json(directory / "owner.json", intent)
            if interact is None:
                code = child.wait(timeout=budget.remaining_seconds(work=True))
            else:
                backend.operation_deadline = budget.deadline - budget.cleanup_grace_seconds
                while True:
                    budget.check()
                    info = backend.inspect("container", identity, absent_ok=True)
                    if info is not None:
                        if info.get("Id") != identity or info.get("Image") != image:
                            raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "interactive CLI container changed identity")
                        if info.get("State", {}).get("Running"):
                            break
                    if child.poll() is not None:
                        raise runtime.RuntimeFailure("ClientExitedEarly", "original interactive container exited before its terminal started")
                    time.sleep(0.025)
                interact(identity, directory, budget)
    finally:
        backend.operation_deadline = budget.deadline
        identity = intent.get("container_id")
        if identity is None and cidfile.is_file():
            candidate = cidfile.read_text().strip()
            if re.fullmatch("[0-9a-f]{64}", candidate):
                identity = candidate
                intent["container_id"] = candidate
        if identity:
            try:
                info = backend.inspect("container", identity, absent_ok=True)
                if info:
                    if info.get("Id") != identity or info.get("Image") != image:
                        raise runtime.RuntimeFailure("RuntimeIdentityMismatch", "client cleanup lost exact container identity")
                    backend.command(["container", "rm", "--force", identity])
                    if backend.inspect("container", identity, absent_ok=True):
                        raise runtime.RuntimeFailure("ResourcesStillPresent", "official client remains after cleanup")
            except BaseException as error:
                errors.append(str(error))
        else:
            errors.append("container creation outcome is unknown")
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                child.wait(timeout=min(2, budget.remaining_seconds()))
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                # Retain actual child exit even after the operation times out.
                child.wait()
        intent.update(state="cleanup_failed" if errors else "released", errors=errors,
                      child_waited=child is not None and child.poll() is not None, exit=code,
                      native_exit=child.returncode if child is not None else None)
        runtime.atomic_json(directory / "owner.json", intent)
        if errors:
            raise runtime.RuntimeFailure("ResourcesStillPresent", "; ".join(errors))
    return subprocess.CompletedProcess(argv, code, (directory / "stdout").read_bytes(), (directory / "stderr").read_bytes())


def cli(env_file, image, directory, arguments, *, remaining=90):
    arguments = list(arguments)
    mounts = []
    if "--probe-sql-file" in arguments:
        index = arguments.index("--probe-sql-file")
        mounts.append((arguments[index + 1], "/probe/session.sql"))
        del arguments[index:index + 2]
    return run(env_file, image, directory, ["/usr/bin/trino", *arguments], mounts=mounts, remaining=remaining)


def interactive_cli(env_file, image, directory, arguments, handoff, source, query, *, remaining=90):
    from trino_cli_terminal import exercise

    def interact(identity, evidence, budget):
        exercise(identity, evidence / "terminal", budget, arguments, handoff, source, query)

    run(env_file, image, directory, ["sleep", "infinity"], interact=interact, remaining=remaining)


def jdbc(env_file, image, directory, source, driver, arguments, *, remaining=90):
    # Java source-file mode uses the declared host driver through a read-only mount.
    command = ["java", "--class-path", "/probe/trino-jdbc.jar", "/probe/JdbcProbe.java", *arguments]
    return run(env_file, image, directory, command, mounts=[(source, "/probe/JdbcProbe.java"), (driver, "/probe/trino-jdbc.jar")], remaining=remaining)
