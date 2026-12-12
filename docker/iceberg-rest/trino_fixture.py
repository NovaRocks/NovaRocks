# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Ordinary configuration and local process ownership for Trino clients."""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import tempfile
import time


class RuntimeFailure(RuntimeError):
    def __init__(self, code, detail):
        self.code = code
        super().__init__(f"{code}: {detail}")


class CommandDeadline:
    monotonic = staticmethod(time.monotonic)

    def __init__(self, seconds, *, cleanup_seconds=0):
        if not math.isfinite(seconds) or seconds <= cleanup_seconds or cleanup_seconds < 0:
            raise RuntimeFailure("InvalidConfiguration", "Trino operation needs a positive time limit")
        self.deadline = self.monotonic() + seconds
        self.cleanup_grace_seconds = cleanup_seconds

    def remaining_seconds(self, *, work=False):
        end = self.deadline - (self.cleanup_grace_seconds if work else 0)
        return max(0.0, end - self.monotonic())

    def check(self, *, work=True):
        if self.remaining_seconds(work=work) <= 0:
            raise RuntimeFailure("TrinoOperationTimeout", "Trino operation exceeded its time limit")


def env_values(path):
    """Read literal exports from a generated env.sh without executing it."""
    try:
        tokens = shlex.shlex(Path(path).read_text(), posix=True, punctuation_chars=False)
        tokens.whitespace_split = True
        result = {}
        for operation in tokens:
            if operation == "unset":
                result.pop(next(tokens), None)
                continue
            if operation != "export":
                raise ValueError("expected an export or unset")
            key, separator, value = next(tokens).partition("=")
            if not separator or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key):
                raise ValueError("expected an environment assignment")
            result[key] = value
        return result
    except (OSError, ValueError, StopIteration) as error:
        raise RuntimeFailure("InvalidConfiguration", f"cannot read fixture environment {path}") from error


def required(values, key):
    if not values.get(key):
        raise RuntimeFailure("FixturePrerequisiteMissing", f"fixture environment requires {key}")
    return values[key]


def controlled_environment():
    return {key: os.environ[key] for key in (
        "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "SSL_CERT_FILE", "DOCKER_CONTEXT",
        "DOCKER_HOST", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "DOCKER_CONFIG",
        "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
    ) if key in os.environ}


def install_signal_handlers():
    def cancel(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, cancel)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def atomic_json(path, value):
    atomic_bytes(path, json.dumps(value, sort_keys=True).encode() + b"\n")


def atomic_bytes(path, contents):
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(contents)
            output.flush()
            os.fsync(output.fileno())
        temporary.replace(path)
        descriptor = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        temporary.unlink(missing_ok=True)


def read_json(path):
    try:
        value = json.loads(path.read_text())
        if not isinstance(value, dict):
            raise ValueError("expected a JSON object")
        return value
    except (OSError, ValueError) as error:
        raise RuntimeFailure("RuntimeStateUnreadable", str(path)) from error


def safe_component(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", value):
        raise RuntimeFailure("InvalidConfiguration", "invalid Trino container name")
    return value


def communicate(argv, *, timeout, data=None, environment=None, capture=False):
    child = subprocess.Popen(argv, stdin=subprocess.PIPE if data is not None else None,
                             stdout=subprocess.PIPE if capture else None, stderr=subprocess.PIPE if capture else None,
                             env=environment, start_new_session=True)
    try:
        stdout, stderr = child.communicate(data, timeout=timeout)
    except BaseException:
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            child.communicate(timeout=2)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.communicate()
        raise
    return subprocess.CompletedProcess(argv, child.returncode, stdout, stderr)


class Docker:
    def __init__(self, timeout=90):
        self.timeout = timeout
        self.operation_deadline = None

    def command(self, args, *, absent_ok=False):
        timeout = self.timeout
        if self.operation_deadline is not None:
            timeout = min(timeout, self.operation_deadline - time.monotonic())
        if timeout <= 0:
            raise RuntimeFailure("TrinoOperationTimeout", "Docker operation exceeded its time limit")
        try:
            result = communicate(["docker", *args], timeout=timeout, capture=True,
                                 environment=controlled_environment())
        except OSError as error:
            raise RuntimeFailure("DockerUnavailable", "cannot start Docker CLI") from error
        except subprocess.TimeoutExpired as error:
            raise RuntimeFailure("DockerOperationTimeout", args[0]) from error
        if result.returncode:
            stderr = result.stderr.decode(errors="replace")
            if absent_ok and re.search(r"no such (object|container|image)\b", stderr, re.IGNORECASE):
                return ""
            raise RuntimeFailure("DockerOperationFailed", f"{args[0]} exited {result.returncode}: {stderr.strip()}")
        return result.stdout.decode().strip()

    def inspect(self, kind, identity, *, absent_ok=False):
        value = self.command([kind, "inspect", identity, "--format", "{{json .}}"], absent_ok=absent_ok)
        if not value:
            return None
        try:
            result = json.loads(value)
            if not isinstance(result, dict):
                raise ValueError("expected an inspect object")
            return result
        except ValueError as error:
            raise RuntimeFailure("RuntimeIdentityMismatch", "invalid Docker inspect result") from error
