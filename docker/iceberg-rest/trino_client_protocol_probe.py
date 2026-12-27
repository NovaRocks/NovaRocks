#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file for additional
# information. Licensed under the Apache License, Version 2.0.
"""Explicit TRC-1 released-client oracle; never pulls images or changes assertions.

The System scenario owns registration and the original deadline. This
helper retains raw pages, exact subprocess exits and catalog-first cleanup.
G1 compares same-signature values; a declared future owner never permits a
same-signature value mismatch. Numeric JSON tokens retain their lexical form.
"""
import argparse
import base64
import binascii
import csv
from datetime import date
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import http.client
from io import StringIO
import json
import os
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from threading import Event
import time
import urllib.parse
from uuid import UUID, uuid4

import trino_fixture as runtime
import trino_run
import trino_view_roundtrip

# Temporal logical-type differences are owned by TRC-6c.
DIFFERENCE_OWNERS = {
    "ts_ntz": "TRC-6c", "ts_zoned": "TRC-6c", "time_value": "TRC-6c",
    "time_array": "TRC-6c", "time_map": "TRC-6c",
    "ts_ntz_array": "TRC-6c", "ts_zoned_array": "TRC-6c",
    "nano_ntz": "TRC-6c", "nano_zoned": "TRC-6c",
}
NESTED_VARIANT_OWNER = "IRU-9"
NESTED_VARIANT_PATHS = {
    "variant_array": "variant_array.element",
    "variant_map": "variant_map.value",
    "variant_row": "variant_row.v",
}
REGISTERED_OWNERS = DIFFERENCE_OWNERS | dict.fromkeys(NESTED_VARIANT_PATHS, NESTED_VARIANT_OWNER)
BASE_COLUMNS = ["bool_value", "int_value", "long_value", "real_value", "double_value",
                "decimal_value", "text_value", "binary_value", "date_value", "ts_ntz",
                "ts_zoned", "array_value", "map_value", "row_value", "binary_map",
                "ts_ntz_array", "ts_zoned_array"]
TIME_COLUMNS = ["time_value", "time_array", "time_map"]
VARIANT_COLUMNS = ["variant_value", "variant_array", "variant_map", "variant_row"]
JAVA_VARIANT_TABLES = {mode: "java_variant_" + mode for mode in ("unshredded", "shredded")}
PROBE_PURPOSES = {
    "encoding-conformance": "g1", "official-cli": "cli", "jdbc-probe": "jdbc",
    "iceberg-view-roundtrip": "view",
}


def namespace_for(purpose, token):
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ProbeFailure("invalid probe identity")
    return f"nr_trc_{purpose}_{token}"


def scope_for(values, namespace):
    warehouse = trino_view_roundtrip.canonical_s3(runtime.required(values, "NOVAROCKS_ICEBERG_REST_WAREHOUSE"))
    return f"{warehouse}/{namespace}"


def fixture_identity(env_file, values):
    return {"env_file": str(env_file), **{key: runtime.required(values, key) for key in (
        "NOVA_ENV_COMPOSE_NETWORK", "NOVAROCKS_ICEBERG_REST_URI",
        "NOVAROCKS_ICEBERG_REST_WAREHOUSE", "NOVA_ENV_REST_SERVER_WAREHOUSE_URI",
    )}}


class ProbeBlocked(Exception):
    pass


class ProbeFailure(Exception):
    pass


class ProbeMismatch(ProbeFailure):
    """A completed comparison differed from its expected result."""


class ClientExecutionFailure(ProbeFailure):
    pass


def cli_session_observations(stdout):
    rows = list(csv.reader(stdout.decode("utf-8").splitlines()))
    property_rows = [row for row in rows if row and row[0] == "max_recursion_depth"]
    if any(len(row) != 5 or row[3] != "integer" for row in property_rows):
        raise ProbeMismatch("official CLI did not return five SHOW SESSION fields for recursive depth")
    depth_values = [row[1:3] for row in property_rows]
    if depth_values != [["3", "3"], ["2", "3"], ["3", "3"]]:
        raise ProbeMismatch(f"official CLI did not replay SET and RESET: observed {depth_values!r}")
    use_rows = [row[1:] for row in rows if row and row[0] == "use_schema"]
    if use_rows != [["0"]]:
        raise ProbeMismatch(f"official CLI did not use the fixture schema: observed {use_rows!r}")
    recursion_rows = [row[1:] for row in rows if row and row[0] == "depth_rows"]
    if recursion_rows != [["1"], ["2"], ["3"], ["4"]]:
        raise ProbeMismatch(f"official CLI recursion did not converge at depth three: observed {recursion_rows!r}")
    return {
        "depth_value_and_default": depth_values,
        "recursive_rows_after_reset": [int(row[0]) for row in recursion_rows],
        "first_id_from_used_schema": int(use_rows[0][0]),
    }

def cli_execution_observations(result):
    """Match the official CLI summary to its own logged final HTTP response."""
    terminal_pages = []
    for line in result.stderr.splitlines():
        if not line.startswith(b"{"):
            continue
        try:
            page = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(page, dict) and page.get("stats", {}).get("state") == "FINISHED" \
                and page.get("nextUri") is None:
            terminal_pages.append((line, page))
    if len(terminal_pages) != 1:
        raise ProbeFailure("official CLI did not log exactly one successful terminal page")
    raw_page, page = terminal_pages[0]
    stats = page["stats"]
    query_id = page.get("id")
    if not isinstance(query_id, str) or not query_id:
        raise ProbeFailure("official CLI terminal page has no query id")
    clean = re.sub(rb"\x1b\[[0-?]*[ -/]*[@-~]", b"", result.stderr)
    summaries = re.findall(rb"^Query (\S+), FINISHED, ([\d,]+) nodes?\s*$", clean, re.MULTILINE)
    splits = re.findall(
        rb"^Splits: ([\d,]+) total, ([\d,]+) done \([\d.,]+%\)\s*$",
        clean, re.MULTILINE,
    )
    if len(summaries) != 1 or len(splits) != 1 or summaries[0][0].decode() != query_id:
        raise ProbeFailure(f"official CLI final progress summary is missing for query {query_id}")
    nodes, total, done = [int(value.replace(b",", b""))
                          for value in (summaries[0][1], *splits[0])]
    if nodes != 3 or total == 0 or done != total:
        raise ProbeMismatch(f"official CLI reported unexpected completed scan: {nodes=}, {total=}, {done=}")
    if (nodes, total, done) != tuple(stats.get(key) for key in (
            "nodes", "totalSplits", "completedSplits")):
        raise ProbeMismatch("official CLI summary differs from the same query's terminal page")
    physical = stats.get("physicalInputBytes")
    exchange = stats.get("internalNetworkInputBytes")
    if not isinstance(physical, int) or physical <= 0 or not isinstance(exchange, int) or exchange <= 0 \
            or stats.get("processedBytes") != physical + exchange \
            or stats.get("processedRows") != 96 or not isinstance(stats.get("rootStage"), dict):
        raise ProbeMismatch(f"terminal page omitted or miscounted scan and exchange facts for {query_id}")
    if result.stdout.strip() != b"4560":
        raise ProbeMismatch("the independent scan fixture did not return the sum of 0 through 95")
    return raw_page, {"query_id": query_id, "nodes": nodes, "total_splits": total, "done_splits": done}


class JsonNumber(Decimal):
    def __new__(cls, text):
        value = super().__new__(cls, text)
        value.lexical = text
        return value


def parse_page(raw):
    return json.loads(raw, parse_int=JsonNumber, parse_float=JsonNumber,
                      parse_constant=lambda value: (_ for _ in ()).throw(ProbeFailure("non-JSON numeric token: " + value)))


def parq_integer(data, at, width, *, signed=False):
    field = data[at:at + width]
    if len(field) != width:
        raise ProbeFailure("truncated Parquet Variant field")
    return int.from_bytes(field, "little", signed=signed)


def variant_dictionary(data):
    header = parq_integer(data, 0, 1)
    if header & 15 != 1:
        raise ProbeFailure("unexpected Parquet Variant metadata version")
    width = (header >> 6) + 1
    count = parq_integer(data, 1, width)
    payload = 1 + (count + 2) * width
    if payload > len(data):
        raise ProbeFailure("truncated Parquet Variant dictionary")
    offsets = [parq_integer(data, 1 + (entry + 1) * width, width) for entry in range(count + 1)]
    if offsets[0] != 0 or payload + offsets[-1] != len(data) or offsets != sorted(offsets):
        raise ProbeFailure("invalid Parquet Variant dictionary extents")
    return [
        data[payload + start:payload + end].decode("utf-8")
        for start, end in zip(offsets, offsets[1:])
    ]


def variant_value(data, keys):
    header = parq_integer(data, 0, 1)
    basic, tag = header & 3, header >> 2
    if basic == 1:
        if len(data) != tag + 1:
            raise ProbeFailure("invalid Parquet Variant short string extent")
        return ["string", data[1:].decode("utf-8")]
    if basic in (2, 3):
        return variant_collection(data, keys, tag, basic == 2)
    if tag in (15, 16):
        if len(data) != 5 + parq_integer(data, 1, 4):
            raise ProbeFailure("invalid Parquet Variant variable-width extent")
        value = data[5:]
        if tag == 15:
            return ["binary", value.hex()]
        return ["string", value.decode("utf-8")]
    if tag in (8, 9, 10):
        width = {8: 4, 9: 8, 10: 16}[tag]
        if len(data) != width + 2:
            raise ProbeFailure("invalid Parquet Variant decimal extent")
        return [f"decimal{width}", [parq_integer(data, 2, width, signed=True), data[1]]]
    if tag == 20 and len(data) == 17:
        return ["uuid", str(UUID(bytes=data[1:]))]
    if tag in (0, 1, 2) and len(data) == 1:
        return {0: ["null"], 1: ["boolean", True], 2: ["boolean", False]}[tag]
    if tag in (7, 14):
        kind, format_code = ("double", "<d") if tag == 7 else ("float", "<f")
        return [kind, struct.unpack(format_code, data[1:])[0]]
    fields = {
        3: ("int8", 1), 4: ("int16", 2), 5: ("int32", 4), 6: ("int64", 8),
        11: ("date", 4), 12: ("timestamp_utc_micros", 8), 13: ("timestamp_local_micros", 8),
        17: ("time_micros", 8), 18: ("timestamp_utc_nanos", 8), 19: ("timestamp_local_nanos", 8),
    }
    field = fields.get(tag)
    if field is None or len(data) != field[1] + 1:
        raise ProbeFailure(f"unknown or malformed Parquet Variant primitive {tag}")
    return [field[0], parq_integer(data, 1, field[1], signed=True)]


def variant_collection(data, keys, tag, object_):
    offset_width = (tag & 3) + 1
    count_width = 4 if tag & (16 if object_ else 4) else 1
    count = parq_integer(data, 1, count_width)
    id_width = (((tag >> 2) & 3) + 1) if object_ else 0
    ids = 1 + count_width
    offsets = ids + id_width * count
    payload = offsets + offset_width * (count + 1)
    if payload > len(data):
        raise ProbeFailure("truncated Parquet Variant collection directory")
    starts = [parq_integer(data, offsets + i * offset_width, offset_width) for i in range(count)]
    end = parq_integer(data, offsets + count * offset_width, offset_width)
    if payload + end != len(data):
        raise ProbeFailure("invalid Parquet Variant collection extent")
    physical = sorted(starts) if object_ else starts
    if (physical + [end])[0] != 0 or any(a >= b for a, b in zip(physical, physical[1:] + [end])):
        raise ProbeFailure("invalid Parquet Variant child offsets")
    # The physical extent is separate from the directory's lexical order.
    ends = dict(zip(physical, physical[1:] + [end]))
    values = [variant_value(data[payload + start:payload + ends[start]], keys) for start in starts]
    if not object_:
        return ["array", values]
    names = [keys[parq_integer(data, ids + i * id_width, id_width)] for i in range(count)]
    if names != sorted(set(names), key=lambda name: name.encode("utf-8")):
        raise ProbeFailure("invalid Parquet Variant object names")
    return ["object", dict(zip(names, values))]


def decode_variant(value):
    if value is None:
        return None
    if not isinstance(value, dict) or value.keys() != {"metadata", "value"}:
        raise ProbeFailure("missing independent metadata and value in Variant binary cell")
    try:
        metadata = base64.b64decode(value["metadata"], validate=True)
        data = base64.b64decode(value["value"], validate=True)
        return variant_value(data, variant_dictionary(metadata))
    except (IndexError, TypeError, UnicodeError, binascii.Error, struct.error, ValueError) as error:
        raise ProbeFailure("malformed Parquet Variant binary cell") from error


def java_variant_inputs(mode):
    if mode == "shredded":
        return [["int32", 42], ["null"], None], [42, None, None]
    # Independent observations of the fixture's declared Iceberg Java inputs.
    # Binary leaves retain the width from the Java primitive or Decimal value.
    day = (date(2024, 1, 2) - date(1970, 1, 1)).days
    elapsed = (day * 24 + 3) * 3600 + 4 * 60 + 5
    micros, nanos = elapsed * 10**6 + 123456, elapsed * 10**9 + 123456789
    object_ = {"a": 42, "nested": {"a": 7}, "text": "hello"}
    array = [1, None, "x"]
    return [
        None, ["null"], ["object", {
            "a": ["int32", 42], "nested": ["object", {"a": ["int32", 7]}], "text": ["string", "hello"],
        }], ["array", [["int32", 1], ["null"], ["string", "x"]]],
        ["boolean", True], ["boolean", False], ["int8", 12], ["int16", 1234],
        ["int32", 123456], ["int64", 9876543210], ["float", 1.25], ["double", 2.5],
        ["decimal4", [1234, 2]], ["decimal8", [12345678912, 2]], ["decimal16", [1234567890123456789012, 2]],
        ["date", day], ["timestamp_utc_micros", micros], ["timestamp_local_micros", micros],
        ["binary", "00ff"], ["string", "a" * 70], ["time_micros", (3 * 3600 + 4 * 60 + 5) * 10**6 + 123456],
        ["timestamp_utc_nanos", nanos], ["timestamp_local_nanos", nanos],
        ["uuid", "f24f9b64-81fa-49d1-b74e-8c09a6e31c56"],
    ], [
        None, None, object_, array, True, False, 12, 1234, 123456, 9876543210,
        Decimal("1.25"), Decimal("2.5"), Decimal("12.34"), Decimal("123456789.12"), Decimal("12345678901234567890.12"),
        "2024-01-02", "2024-01-02 03:04:05.123456 UTC", "2024-01-02 03:04:05.123456",
        "AP8=", "a" * 70, "03:04:05.123456", "2024-01-02 03:04:05.123456789 UTC", "2024-01-02 03:04:05.123456789",
        "f24f9b64-81fa-49d1-b74e-8c09a6e31c56",
    ]


def expected_json(value):
    """Give the oracle's literal numbers the same domain as parsed wire tokens."""
    if isinstance(value, (int, Decimal)) and not isinstance(value, bool):
        return JsonNumber(str(value))
    if isinstance(value, dict):
        return {key: expected_json(child) for key, child in value.items()}
    if isinstance(value, list):
        return [expected_json(child) for child in value]
    return value


def decode_negotiated_variants(value, signature):
    if value is None:
        return None
    name = signature["rawType"]
    if name == "variant":
        return decode_variant(value)
    if name == "array":
        child = signature["arguments"][0]["value"]
        return [decode_negotiated_variants(item, child) for item in value]
    if name == "row":
        children = [arg["value"]["typeSignature"] for arg in signature["arguments"]]
        if len(value) != len(children):
            raise ProbeFailure("Variant ROW value does not match its signature")
        return [decode_negotiated_variants(item, child) for item, child in zip(value, children)]
    raise ProbeFailure(f"unexpected type in Variant binary probe: {name}")


def compare_value(left, right, signature, path="value"):
    """Independent released-engine value comparison with recursive float checks."""
    if left is None or right is None:
        if left is not right:
            raise ProbeMismatch(path + ": NULL differs")
        return
    raw_type = signature["rawType"]
    if raw_type in ("real", "double"):
        for value in (left, right):
            if isinstance(value, JsonNumber):
                if not any(c in value.lexical for c in ".eE"):
                    raise ProbeMismatch(path + ": floating JSON value used an integer token")
            elif value not in ("NaN", "Infinity", "-Infinity"):
                raise ProbeMismatch(path + ": invalid floating protocol value")
    if raw_type == "array":
        if not isinstance(left, list) or not isinstance(right, list) or len(left) != len(right):
            raise ProbeMismatch(path + ": array shape differs")
        child = signature["arguments"][0]["value"]
        for index, (a, b) in enumerate(zip(left, right)):
            compare_value(a, b, child, path + "[" + str(index) + "]")
        return
    if raw_type == "row":
        arguments = signature["arguments"]
        if not isinstance(left, list) or not isinstance(right, list) or len(left) != len(right) or len(left) != len(arguments):
            raise ProbeMismatch(path + ": row shape differs")
        for index, (a, b, argument) in enumerate(zip(left, right, arguments)):
            compare_value(a, b, argument["value"]["typeSignature"], path + "." + str(index))
        return
    if raw_type == "map":
        if not isinstance(left, dict) or not isinstance(right, dict) or left.keys() != right.keys():
            raise ProbeMismatch(path + ": map keys differ")
        child = signature["arguments"][1]["value"]
        for key in left:
            compare_value(left[key], right[key], child, path + "[" + repr(key) + "]")
        return
    if isinstance(left, JsonNumber) or isinstance(right, JsonNumber):
        if not isinstance(left, JsonNumber) or not isinstance(right, JsonNumber) or left != right:
            raise ProbeMismatch(path + ": numeric value differs")
    elif isinstance(left, list) or isinstance(right, list):
        if not isinstance(left, list) or not isinstance(right, list) or len(left) != len(right):
            raise ProbeMismatch(path + ": generic array differs")
        for index, (a, b) in enumerate(zip(left, right)):
            compare_value(a, b, {"rawType": "variant"}, path + "/" + str(index))
    elif isinstance(left, dict) or isinstance(right, dict):
        if not isinstance(left, dict) or not isinstance(right, dict) or left.keys() != right.keys():
            raise ProbeMismatch(path + ": generic object differs")
        for key in left:
            compare_value(left[key], right[key], {"rawType": "variant"}, path + "/" + key)
    elif type(left) is not type(right) or left != right:
        raise ProbeMismatch(path + ": value differs")


def compare_column(name, reference, candidate):
    ref_error, candidate_error = reference.get("error"), candidate.get("error")
    if ref_error:
        raise ProbeFailure("released Trino oracle rejected " + name + ": " + ref_error["errorName"])
    ref_sig = reference["columns"][0]["typeSignature"]
    actual_sig = candidate.get("columns", [{}])[0].get("typeSignature")
    if candidate_error or actual_sig != ref_sig:
        owner = DIFFERENCE_OWNERS.get(name)
        variant_path = NESTED_VARIANT_PATHS.get(name)
        if (variant_path and candidate_error
                and candidate_error.get("errorName") == "GENERIC_INTERNAL_ERROR"
                and candidate_error.get("message", "").endswith(
                    "could not be negotiated: Unsupported: reading Iceberg Variant nested inside STRUCT, LIST or MAP "
                    f"is not supported: column {variant_path}")):
            owner = NESTED_VARIANT_OWNER
        if owner is None:
            raise ProbeMismatch("unregistered G1b difference for " + name)
        return {"column": name, "owner": owner, "trino_signature": ref_sig,
                "novarocks_signature": actual_sig, "novarocks_error": candidate_error}
    if len(reference["data"]) != len(candidate["data"]):
        raise ProbeMismatch(name + ": row count differs")
    for index, (a, b) in enumerate(zip(reference["data"], candidate["data"])):
        if len(a) != 1 or len(b) != 1:
            raise ProbeMismatch(name + ": independent column probe returned wrong width")
        compare_value(a[0], b[0], ref_sig, name + "/" + str(index))
    return None


def page_evidence(data):
    # Preserve original numeric spelling and page ordering for the comparison.
    return re.sub(rb'("(?:nextUri|partialCancelUri)"\s*:\s*)"(?:[^"\\]|\\.)*"', rb'\1"[redacted]"', data)


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    runtime.atomic_bytes(path, (json.dumps(value, indent=2, sort_keys=True, default=lambda value: int(value) if isinstance(value, Decimal) and value == value.to_integral_value() else str(value)) + "\n").encode())


class Probe:
    def __init__(self, args):
        self.args = args
        self.root = Path(args.output).resolve()
        self.root.mkdir(parents=True, exist_ok=False)
        self.repository = Path(__file__).resolve().parents[2]
        self.env_file = Path(args.env_file).resolve(strict=True)
        self.values = runtime.env_values(self.env_file)
        self.budget = runtime.CommandDeadline(args.remaining, cleanup_seconds=min(15, args.remaining / 5))
        self.nova_catalog = args.nova_catalog
        self.purpose = PROBE_PURPOSES[args.mode]
        self.token = uuid4().hex
        self.namespace = namespace_for(self.purpose, self.token)
        self.scope = scope_for(self.values, self.namespace)
        self.containers = []
        self.namespace_intent = False
        self.image = args.trino_image
        if shutil.which("docker") and not re.fullmatch(r"sha256:[0-9a-f]{64}", self.image):
            backend = runtime.Docker(timeout=min(90, self.timeout()))
            info = backend.inspect("image", self.image, absent_ok=True)
            if info:
                identity = info.get("Id")
                if not isinstance(identity, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", identity):
                    raise ProbeFailure("reference image has no exact Docker image ID")
                self.image = identity
        self.oracle = None
        self.sequence = 0
        self.ledger()

    def ledger(self):
        write_json(self.root / "resource-intents.json", {
            "schema": 1, "namespace": self.namespace, "purpose": self.purpose, "scope": self.scope,
            "namespace_intent": self.namespace_intent, "nova_catalog": self.nova_catalog,
            "containers": self.containers, "image_id": self.image, "token": self.token,
            "fixture": fixture_identity(self.env_file, self.values),
        })

    def timeout(self, cleanup=False):
        return max(0.001, self.budget.remaining_seconds(work=not cleanup))

    def command(self, argv, label, *, data=None, check=True, cleanup=False):
        self.sequence += 1
        directory = self.root / (f"command-{self.sequence:04d}-" + label)
        directory.mkdir()
        recorded = [str(v) for v in argv]
        if label == "oracle-http" and "/v1/statement/" in recorded[-1]:
            recorded[-1] = "[redacted continuation]"
        write_json(directory / "command.json", {"argv": recorded})
        environment = runtime.controlled_environment()
        environment.update({"NOVA_ENV_REST_ENV_FILE": str(self.env_file),
                            "NOVAROCKS_WORKSPACE_ROOT": str(self.repository)})
        result = runtime.communicate([str(v) for v in argv], timeout=self.timeout(cleanup),
                                     data=data, capture=True, environment=environment)
        output = result.stdout or b""
        runtime.atomic_bytes(directory / "stdout", page_evidence(output) if label == "oracle-http" else output)
        runtime.atomic_bytes(directory / "stderr", result.stderr or b"")
        write_json(directory / "exit.json", {"returncode": result.returncode, "child_waited": True})
        if check and result.returncode:
            raise ProbeFailure(f"{label} exited {result.returncode}; see {directory}")
        return result

    def preflight(self):
        if shutil.which("docker") is None:
            raise ProbeBlocked("Docker client is unavailable; no image pull attempted")
        if self.args.mode in ("encoding-conformance", "iceberg-view-roundtrip"):
            # These modes use host NovaRocks HTTP and exec inside the oracle.
            try:
                status, _, body = self.request("nova", "GET", self.args.nova + "/v1/info", {})
            except (OSError, http.client.HTTPException) as error:
                raise ProbeBlocked("host cannot reach the NovaRocks HTTP endpoint") from error
            if status != 200 or not isinstance(json.loads(body), dict):
                raise ProbeFailure("NovaRocks /v1/info did not return server information")
            write_json(self.root / "preflight.json", {
                "status": "PASS", "reference": {"trino_image": {"image_id": self.image}},
                "nova_http_verified_against": self.args.nova,
            })
            return
        if platform.system() != "Linux":
            raise ProbeBlocked("official client host-network execution requires a Linux Docker host")
        # Verify the actual host-network operation; image identity was resolved by the run entry.
        result = self.run_image(["curl", "--silent", "--show-error", "--fail", "--max-time", "5",
            "-H", "Host: localhost", self.args.nova + "/v1/info"], "host-network-prerequisite", check=False)
        if result.returncode in (7, 28):
            raise ProbeBlocked("host network cannot reach the original FE loopback listener; see retained command output")
        if result.returncode:
            raise ProbeFailure("host-network operation failed; see retained command output")
        self.ledger()
        write_json(self.root / "preflight.json", {"status": "PASS", "reference": {"trino_image": {"image_id": self.image}},
                    "host_network_verified_against": self.args.nova})

    def run_image(self, command, label, check=True):
        directory = self.root / (label + "-container")
        directory.mkdir()
        cidfile = directory / "container-id"
        record = {"name": label, "id": None, "cidfile": str(cidfile), "state": "intent", "role": label}
        self.containers.append(record)
        self.ledger()
        try:
            return self.command(["docker", "run", "--rm", "--pull", "never", "--network", "host", "--cidfile", cidfile,
                "--entrypoint", command[0], self.image, *command[1:]], label, check=check)
        finally:
            if cidfile.is_file():
                identity = cidfile.read_text().strip()
                if not re.fullmatch("[0-9a-f]{64}", identity):
                    raise ProbeFailure("child wrote an invalid exact Docker container identity")
                record.update(id=identity, state="created")
                self.ledger()

    def spark(self, sql, label, cleanup=False):
        path = self.root / (label + ".sql")
        runtime.atomic_bytes(path, sql.encode())
        return self.command([self.repository / "docker/iceberg-rest/spark-sql.sh", path], label, cleanup=cleanup)

    def shell(self, script, label, cleanup=False):
        path = self.root / (label + ".scala")
        runtime.atomic_bytes(path, script.encode())
        return self.command([self.repository / "docker/iceberg-rest/spark-shell.sh", path], label, cleanup=cleanup)

    def start_oracle(self, config_directory=None):
        name = "nr-trc1-oracle-" + self.namespace
        directory = self.root / "oracle-container"
        directory.mkdir()
        cidfile = directory / "container-id"
        self.containers.append({"name": name, "id": None, "state": "intent", "role": "oracle",
                                "cidfile": str(cidfile)})
        self.ledger()
        config = config_directory
        if config is None:
            config = self.repository / "tests/datasketches-tck/interop/trino/rest-catalog"
        backend = runtime.Docker(timeout=min(90, self.timeout()))
        identity = trino_run.start(self.env_file, self.image, name, config, backend=backend, cidfile=cidfile)
        self.containers[-1].update(id=identity, state="created")
        self.ledger()
        self.oracle = identity
        while True:
            self.budget.check()
            result = self.command(["docker", "exec", identity, "curl", "--silent", "--show-error", "--fail", "http://localhost:8080/v1/info"], "oracle-ready", check=False)
            if result.returncode == 0 and not json.loads(result.stdout).get("starting", True):
                info = json.loads(result.stdout)
                write_json(self.root / "oracle-info.json", {"reference": {"trino_image": {"image_id": self.image}}, "reported": info})
                break
            time.sleep(min(0.5, self.timeout()))

    def request(self, endpoint, method, uri, headers, body=None, *, limit=35, cleanup=False):
        if endpoint == "trino":
            argv = [sys.executable, Path(__file__).with_name("trino_run.py"), "protocol", "--env-file", self.env_file,
                    "--container", self.oracle, "--remaining", str(self.timeout(cleanup)), "--", "--request", method]
            for name, value in headers.items():
                argv += ["--header", name + ": " + value]
            if body is not None:
                argv += ["--data-binary", body]
            result = self.command(argv + [uri], "oracle-http")
            head, data = result.stdout.split(b"\r\n\r\n", 1)
            status = int(head.split(b" ", 2)[1])
            return status, head + b"\r\n\r\n", data
        parsed = urllib.parse.urlsplit(uri)
        if isinstance(body, str):
            body = body.encode("utf-8")
        connection = http.client.HTTPConnection(
            parsed.hostname, parsed.port, timeout=min(limit, self.timeout(cleanup))
        )
        try:
            connection.request(method, urllib.parse.urlunsplit(("", "", parsed.path, parsed.query, "")), body=body, headers=headers)
            response = connection.getresponse()
            head = (f"HTTP/{response.version // 10}.{response.version % 10} {response.status} {response.reason}\r\n" + "".join(f"{k}: {v}\r\n" for k, v in response.getheaders()) + "\r\n").encode()
            return response.status, head, response.read()
        finally:
            connection.close()

    def query(self, endpoint, sql, label, capabilities="PARAMETRIC_DATETIME", extra_headers=None):
        directory = self.root / "pages" / label / endpoint
        directory.mkdir(parents=True, exist_ok=False)
        authority = "localhost:8080" if endpoint == "trino" else urllib.parse.urlsplit(self.args.nova).netloc
        headers = {"X-Trino-User": self.args.user, "X-Trino-Client-Capabilities": capabilities, "Host": authority}
        headers.update(extra_headers or {})
        uri = ("http://localhost:8080" if endpoint == "trino" else self.args.nova) + "/v1/statement"
        method, body, ordinal = "POST", sql, 0
        result = {"data": [], "pages": 0}
        write_json(directory / "request.json", {"sql": sql, "capabilities": capabilities, "headers": headers})
        while True:
            status, head, raw = self.request(endpoint, method, uri, headers, body)
            runtime.atomic_bytes(directory / (f"{ordinal:04d}.headers"), head)
            runtime.atomic_bytes(directory / (f"{ordinal:04d}.json"), page_evidence(raw))
            if status != 200:
                raise ProbeFailure(f"{endpoint} HTTP status {status}; see {directory}")
            page = parse_page(raw)
            result["pages"] += 1
            if "columns" in page:
                if "columns" in result and result["columns"] != page["columns"]:
                    raise ProbeFailure("frozen column metadata changed between pages")
                result["columns"] = page["columns"]
            result["data"].extend(page.get("data", []))
            if "error" in page:
                result["error"] = page["error"]
            if "nextUri" not in page:
                if endpoint == "nova" and "data" in page:
                    raise ProbeFailure("NovaRocks terminal page unexpectedly contains data")
                break
            uri, method, body = page["nextUri"], "GET", None
            ordinal += 1
            self.budget.check()
        return result

    def require_catalog(self):
        attempt = 0
        while True:
            self.budget.check(work=True)
            attempt += 1
            result = self.query(
                "nova", f"USE {self.nova_catalog}.information_schema", f"preconfigured-catalog-{attempt}"
            )
            error = result.get("error")
            if error is None:
                return
            if error.get("errorName") != "SERVER_STARTING_UP":
                raise ProbeFailure(f"preconfigured NovaRocks catalog is unavailable: {error}")
            time.sleep(min(0.25, self.budget.remaining_seconds(work=True)))

    def prepare_tables(self):
        self.namespace_intent = True
        self.ledger()
        ns, scope = self.namespace, self.scope.replace("'", "''")
        sql = f"""SET spark.sql.session.timeZone=UTC;
CREATE NAMESPACE ice_rest.{ns};
CREATE TABLE ice_rest.{ns}.encoding_values (
id INT, bool_value BOOLEAN, int_value INT, long_value BIGINT, real_value FLOAT, double_value DOUBLE,
decimal_value DECIMAL(38,18), text_value STRING, binary_value BINARY, date_value DATE,
ts_ntz TIMESTAMP_NTZ, ts_zoned TIMESTAMP,
array_value ARRAY<DECIMAL(10,4)>, map_value MAP<INT, STRING>,
row_value STRUCT<negative:INT,quoted:STRING,items:ARRAY<DOUBLE>>,
binary_map MAP<BINARY,STRING>, ts_ntz_array ARRAY<TIMESTAMP_NTZ>, ts_zoned_array ARRAY<TIMESTAMP>)
USING iceberg LOCATION '{scope}/encoding_values' TBLPROPERTIES ('format-version'='2');
INSERT INTO ice_rest.{ns}.encoding_values VALUES
(1,true,-7,-9007199254740991,CAST('NaN' AS FLOAT),CAST('Infinity' AS DOUBLE),CAST('-0.125' AS DECIMAL(38,18)),
 'unicode-雪-\\n-quote-"',unhex('0001ff'),DATE '1969-12-31',TIMESTAMP_NTZ '1969-12-31 23:59:59.123456',TIMESTAMP '1969-12-31 23:59:59.123456',
 array(CAST('-0.125' AS DECIMAL(10,4)),CAST(NULL AS DECIMAL(10,4))),map(-3,'negative',2,'two'),
 named_struct('negative',-4,'quoted','value-雪','items',array(CAST('Infinity' AS DOUBLE),CAST('-Infinity' AS DOUBLE))),
 map(unhex('0001ff'),'bytes'),array(TIMESTAMP_NTZ '2024-01-02 03:04:05.000500'),array(TIMESTAMP '2024-01-02 03:04:05.000500')),
(2,false,0,0,CAST('-Infinity' AS FLOAT),CAST('-Infinity' AS DOUBLE),CAST('0.000000000000000001' AS DECIMAL(38,18)),
 '',unhex(''),DATE '2000-02-29',TIMESTAMP_NTZ '2024-01-02 03:04:05',TIMESTAMP '2024-01-02 03:04:05.999999',
 array(),map(),named_struct('negative',0,'quoted','','items',array()),map(),array(),array()),
(3,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
(4,true,1,1,CAST('1.25' AS FLOAT),CAST('-0.0' AS DOUBLE),CAST('1.0' AS DECIMAL(38,18)),
 'finite',unhex('7f80'),DATE '2024-01-01',TIMESTAMP_NTZ '2024-01-02 03:04:05.123000',TIMESTAMP '2024-01-02 03:04:05.123000',
 array(CAST('0.5' AS DECIMAL(10,4))),map(1,'one'),named_struct('negative',1,'quoted','finite','items',array(CAST('NaN' AS DOUBLE))),
 map(unhex('7f80'),'finite'),array(TIMESTAMP_NTZ '2024-01-02 03:04:05.123000'),array(TIMESTAMP '2024-01-02 03:04:05.123000'));
CREATE TABLE ice_rest.{ns}.cli_pages USING iceberg LOCATION '{scope}/cli_pages' TBLPROPERTIES ('format-version'='2') AS
SELECT CAST(id AS INT) id, repeat('x', 32768) payload FROM range(96);
"""
        self.spark(sql, "spark-independent-fixture")
        template = self.repository / "tests/system-test-runner/src/scenarios/trino_interop/supplemental.scala"
        supplemental = self.shell(template.read_text().replace("__NAMESPACE__", ns).replace("__SCOPE__", scope), "spark-independent-time-variant")
        if b"TRC1_INDEPENDENT_TIME_VARIANT_WRITER_OK" not in supplemental.stdout.splitlines():
            raise ProbeFailure("Spark shell did not confirm that it created the independent time and variant tables")
        write_json(self.root / "fixture-coverage.json", {"producer": "Spark3.5 SQL plus Iceberg1.11 GenericRecord API within original Spark JVM",
            "base_columns": BASE_COLUMNS, "time_columns": TIME_COLUMNS, "variant_columns": VARIANT_COLUMNS,
            "timestamp_precision_values": [0, 3, 6], "variant": "conditional on both endpoint reads"})

    def encoding(self):
        self.require_catalog()
        self.prepare_tables()
        for mode, table in JAVA_VARIANT_TABLES.items():
            self.java_variant(mode, table)
        self.start_oracle()
        self.sql_variant_negotiation()
        differences, compared = [], []
        for capability in ("", "PARAMETRIC_DATETIME"):
            mode = "legacy-time" if not capability else "parametric-time"
            for table, names in (("encoding_values", BASE_COLUMNS), ("time_values", TIME_COLUMNS)):
                for name in names:
                    label = mode + "-" + name
                    reference = self.read_encoding_column("trino", table, name, label, capability)
                    candidate = self.read_encoding_column("nova", table, name, label, capability)
                    difference = compare_column(name, reference, candidate)
                    if difference:
                        differences.append(dict(mode=mode, **difference))
                    else:
                        compared.append({"mode": mode, "column": name, "rows": len(reference["data"])})
                    write_json(self.root / "g1a-comparison.json", {"status": "RUNNING", "compared": compared})
                    write_json(self.root / "g1b-differences.json", {"status": "RUNNING", "registered_owners": REGISTERED_OWNERS, "differences": differences})
        # Conditional Variant coverage is discovered by real reads, not by image tag assumptions.
        probes = {endpoint: self.read_encoding_column(endpoint, "variant_values", "variant_value", "variant-support")
                  for endpoint in ("trino", "nova")}
        if any("error" in value for value in probes.values()):
            if any(value.get("error", {}).get("errorName") not in (None, "NOT_SUPPORTED", "UNSUPPORTED_TYPE") for value in probes.values()):
                raise ProbeFailure("Variant support probe failed outside an explicit unsupported capability")
            variant = {"status": "NOT_RUN", "reason": "at least one endpoint rejects the independent Variant table",
                       "endpoint_errors": {name: value.get("error") for name, value in probes.items()}}
        else:
            for capability in ("PARAMETRIC_DATETIME", "PARAMETRIC_DATETIME,VARIANT", "PARAMETRIC_DATETIME,VARIANT,VARIANT_BINARY"):
                for name in VARIANT_COLUMNS:
                    label = capability.replace(",", "-") + "-" + name
                    reference = self.read_encoding_column("trino", "variant_values", name, label, capability)
                    candidate = self.read_encoding_column("nova", "variant_values", name, label, capability)
                    difference = compare_column(name, reference, candidate)
                    if difference:
                        differences.append(dict(mode=capability, **difference))
                    else:
                        compared.append({"mode": capability, "column": name, "rows": len(reference["data"])})
            variant = {"status": "PASS"}
        write_json(self.root / "g1a-comparison.json", {"status": "PASS", "compared": compared, "variant": variant})
        write_json(self.root / "g1b-differences.json", {"status": "PASS", "registered_owners": REGISTERED_OWNERS, "differences": differences})

    def variant_query(self, endpoint, sql, name, capabilities="VARIANT"):
        result = self.query(endpoint, sql, name, capabilities)
        if "error" in result:
            raise ProbeFailure(f"{name}: {endpoint} rejected the Variant query: {result['error']}")
        if "columns" not in result:
            raise ProbeFailure(f"{name}: {endpoint} did not publish the frozen result columns")
        return result

    def sql_variant_negotiation(self):
        sql = """SELECT v,
                  ARRAY[v, CAST(NULL AS VARIANT), CAST(JSON 'null' AS VARIANT)] AS a,
                  CAST(ROW(v, CAST(NULL AS VARIANT), CAST(JSON 'null' AS VARIANT)) AS
                       ROW(doc VARIANT, sql_null VARIANT, variant_null VARIANT)) AS r
                 FROM (VALUES (CAST(JSON '{"b":[1,null],"a":"雪"}' AS VARIANT))) AS t(v)"""
        compared = {}
        for capability in ("", "VARIANT", "VARIANT_BINARY", "VARIANT,VARIANT_BINARY"):
            label = "variant-sql-" + (capability.replace(",", "-") or "default")
            reference = self.variant_query("trino", sql, label, capability)
            candidate = self.variant_query("nova", sql, label, capability)
            signatures = [col["typeSignature"] for col in reference["columns"]]
            if signatures != [col["typeSignature"] for col in candidate["columns"]]:
                raise ProbeMismatch(f"{label}: recursive Variant signature differs")
            if len(reference["data"]) != 1 or len(candidate["data"]) != 1:
                raise ProbeMismatch(f"{label}: expected one SQL-created Variant result row")
            values = reference["data"][0], candidate["data"][0]
            if not all(len(row) == len(signatures) for row in values):
                raise ProbeMismatch(f"{label}: Variant result row does not match frozen columns")
            if "VARIANT_BINARY" in capability:
                reference_decoded, candidate_decoded = [
                    [decode_negotiated_variants(cell, signature) for cell, signature in zip(row, signatures)]
                    for row in values
                ]
                if reference_decoded != candidate_decoded:
                    raise ProbeMismatch(f"{label}: decoded SQL Variant values differ from Trino")
                compared[label] = {"signatures": signatures, "decoded": candidate_decoded}
            else:
                for expected, actual, signature in zip(*values, signatures):
                    compare_value(expected, actual, signature, label)
                compared[label] = {"signatures": signatures, "data": candidate["data"]}
        write_json(self.root / "variant-sql-negotiation.json", {"status": "PASS", "comparisons": compared})

    def java_variant(self, mode, table):
        label = "java-variant-" + mode
        artifact = self.root / label
        fixture = self.repository / "tests/sql/fixtures/iceberg-variant/run.sh"
        result = self.command([fixture, "--mode", mode, "--namespace", self.namespace, "--table", table,
                               "--location", f"{self.scope}/{table}",
                               "--output", artifact / "fixture"], label + "-producer")
        marker = f"IRU9_{mode.upper()}_OK rows=" + ("24" if mode == "unshredded" else "3 bounds=absent")
        if marker.encode() not in result.stdout.splitlines():
            raise ProbeFailure(f"{label}: original Java fixture completion marker is missing")
        catalog = self.nova_catalog + "." + self.namespace
        relation = catalog + "." + table
        snapshot = self.variant_query(
            "nova", f'SELECT snapshot_id FROM {catalog}."{table}$snapshots"', label + "-snapshot")
        files = self.variant_query(
            "nova", f'SELECT file_path, record_count FROM {catalog}."{table}$files"', label + "-files")
        expected_binary, expected_inline = java_variant_inputs(mode)
        if (len(snapshot["data"]) != 1 or len(snapshot["data"][0]) != 1 or snapshot["data"][0][0] is None
                or len(files["data"]) != 1 or len(files["data"][0]) != 2
                or not isinstance(files["data"][0][0], str)
                or not files["data"][0][0].startswith(f"{self.scope}/{table}/data/")
                or not files["data"][0][0].endswith(".parquet")
                or files["data"][0][1] != len(expected_binary)):
            raise ProbeFailure(f"{label}: fixture snapshot or physical file identity differs")
        sql = f"SELECT id, v FROM {relation} ORDER BY id"
        inline = self.variant_query("nova", sql, label + "-inline")
        binary = self.variant_query("nova", sql, label + "-binary", "VARIANT_BINARY")
        for result in (inline, binary):
            if [col["typeSignature"]["rawType"] for col in result["columns"]] != ["integer", "variant"]:
                raise ProbeMismatch(f"{label}: expected integer and Variant signatures")
        for presentation in (inline, binary):
            if len(presentation["data"]) != len(expected_binary):
                raise ProbeMismatch(f"{label}: Variant row count differs from the original Java inputs")
            for index, row in enumerate(presentation["data"], 1):
                if len(row) != 2 or type(row[0]) is not JsonNumber or row[0] != index:
                    raise ProbeMismatch(f"{label}: missing or invalid Java row id {index}")
        for index, (expected, (_, actual)) in enumerate(zip(expected_inline, inline["data"]), 1):
            compare_value(expected_json(expected), actual, {"rawType": "variant"}, f"{label}/{index}")
        actual_binary = [[int(index), decode_variant(value)] for index, value in binary["data"]]
        write_json(artifact / "binary-decoded.json", {"rows": actual_binary, "snapshot": snapshot["data"], "files": files["data"]})
        if actual_binary != [[index, value] for index, value in enumerate(expected_binary, 1)]:
            raise ProbeMismatch(f"{label}: binary Variant rows differ from the original Java inputs")
        if mode == "unshredded":
            selected = self.variant_query("nova",
                f"SELECT id, CAST(v['nested']['a'] AS INTEGER) FROM {relation} "
                "WHERE TRY(CAST(v['a'] AS INTEGER)) = 42 ORDER BY id", label + "-selected")
            if selected["data"] != [[3, 7]]:
                raise ProbeMismatch(f"{label}: nested lookup or filtered rows differ")
        else:
            selected = self.variant_query("nova", f"SELECT id, TRY_CAST(v AS INTEGER) FROM {relation} ORDER BY id",
                                          label + "-selected")
            filtered = self.variant_query("nova", f"SELECT id FROM {relation} WHERE TRY_CAST(v AS INTEGER) = 42 ORDER BY id",
                                          label + "-filtered")
            if selected["data"] != [[1, 42], [2, None], [3, None]] or filtered["data"] != [[1]]:
                raise ProbeMismatch(f"{label}: shredded values or filtered rows differ")
        write_json(artifact / "result.json", {"status": "PASS", "rows": len(expected_binary), "table": relation,
                                               "producer": marker, "binary_pages": binary["pages"]})

    def read_encoding_column(self, endpoint, table, column, label, capabilities="PARAMETRIC_DATETIME"):
        catalog = {"trino": "iceberg", "nova": self.nova_catalog}[endpoint]
        sql = f"SELECT {column} FROM {catalog}.{self.namespace}.{table} ORDER BY id"
        return self.query(endpoint, sql, label, capabilities)

    def cleanup_client_owners(self, backend, errors):
        for owner_path in self.root.glob("*-container/owner.json"):
            owner = json.loads(owner_path.read_text())
            terminal = owner_path.parent / "terminal" / "exec.json"
            if terminal.is_file() and not json.loads(terminal.read_text()).get("child_waited"):
                errors.append("original local CLI terminal exit was not observed")
            if owner.get("state") == "released" and owner.get("child_waited"):
                continue
            if owner.get("state") == "released_after_recovery" and owner.get("external_container_exit_observed"):
                continue
            try:
                if owner.get("env_file") != str(self.env_file) or owner.get("image_id") != self.image:
                    raise ProbeFailure("client cleanup lost the original fixture/image identity")
                identity = owner.get("container_id")
                if identity is None:
                    cidfile = Path(owner["cidfile"])
                    if cidfile.parent != owner_path.parent:
                        raise ProbeFailure("client CID file escaped its original owner directory")
                    identity = cidfile.read_text().strip()
                if not re.fullmatch("[0-9a-f]{64}", identity):
                    raise ProbeFailure("client cleanup has no exact full container ID")
                info = backend.inspect("container", identity, absent_ok=True)
                if info:
                    if info.get("Id") != identity or info.get("Image") != owner["image_id"]:
                        raise ProbeFailure("client cleanup exact container changed")
                    backend.command(["container", "rm", "--force", identity])
                    if backend.inspect("container", identity, absent_ok=True):
                        raise ProbeFailure("client container remains after recovery cleanup")
                prior = owner_path.with_name("prior-owner-" + str(self.sequence) + ".json")
                owner_path.rename(prior)
                owner.update(state="released_after_recovery", external_container_exit_observed=True,
                             prior_owner=str(prior), container_id=identity)
                write_json(owner_path, owner)
            except BaseException as error:
                errors.append("client owner cleanup failed: " + str(error))

    def cleanup(self):
        errors = []
        backend = runtime.Docker(timeout=min(90, self.timeout(cleanup=True)))
        backend.operation_deadline = self.budget.deadline
        self.cleanup_client_owners(backend, errors)
        # An interrupted client can leave a catalog write in flight even after
        # its container exits. Recovery waits for the original cluster owner.
        primary_receipt = {"cli": "official-cli.json", "jdbc": "jdbc-probe.json"}.get(self.purpose)
        deferred = self.namespace_intent and self.args.mode != "cleanup" and (
            self.purpose == "view" or primary_receipt is not None and not (self.root / primary_receipt).is_file()
        )
        if self.namespace_intent and self.purpose != "view" and not deferred and not errors:
            try:
                if self.purpose == "jdbc":
                    self.cleanup_jdbc_view()
                self.spark("\n".join(f"DROP TABLE IF EXISTS ice_rest.{self.namespace}.{table} PURGE;" for table in
                    ("encoding_values", "time_values", "variant_values", "cli_pages", "cli_stats", "cli_ddl",
                     "jdbc_prepared", "order_items", "orderXitems", *JAVA_VARIANT_TABLES.values())) +
                    f"\nDROP NAMESPACE IF EXISTS ice_rest.{self.namespace};\n", "cleanup-independent-catalog", cleanup=True)
                self.cleanup_owned_prefix()
            except BaseException as error:
                errors.append(str(error))
        for record in reversed(self.containers):
            try:
                identity = self.recorded_identity(record)
                if identity is None:
                    raise ProbeFailure("container creation outcome is unknown: " + record["name"])
                info = backend.inspect("container", identity, absent_ok=True)
                if info:
                    if info.get("Id") != identity or info.get("Image") != self.image:
                        raise ProbeFailure("container cleanup lost its exact full ID")
                    backend.command(["container", "rm", "--force", identity])
                    if backend.inspect("container", identity, absent_ok=True):
                        raise ProbeFailure("owned container remains after cleanup")
                record["state"] = "released"
            except BaseException as error:
                record["state"] = "cleanup_failed"
                errors.append(str(error))
        if self.purpose == "view" and self.namespace_intent and not deferred and not errors:
            try:
                trino_view_roundtrip.cleanup(self)
            except BaseException as error:
                errors.append(str(error))
        self.ledger()
        write_json(self.root / "cleanup.json", {"complete": not errors and not deferred, "errors": errors,
                   "awaiting_original_cluster_exit": deferred, "containers": self.containers})
        if errors:
            raise ProbeFailure("external cleanup failed: " + "; ".join(errors))

    def recorded_identity(self, record):
        identity = record.get("id")
        if identity is None and record.get("cidfile"):
            cidfile = Path(record["cidfile"])
            if cidfile.parent.parent != self.root:
                raise ProbeFailure("cleanup CID file escaped its original retained root")
            if cidfile.is_file():
                identity = cidfile.read_text().strip()
                if not re.fullmatch(r"[0-9a-f]{64}", identity):
                    raise ProbeFailure("cleanup CID file does not contain an exact full ID")
                record["id"] = identity
        return identity

    def cleanup_owned_prefix(self):
        if self.purpose != "jdbc" or runtime.required(self.values, "NOVA_ENV_OBJECT_STORE_KIND") != "aliyun-oss":
            trino_view_roundtrip.cleanup_storage(self, self.scope, "cleanup-owned-prefix")
            return
        # Spark's S3 bulk delete can fail on OSS after the catalog drop.
        # The fixture SDK checks the original directory and verifies removal.
        if self.scope != scope_for(self.values, namespace_for("jdbc", self.token)):
            raise ProbeFailure("JDBC cleanup scope differs from the original namespace")
        warehouse = self.scope.rsplit("/", 1)[0]
        self.command([
            runtime.required(self.values, "NOVA_OSS_OPS_PYTHON"),
            self.repository / "docker/iceberg-rest/oss_ops.py",
            "--config", runtime.required(self.values, "NOVA_ENV_OBJECT_STORE_CONFIG"),
            "cleanup-directories", "--uri", warehouse, "--directories", json.dumps([self.scope]),
        ], "cleanup-owned-prefix", cleanup=True)

    def cleanup_jdbc_view(self):
        intent = self.root / "jdbc-view-intent.json"
        if not intent.is_file():
            return
        directory = Path(tempfile.mkdtemp(prefix="jdbc-view-cleanup-", dir=self.root))
        rest = trino_view_roundtrip.Rest(self, directory, self.timeout(cleanup=True))
        server_prefix = rest.server_view_root(self.namespace, "jdbc_order_view")
        if json.loads(intent.read_bytes()) != self.jdbc_view_intent(server_prefix):
            raise ProbeFailure("JDBC view cleanup differs from the original location intent")
        namespace = rest.path(self.namespace)
        if rest.request("GET", namespace, missing="NoSuchNamespaceException") is not None:
            path, loaded, _ = trino_view_roundtrip.owned_view(
                rest, self.namespace, "jdbc_order_view", self.scope)
            if loaded is not None:
                missing = "NoSuchViewException"
                rest.request("DELETE", path, missing=missing)
                if rest.request("GET", path, missing=missing) is not None:
                    raise ProbeFailure("original JDBC view remains after catalog cleanup")
        trino_view_roundtrip.cleanup_storage(self, server_prefix, "cleanup-jdbc-view-prefix")
        write_json(directory / "cleanup.json", {"complete": True, "storage_prefix_absent": server_prefix})

    def jdbc_view_intent(self, server_prefix):
        return {"namespace": self.namespace, "view": "jdbc_order_view",
                "requested_prefix": self.scope, "server_prefix": server_prefix}

    def register_jdbc_view(self):
        directory = self.root / "jdbc-view-prepare"
        directory.mkdir()
        rest = trino_view_roundtrip.Rest(self, directory, self.timeout())
        prefix = rest.server_view_root(self.namespace, "jdbc_order_view")
        write_json(self.root / "jdbc-view-intent.json", self.jdbc_view_intent(prefix))

    def cli(self):
        def csv_rows(result):
            return list(csv.reader(StringIO(result.stdout.decode("utf-8"), newline=""), strict=True))

        self.require_catalog()
        self.prepare_tables()
        catalog = self.nova_catalog
        options = ["--catalog", catalog, "--schema", self.namespace, "--output-format", "CSV"]
        result = self.invoke_cli(
            [*options, "--execute", "SELECT id, payload FROM cli_pages ORDER BY id"], "cli-multipage")
        payload = "x" * 32768
        if csv_rows(result) != [[str(row_id), payload] for row_id in range(96)]:
            raise ProbeMismatch("official CLI multipage fixture row keys, order or payload differ")

        ddl = self.invoke_cli(
            [*options, "--execute", "CREATE TABLE cli_ddl (id INTEGER, payload VARCHAR)"], "cli-ddl")
        if b"CREATE TABLE" not in (ddl.stdout + ddl.stderr).splitlines():
            raise ProbeMismatch("official CLI did not print DDL updateType")
        insert = self.invoke_cli(
            [*options, "--execute", "INSERT INTO cli_ddl VALUES (7, 'tést,雪'), (9, 'retained')"], "cli-insert")
        if b"INSERT: 2 rows" not in (insert.stdout + insert.stderr).splitlines():
            raise ProbeMismatch("official CLI did not print the exact INSERT update count")

        self.spark(f"""
CREATE TABLE ice_rest.{self.namespace}.cli_stats
USING iceberg PARTITIONED BY (part)
LOCATION '{self.scope.replace("'", "''")}/cli_stats' TBLPROPERTIES ('format-version'='2') AS
SELECT CAST(id AS INT) id, CAST(id % 12 AS INT) part FROM range(96);
""", "spark-cli-execution-fixture")
        result = self.invoke_cli([
            "--catalog", catalog, "--schema", self.namespace, "--output-format", "CSV_UNQUOTED",
            "--progress", "--network-logging", "BODY", "--execute", "SELECT SUM(id) FROM cli_stats",
        ], "cli-execution-stats")
        raw_page, execution_observations = cli_execution_observations(result)
        runtime.atomic_bytes(self.root / "cli-execution-terminal.json", raw_page)
        session_sql = f"""USE {catalog}.{self.namespace};
SHOW SESSION LIKE 'max_recursion_depth';
SET SESSION max_recursion_depth = 2;
SHOW SESSION LIKE 'max_recursion_depth';
RESET SESSION max_recursion_depth;
SHOW SESSION LIKE 'max_recursion_depth';
WITH RECURSIVE numbers(n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM numbers WHERE n < 4
)
SELECT 'depth_rows', n FROM numbers ORDER BY n;
SELECT 'use_schema', id FROM cli_pages ORDER BY id LIMIT 1;
SELECT id, payload FROM cli_ddl ORDER BY id;
SHOW TABLES LIKE 'cli!_ddl' ESCAPE '!';
"""
        path = self.root / "cli-session.sql"
        runtime.atomic_bytes(path, session_sql.encode())
        result = self.invoke_cli(["--catalog", catalog, "--schema", "default", "--output-format", "CSV", "--file", "/probe/session.sql"],
                                 "cli-session", mount=path)
        session_observations = cli_session_observations(result.stdout)
        readback = csv_rows(result)[-3:]
        if readback != [["7", "tést,雪"], ["9", "retained"], ["cli_ddl"]]:
            raise ProbeMismatch("official CLI did not read back the written values and SHOW the target table")
        rejections = {}
        for legacy_type in ("LARGEINT", "DECIMAL256(50,0)"):
            name = legacy_type.split("(")[0]
            sql = f"SELECT CAST(1 AS {legacy_type})"
            result = self.invoke_cli(["--execute", sql], f"cli-reject-{name.lower()}", check=False)
            diagnostic = re.compile(
                rb"Query ([A-Za-z0-9_-]+) failed: \[sql\.analyze\.type_mismatch\] Unknown type: "
                + name.lower().encode() + rb" at line 1 column 18")
            failures = [match for line in result.stderr.splitlines() if (match := diagnostic.fullmatch(line))]
            if result.returncode < 0 or (result.returncode and len(failures) != 1):
                raise ClientExecutionFailure(f"official CLI returned no confirmed rejection for {legacy_type}")
            if result.returncode == 0:
                raise ProbeMismatch(f"official CLI did not report the D13 type mismatch for {legacy_type}")
            query_id = failures[0].group(1).decode("ascii")
            observed = self.query(
                "nova", f"""SELECT state, error_code, error_type, "query"
                FROM system.runtime.queries WHERE query_id = '{query_id}'""",
                f"cli-reject-{name.lower()}-original")
            if observed["data"] != [["FAILED", "TYPE_MISMATCH", "USER_ERROR", sql]]:
                raise ProbeMismatch(f"official CLI's original query {query_id} did not retain the typed {name} rejection")
            rejections[name] = query_id
        self.interrupt_cli()
        write_json(self.root / "official-cli.json", {
            "status": "PASS", "cases": ["multipage-catalog-schema", "execution-stats", "use-and-session-replay", "ddl-updateType",
                                       "insert-count-and-readback", "show", "legacy-type-errors", "tab-and-ctrl-c"],
            "multipage_rows": 96, "multipage_payload_bytes": 96 * len(payload),
            "insert_count": 2, "readback": readback[:2], "show_table": readback[2],
            "session": session_observations, "execution": execution_observations,
            "rejected_queries": rejections,
        })

    def invoke_cli(self, arguments, label, check=True, mount=None):
        argv = [sys.executable, Path(__file__).with_name("trino_run.py"), "cli", "--env-file", self.env_file,
                "--image", self.image, "--remaining", str(self.timeout()),
                "--evidence-dir", self.root / (label + "-container"), "--"]
        if mount:
            argv += ["--probe-sql-file", str(mount)]
        argv += ["--server", self.args.nova, "--user", self.args.user, *arguments]
        return self.command(argv, label, check=check)

    def interrupt_cli(self):
        from trino_client_owner import interactive_cli

        source = "trc9-cli-" + self.namespace
        arguments = ["--server", self.args.nova, "--user", self.args.user, "--source", source,
                     "--catalog", self.nova_catalog, "--schema", self.namespace]
        # Use the same running scalar workload as the query-observation scenario.
        interactive_cli(self.env_file, self.image, self.root / "cli-interactive-container",
                        arguments, self.args.handoff, source, "SELECT sleep(60)", remaining=self.timeout())

    def invoke_jdbc(self, arguments, label):
        source = self.repository / "tests/system-test-runner/src/scenarios/trino_interop/JdbcProbe.java"
        result = self.command([sys.executable, Path(__file__).with_name("trino_run.py"), "jdbc",
            "--env-file", self.env_file, "--image", self.image, "--remaining", str(self.timeout()),
            "--evidence-dir", self.root / (label + "-container"),
            "--source", source, "--jdbc-jar", self.args.trino_jdbc_jar,
            "--", self.args.nova, self.args.user, *arguments], label, check=False)
        if result.returncode:
            owner = json.loads((self.root / (label + "-container") / "owner.json").read_text())
            # JdbcProbe reserves 42 for a completed comparison with a clean close.
            if (result.returncode == 42 and owner.get("native_exit") == 42
                    and owner.get("state") == "released" and owner.get("child_waited")):
                raise ProbeMismatch(f"{label}: JDBC comparison failed")
            raise ClientExecutionFailure(f"{label}: JDBC execution failed ({result.returncode})")
        return result

    def wait_jdbc_workload(self, expected, *, stop=None):
        endpoint = urllib.parse.urljoin(self.args.metrics, "/novarocks/v1/cluster")
        while stop is None or not stop.is_set():
            self.budget.check(work=True)
            status, _, body = self.request("nova", "GET", endpoint,
                                            {"X-Trino-User": "novarocks-test"}, limit=2)
            if status != 200:
                raise ProbeFailure(f"JDBC admission observation returned HTTP {status}")
            state = json.loads(body)
            schema_version = state.get("schema_version")
            if schema_version != 8:
                raise ProbeFailure(f"unsupported cluster resource schema in JDBC admission observation: {schema_version}")
            try:
                workload = state["workload"]
                governance = workload["governance"]
                observed = (workload["active"]["statement"], governance["admitted_queries"],
                            governance["queued_queries"])
            except (KeyError, TypeError) as error:
                raise ProbeFailure("missing JDBC admission counts") from error
            if any(type(value) is not int or value < 0 for value in observed):
                raise ProbeFailure("invalid JDBC admission counts")
            if observed == expected and (stop is None or not stop.is_set()):
                return state
            if stop is None:
                time.sleep(0.025)
            else:
                stop.wait(0.025)
        raise ProbeFailure("JDBC command exited without an observed FE admission waiter")

    def record_jdbc_waiter(self, path, stop):
        state = self.wait_jdbc_workload((2, 1, 1), stop=stop)
        write_json(path, state)

    def jdbc_queued_timeouts(self):
        root = self.root / "jdbc-queue"
        headers = {"X-Trino-User": self.args.user, "X-Trino-Session": "query_max_run_time=120s"}
        write_json(root / "idle.json", self.wait_jdbc_workload((0, 0, 0)))
        endpoint = self.args.nova + "/v1/statement"
        status, _, body = self.request("nova", "POST", endpoint, headers,
                                       "SELECT SLEEP(120) AS cfg3e_admission_holder")
        runtime.atomic_bytes(root / "holder-post.json", page_evidence(body))
        holder = json.loads(body)
        holder_id = holder.get("id")
        live = holder.get("nextUri")

        def continuation(uri):
            return (isinstance(uri, str)
                    and re.fullmatch(r"[a-z0-9_]{27}", holder_id or "") is not None
                    and uri.startswith(endpoint + f"/executing/{holder_id}/"))

        if status != 200 or not continuation(live):
            raise ProbeFailure("JDBC admission holder did not return its original continuation")
        try:
            status, _, body = self.request("nova", "GET", live, headers)
            runtime.atomic_bytes(root / "holder-first-get.json", page_evidence(body))
            page = json.loads(body)
            if status != 200 or page.get("id") != holder_id or not continuation(page.get("nextUri")):
                raise ProbeFailure("JDBC admission holder did not start")
            live = page["nextUri"]
            receipts = []
            for mode in ("true", "false"):
                write_json(root / f"before-{mode}.json", self.wait_jdbc_workload((1, 1, 0)))
                stop = Event()
                with ThreadPoolExecutor(max_workers=1) as observer:
                    waiting = observer.submit(self.record_jdbc_waiter, root / f"waiting-{mode}.json", stop)
                    try:
                        result = self.invoke_jdbc(["--queued-timeout", mode], f"jdbc-queued-{mode}")
                    finally:
                        stop.set()
                    waiting.result()
                marker = re.compile(
                    rb"JDBC_QUEUED_TIMEOUT_OK explicitPrepare=" + mode.encode()
                    + rb" query_id=([a-z0-9_]{27}) error_code=131075"
                )
                observed = [marker.fullmatch(line) for line in result.stdout.splitlines()]
                ids = [match[1].decode() for match in observed if match]
                if len(ids) != 1 or ids[0] == holder_id or any(r["query_id"] == ids[0] for r in receipts):
                    raise ProbeFailure(f"JDBC did not prove its original EXCEEDED_TIME_LIMIT terminal for mode {mode}")
                write_json(root / f"after-{mode}.json", self.wait_jdbc_workload((1, 1, 0)))
                receipts.append({"explicit_prepare": mode == "true", "query_id": ids[0],
                                 "error_name": "EXCEEDED_TIME_LIMIT", "error_code": 131075})
        finally:
            status, _, _ = self.request("nova", "DELETE", live, headers, limit=5, cleanup=True)
            write_json(root / "holder-delete.json", {"query_id": holder_id, "http_status": status})
            if status != 204:
                raise ProbeFailure(f"JDBC admission holder cancellation returned HTTP {status}")

        write_json(root / "released.json", self.wait_jdbc_workload((0, 0, 0)))
        return {"holder_query_id": holder_id, "terminals": receipts}

    def jdbc(self):
        if not self.args.trino_jdbc_jar:
            raise ProbeFailure("JDBC requires --trino-jdbc-jar from the run entry's declared reference inputs")
        self.require_catalog()
        self.namespace_intent = True
        self.ledger()
        table = f"ice_rest.{self.namespace}.jdbc_prepared"
        scope = self.scope.replace("'", "''")
        order_tables = ("order_items", "orderXitems")
        metadata_ddl = "".join(
            f"CREATE TABLE ice_rest.{self.namespace}.{name} (id BIGINT NOT NULL, amount DECIMAL(8,2)) "
            f"USING iceberg LOCATION '{scope}/{name}';\n" for name in order_tables
        )
        self.spark(f"CREATE NAMESPACE ice_rest.{self.namespace} LOCATION '{scope}';\n"
                   f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{scope}/jdbc_prepared';\n"
                   + metadata_ddl, "prepare-jdbc-tables")
        nova_table = f"{self.nova_catalog}.{self.namespace}.jdbc_prepared"
        schema = f"{self.nova_catalog}.{self.namespace}"
        self.register_jdbc_view()
        view = self.query("nova", f"CREATE VIEW {schema}.jdbc_order_view AS SELECT id, amount FROM {schema}.order_items",
                          "create-jdbc-view")
        if "error" in view:
            raise ProbeFailure(f"could not create original JDBC metadata view: {view['error']}")
        result = self.invoke_jdbc([nova_table, self.nova_catalog, self.namespace], "jdbc")
        if not re.search(rb"^JDBC_PROBE_OK sql=true validation=skipped server_version=\S[^\r\n]*$", result.stdout, re.MULTILINE):
            raise ProbeFailure("JDBC probe did not confirm SQL completion and /v1/info version")
        if b"JDBC_JSON_OK direct=true nested=true sql_null=true json_null=true" not in result.stdout.splitlines():
            raise ProbeFailure("JDBC probe did not confirm direct and nested JSON values and nulls")
        if b"JDBC_VARIANT_OK object=true embedded_null=true sql_null=true result_closed=true" not in result.stdout.splitlines():
            raise ProbeFailure("JDBC probe did not confirm Variant object, embedded null, and SQL NULL")
        show = ["catalogs", "filtered", "tables", "functions"]
        if ("JDBC_SHOW_OK " + " ".join(f"{name}=true" for name in show)).encode() not in result.stdout.splitlines():
            raise ProbeFailure("JDBC probe did not confirm the SHOW metadata and rows")
        for mode in (b"default", b"false"):
            if b"JDBC_PREPARED_OK explicitPrepare=" + mode not in result.stdout:
                raise ProbeFailure("JDBC prepared mode did not finish: " + mode.decode())
        for mode in (b"true", b"false"):
            timeout_evidence = (b"JDBC_SESSION_TIMEOUT_OK explicitPrepare=" + mode
                                + b" configured=2s override=1s reset=2s fresh=2s prepared=true")
            if timeout_evidence not in result.stdout.splitlines():
                raise ProbeFailure("JDBC session and statement timeouts were not proven: " + mode.decode())
        markers = [
            b"JDBC_DRIVER version=484",
            b"JDBC_CATALOG_OK catalogs=true schemas=true tables=true columns=true escaped=true ordinal=2",
            b"JDBC_TYPES_OK scalar=true temporal=true collections=true",
            b"JDBC_WRITEBACK_OK default=51 immediate=52",
        ]
        for marker in markers:
            if marker not in result.stdout.splitlines():
                raise ProbeFailure("JDBC did not confirm: " + marker.decode())
        queue = self.jdbc_queued_timeouts()
        write_json(self.root / "jdbc-probe.json", {"status": "PASS", "jar": str(self.args.trino_jdbc_jar),
                                                  "prepared_modes": ["default", "immediate"], "table": nova_table,
                                                  "session_timeout": {"configured": "2s", "override": "1s", "reset": "2s", "fresh": "2s"},
                                                  "queue": queue,
                                                  "json": ["direct", "nested", "sql_null", "json_null"],
                                                  "variant": ["object", "embedded_null", "sql_null"],
                                                  "show": show})


def resume_cleanup(args):
    """Reopen only resources from the original invocation."""
    probe = Probe.__new__(Probe)
    probe.args = args
    probe.root = Path(args.output).resolve(strict=True)
    probe.repository = Path(__file__).resolve().parents[2]
    probe.env_file = Path(args.env_file).resolve(strict=True)
    ledger = json.loads((probe.root / "resource-intents.json").read_text())
    probe.values = runtime.env_values(probe.env_file)
    probe.budget = runtime.CommandDeadline(args.remaining)
    if ledger.get("schema") != 1 or ledger.get("fixture") != fixture_identity(probe.env_file, probe.values):
        raise ProbeFailure("cleanup fixture inputs differ from the original invocation")
    probe.namespace, probe.scope, probe.purpose = ledger["namespace"], ledger["scope"], ledger["purpose"]
    probe.token = ledger["token"]
    if (probe.purpose not in PROBE_PURPOSES.values() or probe.namespace != namespace_for(probe.purpose, probe.token)
            or probe.scope != scope_for(probe.values, probe.namespace)):
        raise ProbeFailure("cleanup resource location differs from the original invocation")
    probe.containers = ledger["containers"]
    probe.namespace_intent = ledger["namespace_intent"]
    probe.nova_catalog = ledger["nova_catalog"]
    if args.nova_catalog is not None and args.nova_catalog != probe.nova_catalog:
        raise ProbeFailure("cleanup catalog differs from the original launch")
    probe.image, probe.oracle = ledger.get("image_id"), None
    probe.sequence = max([int(path.name.split("-")[1]) for path in probe.root.glob("command-*-*")] or [0])
    for name in ("cleanup.json", "result.json"):
        path = probe.root / name
        if path.exists():
            retained = probe.root / ("prior-" + str(probe.sequence) + "-" + name)
            path.rename(retained)
    return probe


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=(*PROBE_PURPOSES, "cleanup"))
    parser.add_argument("--trino-image", help="exact image ID resolved by the run entry")
    parser.add_argument("--trino-jdbc-jar", type=Path, help="declared host JDBC driver path")
    parser.add_argument("--env-file", required=True)
    parser.add_argument("--remaining", type=float, required=True)
    parser.add_argument("--nova", required=True)
    parser.add_argument("--metrics", help="original coordinator management endpoint for JDBC admission observation")
    parser.add_argument("--nova-catalog", help="preconfigured alias from the original NovaRocks launch")
    parser.add_argument("--user", default="root")
    parser.add_argument("--output", required=True)
    parser.add_argument("--handoff", type=Path)
    args = parser.parse_args(argv)
    if args.mode != "cleanup" and not args.trino_image:
        parser.error("--trino-image is required; resolve it with provision.sh --consumer image:trino --result <file>")
    if args.nova_catalog is None and args.mode != "cleanup":
        parser.error("--nova-catalog is required for the preconfigured NovaRocks fixture")
    if args.nova_catalog is not None and not re.fullmatch(r"[a-z][a-z0-9_]*", args.nova_catalog):
        parser.error("--nova-catalog must be a lowercase unquoted SQL identifier")
    if args.mode == "jdbc-probe" and not args.trino_jdbc_jar:
        parser.error("jdbc-probe requires --trino-jdbc-jar from the run entry's declared reference inputs")
    if args.mode == "jdbc-probe" and not args.metrics:
        parser.error("jdbc-probe requires --metrics from the original coordinator")
    if args.mode == "official-cli" and args.handoff is None:
        parser.error("official-cli requires --handoff from its native cancellation observer")
    runtime.install_signal_handlers()
    probe = None
    primary = None
    failures = []
    phase = "cleanup" if args.mode == "cleanup" else "preflight"
    code = 0
    try:
        if args.mode == "cleanup":
            probe = resume_cleanup(args)
        else:
            probe = Probe(args)
            probe.preflight()
            phase = args.mode
            {"encoding-conformance": probe.encoding, "official-cli": probe.cli, "jdbc-probe": probe.jdbc,
             "iceberg-view-roundtrip": lambda: trino_view_roundtrip.run(probe)}[args.mode]()
    except ProbeBlocked as error:
        primary, code = str(error), 75
        failures.append({"phase": phase, "source": "preparation"})
    except BaseException as error:
        primary, code = str(error), 1
        source = ("assertion" if isinstance(error, ProbeMismatch) else
                  "driver" if isinstance(error, ClientExecutionFailure) else
                  "service" if isinstance(error, (ConnectionError, TimeoutError, runtime.RuntimeFailure)) else
                  "preparation" if phase == "preflight" else "unknown")
        failures.append({"phase": phase, "source": source})
    finally:
        if probe:
            original = {"exit": code, "error": primary, "phase": phase}
            try:
                probe.cleanup()
            except BaseException as error:
                failures.append({"phase": "client-close", "source": "cleanup"})
                write_json(probe.root / "cleanup-failure.json", {"error": str(error)})
                primary = ((primary + "; ") if primary else "") + str(error)
                code = 1
            write_json(probe.root / "result.json", {"original": original, "failures": failures, "status": "BLOCKED" if code == 75 else ("PASS" if code == 0 else "FAIL"), "exit": code, "error": primary})
    if primary:
        print(primary, file=sys.stderr)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
