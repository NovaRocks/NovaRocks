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

"""Build and publish the PAI-1 external Paimon read fixture.

Spark and Apache Paimon are the data-writing oracle. This script only renders
the checked-in SQL, runs each monotonic fixture stage, validates the emitted
relations, and publishes a content-addressed manifest. It never implements or
reuses the NovaRocks Paimon reader.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import fcntl
import hashlib
import io
import json
import os
import re
from datetime import datetime, timezone
import shlex
import subprocess
import sys
import time
import tempfile
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import urlparse


SCRIPT_DIR = Path(__file__).resolve().parent
STAGES = ("s1", "s2", "compacted", "schema")
MARKERS = ("ORACLE", "SNAPSHOT", "SCHEMA", "FILE", "MANIFEST")
FIXTURE_KIND = "novarocks-paimon-read-v1"
ALL_TABLES = (
    "orders",
    "orders_limit",
    "orders_wide",
    "orders_change",
    "pk_first",
    "pk_partial",
    "pk_history",
    "mixed_append",
    "negative_time",
    "split_scale",
    "append_rename",
    "append_none",
    "append_snappy",
    "append_zstd",
    "append_lz4",
    "append_partitioned",
    "empty_append",
    "pk_default",
    "pk_dynamic",
    "pk_sequence",
    "pk_all_deleted",
    "pk_composite",
    "pk_date_decimal",
    "pk_no_stats",
    "schema_evolution",
    "type_matrix",
    "unsupported_orc",
    "unsupported_avro_data",
    "unsupported_dv",
    "unsupported_aggregation",
    "unsupported_nested",
    "unsupported_timestamp_ltz",
    "unsupported_postpone",
    "unsupported_multi_sequence",
)
SNAPSHOT_ADVANCES = {
    "s2": (
        "orders_change",
        "mixed_append",
        "pk_first",
        "pk_partial",
        "unsupported_aggregation",
        "unsupported_dv",
        "append_none",
        "append_partitioned",
        "pk_default",
        "pk_dynamic",
        "pk_sequence",
        "pk_all_deleted",
        "pk_composite",
        "pk_date_decimal",
        "pk_no_stats",
    ),
    "compacted": (
        "orders_change",
        "pk_default",
        "pk_sequence",
        "pk_composite",
        "pk_date_decimal",
        "pk_no_stats",
    ),
    "schema": ("schema_evolution",),
}
RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
ENV_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SAFE_PREFIX_RE = re.compile(
    r"^fixtures/paimon-read/[a-z0-9][a-z0-9-]{0,63}/"
    r"[a-z0-9][a-z0-9-]{0,47}-[0-9a-f]{12}$"
)


class FixtureError(RuntimeError):
    """A deterministic fixture contract failure."""


@dataclasses.dataclass(frozen=True)
class Runtime:
    env_id: str
    compose_project: str
    compose_file: Path
    compose_env: Path
    minio_endpoint_host: str
    minio_endpoint_container: str
    docker_network: str
    access_key: str
    secret_key: str
    credential_name: str
    credential_generation: str
    fe_etc_dir: Path
    sql_config: Path


@dataclasses.dataclass(frozen=True)
class Scope:
    run_id: str
    run_slug: str
    bucket: str
    prefix: str
    warehouse_uri: str


def canonical_json(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def atomic_write(path: Path, value: bytes, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        handle.write(value)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.chmod(mode)
    temporary.replace(path)


def write_json(path: Path, value: Any) -> None:
    atomic_write(path, canonical_json(value))


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise FixtureError(f"cannot read fixture JSON {path}: {error}") from error


def parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for number, raw in enumerate(path.read_text().splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if fields[0] == "unset":
            names = fields[1:]
            if not names or any(not ENV_NAME_RE.fullmatch(name) for name in names):
                raise FixtureError(f"invalid environment unset {path}:{number}")
            for name in names:
                values.pop(name, None)
            continue
        if fields[0] == "export":
            line = line[len("export") :].lstrip()
        if "=" not in line:
            raise FixtureError(f"invalid environment line {path}:{number}")
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not ENV_NAME_RE.fullmatch(key):
            raise FixtureError(f"invalid environment variable name {path}:{number}")
        try:
            # Decode the renderer's shell quoting without executing expansions
            # or consulting the process environment.
            words = shlex.split(value, comments=False, posix=True)
        except ValueError as error:
            raise FixtureError(f"invalid environment value {path}:{number}") from error
        if len(words) > 1:
            raise FixtureError(f"invalid environment value {path}:{number}")
        values[key] = words[0] if words else ""
    return values


def require_value(values: Mapping[str, str], name: str) -> str:
    value = values.get(name)
    if not value:
        raise FixtureError(f"required fixture setting is missing: {name}")
    return value


def load_runtime(env_file: Path) -> Runtime:
    values = parse_env_file(env_file)
    host_endpoint = require_value(values, "AWS_S3_ENDPOINT")
    parsed = urlparse(host_endpoint)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.query or parsed.fragment:
        raise FixtureError("invalid AWS_S3_ENDPOINT")
    container_endpoint = values.get(
        "NOVAROCKS_PAIMON_SPARK_S3_ENDPOINT", "http://minio:9000"
    )
    parsed = urlparse(container_endpoint)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.query or parsed.fragment:
        raise FixtureError("invalid container S3 endpoint")
    return Runtime(
        env_id=require_value(values, "NOVA_ENV_ID"),
        compose_project=require_value(values, "NOVA_ENV_COMPOSE_PROJECT"),
        compose_file=Path(require_value(values, "NOVA_ENV_COMPOSE_FILE")).resolve(),
        compose_env=Path(require_value(values, "NOVA_ENV_COMPOSE_ENV")).resolve(),
        minio_endpoint_host=host_endpoint,
        minio_endpoint_container=container_endpoint,
        docker_network=values.get(
            "NOVAROCKS_PAIMON_DOCKER_NETWORK",
            f"{require_value(values, 'NOVA_ENV_COMPOSE_PROJECT')}_iceberg_net",
        ),
        access_key=require_value(values, "AWS_S3_ACCESS_KEY_ID"),
        secret_key=require_value(values, "AWS_S3_SECRET_ACCESS_KEY"),
        credential_name=values.get("iceberg_object_store_credential_name", "iceberg-test-data"),
        credential_generation=values.get(
            "iceberg_object_store_credential_generation", "v1"
        ),
        fe_etc_dir=Path(require_value(values, "NOVAROCKS_COORDINATOR_ETC_DIR")).resolve(),
        sql_config=Path(require_value(values, "NOVAROCKS_SQL_TEST_CONFIG")).resolve(),
    )


def validate_run_id(run_id: str) -> str:
    if not RUN_ID_RE.fullmatch(run_id):
        raise FixtureError(
            "run id must be 1-64 ASCII letters, digits, dot, underscore, or dash; "
            "the first character must be alphanumeric"
        )
    return run_id


def slug(value: str, limit: int) -> str:
    candidate = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    candidate = re.sub(r"-+", "-", candidate)[:limit].rstrip("-")
    if not candidate:
        raise FixtureError("value cannot be normalized into an object-store segment")
    return candidate


def make_scope(run_id: str, env_id: str, definition_sha256: str) -> Scope:
    validate_run_id(run_id)
    run_slug = slug(run_id, 48)
    env_slug = slug(env_id, 64)
    discriminator = sha256_bytes(
        f"{FIXTURE_KIND}\0{env_id}\0{run_id}\0{definition_sha256}".encode()
    )[:12]
    prefix = f"fixtures/paimon-read/{env_slug}/{run_slug}-{discriminator}"
    if not SAFE_PREFIX_RE.fullmatch(prefix):
        raise FixtureError(f"generated fixture prefix is outside the allowed shape: {prefix}")
    return Scope(run_id, run_slug, "novarocks", prefix, f"s3://novarocks/{prefix}")


def validate_warehouse_uri(uri: str) -> tuple[str, str]:
    parsed = urlparse(uri)
    prefix = parsed.path.lstrip("/").rstrip("/")
    if (
        uri != f"s3://novarocks/{prefix}"
        or parsed.scheme != "s3"
        or parsed.netloc != "novarocks"
        or not SAFE_PREFIX_RE.fullmatch(prefix)
        or any(part in ("", ".", "..") for part in prefix.split("/"))
    ):
        raise FixtureError(f"refusing object-store access outside a PAI-1 run prefix: {uri}")
    return parsed.netloc, prefix


def definition_files() -> list[Path]:
    files = [
        SCRIPT_DIR / "Dockerfile",
        SCRIPT_DIR / "requirements.txt",
        Path(__file__),
    ]
    files.extend(sorted((SCRIPT_DIR / "sql").glob("*.sql.in")))
    files.extend(sorted((SCRIPT_DIR / "expected").glob("*.json")))
    for path in files:
        if not path.is_file():
            raise FixtureError(f"fixture definition file is missing: {path}")
    return files


def fixture_definition_sha256() -> str:
    digest = hashlib.sha256()
    for path in definition_files():
        relative = path.relative_to(SCRIPT_DIR).as_posix().encode()
        digest.update(len(relative).to_bytes(4, "big"))
        digest.update(relative)
        content = path.read_bytes()
        digest.update(len(content).to_bytes(8, "big"))
        digest.update(content)
    return digest.hexdigest()


def load_versions() -> dict[str, str]:
    """Read creation recommendations from the project's single version source."""
    source = read_json(SCRIPT_DIR.parent / "fixture-inputs/versions.json")
    versions = source["versions"]
    spark = source["artifacts"]["paimon-spark.jar"]
    s3 = source["artifacts"]["paimon-s3.jar"]
    base = source["images"]["paimon-spark-base"]
    platforms = list(base["variants"])
    if len(platforms) != 1:
        raise FixtureError("Paimon writer requires one explicitly supported platform")
    return {
        "SPARK_VERSION": versions["paimon_spark"],
        "SPARK_IMAGE_PLATFORM": platforms[0],
        "SPARK_IMAGE_REPOSITORY": base["source"],
        "PAIMON_VERSION": versions["paimon"],
        "PAIMON_SPARK_ARTIFACT": "paimon-spark-3.5",
        "PAIMON_SPARK_JAR_SHA1": spark["sha1"],
        "PAIMON_SPARK_JAR_SIZE": str(spark["bytes"]),
        "PAIMON_S3_ARTIFACT": "paimon-s3",
        "PAIMON_S3_JAR_SHA1": s3["sha1"],
        "PAIMON_S3_JAR_SIZE": str(s3["bytes"]),
    }


def prepare_writer_image(store=None) -> dict[str, str]:
    """Prepare only the image for a newly executing writer, never a BOM."""
    sys.path.insert(0, str(SCRIPT_DIR.parent / "fixture-inputs"))
    from provision import prepare_inputs
    from fixture_inputs import fixture_store
    prepared = prepare_inputs(fixture_store(store), SCRIPT_DIR.parent.parent,
                              consumer="derived:paimon-writer")
    return prepared["derived_images"]["paimon-writer"]


def render_stage(stage: str) -> str:
    if stage not in STAGES:
        raise FixtureError(f"unknown fixture stage: {stage}")
    template = (SCRIPT_DIR / "sql" / f"{STAGES.index(stage):02d}_{stage}.sql.in").read_text()
    replacements = {"{{CATALOG}}": "paimon", "{{DATABASE}}": "fixture"}
    for source, target in replacements.items():
        template = template.replace(source, target)
    leftovers = re.findall(r"\{\{[^}]+\}\}", template)
    if leftovers:
        raise FixtureError(f"unresolved fixture SQL placeholders: {sorted(set(leftovers))}")
    return template.rstrip() + "\n\n" + metadata_sql(stage)


def metadata_sql(stage: str) -> str:
    """Render one complete metadata summary row per table and marker kind."""

    queries: list[str] = []
    definitions = (
        (
            "SNAPSHOT",
            "snapshots",
            "'summary', true, 'count', count(*), "
            "'max_snapshot_id', max(snapshot_id), 'max_schema_id', max(schema_id), "
            "'commit_kinds', sort_array(collect_set(commit_kind))",
        ),
        (
            "SCHEMA",
            "schemas",
            "'summary', true, 'count', count(*), 'max_schema_id', max(schema_id)",
        ),
        (
            "FILE",
            "files",
            "'summary', true, 'count', count(*), "
            "'record_count', coalesce(sum(record_count), 0), "
            "'formats', sort_array(collect_set(file_format)), "
            "'levels', sort_array(collect_set(level))",
        ),
        (
            "MANIFEST",
            "manifests",
            "'summary', true, 'count', count(*), "
            "'file_bytes', coalesce(sum(file_size), 0)",
        ),
    )
    details = {
        "SNAPSHOT": "snapshot_id, schema_id, commit_kind, total_record_count",
        "SCHEMA": "schema_id, fields, partition_keys, primary_keys, options",
        "FILE": ("CAST(partition AS STRING) AS partition, bucket, file_path, file_format, "
                 "schema_id, level, record_count, file_size_in_bytes, min_sequence_number, max_sequence_number"),
        "MANIFEST": "file_name, file_size, num_added_files, num_deleted_files, schema_id",
    }
    for marker, suffix, fields in definitions:
        parts = [
            f"SELECT concat('NR_{marker}|{stage}|{table}|', "
            f"to_json(named_struct({fields}))) FROM `{table}${suffix}`"
            for table in ALL_TABLES
        ]
        queries.append("\nUNION ALL\n".join(parts) + ";")
        queries.append("\nUNION ALL\n".join(
            f"SELECT concat('NR_{marker}|{stage}|{table}|', "
            f"to_json(struct({details[marker]}))) FROM `{table}${suffix}`"
            for table in ALL_TABLES
        ) + ";")
    return "\n\n".join(queries) + "\n"


def parse_markers(output: str, stage: str) -> dict[str, list[dict[str, Any]]]:
    parsed: dict[str, list[dict[str, Any]]] = {marker.lower(): [] for marker in MARKERS}
    prefix = "NR_"
    for raw in output.splitlines():
        line = raw.strip()
        position = line.find(prefix)
        if position < 0:
            continue
        line = line[position:]
        parts = line.split("|", 3)
        if len(parts) != 4 or not parts[0].startswith(prefix):
            continue
        marker = parts[0][len(prefix) :]
        if marker not in MARKERS or parts[1] != stage:
            continue
        try:
            payload, payload_end = json.JSONDecoder().raw_decode(parts[3])
        except json.JSONDecodeError as error:
            raise FixtureError(f"invalid {marker} JSON emitted by Spark: {line}") from error
        trailing = parts[3][payload_end:].strip()
        if trailing and not trailing.startswith("Time taken:"):
            raise FixtureError(
                f"unexpected text after {marker} JSON emitted by Spark: {line}"
            )
        if not isinstance(payload, dict):
            raise FixtureError(f"{marker} payload must be a JSON object")
        parsed[marker.lower()].append({"table": parts[2], "value": payload})
    for records in parsed.values():
        records.sort(key=lambda entry: canonical_json(entry))
    return parsed


def load_expected(stage: str) -> list[dict[str, Any]]:
    expected = read_json(SCRIPT_DIR / "expected" / f"{stage}.json")
    if not isinstance(expected, list):
        raise FixtureError(f"expected/{stage}.json must contain a JSON array")
    expected.sort(key=lambda entry: canonical_json(entry))
    return expected


def verify_oracle(stage: str, markers: Mapping[str, list[dict[str, Any]]]) -> None:
    actual = list(markers["oracle"])
    expected = load_expected(stage)
    if canonical_json(actual) != canonical_json(expected):
        raise FixtureError(
            f"Spark oracle mismatch for {stage}; expected {len(expected)} rows, "
            f"received {len(actual)} rows"
        )


def summary_by_table(
    markers: Mapping[str, list[dict[str, Any]]], marker: str
) -> dict[str, dict[str, Any]]:
    summaries: dict[str, dict[str, Any]] = {}
    for record in markers[marker]:
        value = record["value"]
        if value.get("summary") is not True:
            continue
        table = record["table"]
        if table in summaries:
            raise FixtureError(f"duplicate {marker} summary for table {table}")
        summaries[table] = value
    return summaries


def validate_stage_markers(
    output_dir: Path,
    stage: str,
    markers: Mapping[str, list[dict[str, Any]]],
) -> None:
    verify_oracle(stage, markers)
    for marker in ("snapshot", "schema", "file", "manifest"):
        if not markers[marker]:
            raise FixtureError(f"Spark emitted no {marker} markers for {stage}")
        summaries = summary_by_table(markers, marker)
        missing = sorted(set(ALL_TABLES) - set(summaries))
        extra = sorted(set(summaries) - set(ALL_TABLES))
        if missing or extra:
            raise FixtureError(
                f"incomplete {marker} summaries for {stage}; missing={missing}, extra={extra}"
            )
        for table, value in summaries.items():
            count = value.get("count")
            if type(count) is not int or count < 0:
                raise FixtureError(
                    f"invalid {marker} count for {stage}/{table}: {count!r}"
                )

    position = stage_number(stage)
    if position == 0:
        return
    previous_stage = STAGES[position - 1]
    previous_path = output_dir / "stages" / f"{previous_stage}.json"
    if not previous_path.is_file():
        raise FixtureError(f"stage {stage} is missing predecessor evidence {previous_stage}")
    previous = read_json(previous_path)
    for table in SNAPSHOT_ADVANCES.get(stage, ()):
        before = summary_by_table(previous, "snapshot")[table].get("max_snapshot_id")
        after = summary_by_table(markers, "snapshot")[table].get("max_snapshot_id")
        if not isinstance(before, int) or not isinstance(after, int) or after <= before:
            raise FixtureError(
                f"snapshot did not advance for {stage}/{table}: {before!r} -> {after!r}"
            )
    if stage == "schema":
        before = summary_by_table(previous, "schema")["schema_evolution"].get(
            "max_schema_id"
        )
        after = summary_by_table(markers, "schema")["schema_evolution"].get(
            "max_schema_id"
        )
        if not isinstance(before, int) or not isinstance(after, int) or after <= before:
            raise FixtureError(
                f"schema id did not advance for schema_evolution: {before!r} -> {after!r}"
            )
    if stage == "compacted":
        snapshots = summary_by_table(markers, "snapshot")
        for table in SNAPSHOT_ADVANCES[stage]:
            kinds = snapshots[table].get("commit_kinds")
            normalized_kinds = (
                {str(kind).upper() for kind in kinds} if isinstance(kinds, list) else set()
            )
            if "COMPACT" not in normalized_kinds:
                raise FixtureError(f"compaction commit is absent for {table}")


def detail_by_table(markers, kind, table):
    return [item["value"] for item in markers[kind]
            if item["table"] == table and not item["value"].get("summary")]


def check_rename(before, after):
    for field in ("snapshot", "files"):
        if before[field] != after[field]:
            raise FixtureError(f"rename changed {field}")
    old, new = before["fields"], after["fields"]
    if (after["schema_id"] <= before["schema_id"]
            or [f["name"] for f in old] != ["id", "old_name"]
            or [old[0], {**old[1], "name": "name"}] != new):
        raise FixtureError("rename changed more than the current field name or did not advance")


def check_compaction(table, before_files, files, snapshot):
    removed = before_files.keys() - files.keys()
    added = files.keys() - before_files.keys()
    if (str(snapshot["commit_kind"]).upper() != "COMPACT" or not removed or not added
            or not any(files[path]["level"] > 0 for path in added)):
        raise FixtureError(f"no new compaction rewrite for {table}")


def file_map(markers, table):
    files = detail_by_table(markers, "file", table)
    result = {row["file_path"].rsplit("/", 1)[-1]: row for row in files}
    if len(result) != len(files):
        raise FixtureError(f"ambiguous data file for {table}")
    return result


def check_changes(stage, files, previous, values):
    if stage != "s2":
        return
    old = [name for name in files if name in previous and (1, 10) in values.get(name, [])]
    new = [name for name in files if name not in previous and (1, 50) in values.get(name, [])]
    deleted = [name for name in files if name not in previous and name not in new
               and any(key == 2 for key, _ in values.get(name, []))]
    if not old or not new or not deleted:
        raise FixtureError("orders_change needs an old file plus separate update and delete commits")


def check_sequence(stage, active, rows, previous):
    higher = [name for name in active if (10, "early-higher") in rows.get(name, [])]
    lower = [name for name in active if (9, "late-lower") in rows.get(name, [])]
    if len(higher) != 1:
        raise FixtureError("missing or duplicated higher sequence file")
    if stage == "s2" and (len(lower) != 1 or lower[0] in previous
                          or higher[0] not in previous or higher[0] == lower[0]):
        raise FixtureError("late lower sequence needs its own new file")
    if stage == "s1" and lower:
        raise FixtureError("lower sequence already present in s1")


def validate_layout(output_dir, stage, markers, formats):
    pos = stage_number(stage)
    previous = read_json(output_dir / "stages" / f"{STAGES[pos-1]}.json") if pos else None
    summaries = {key: summary_by_table(markers, key)
                 for key in ("file", "schema", "snapshot", "manifest")}
    snapshots = summaries["snapshot"]
    if snapshots["empty_append"]["count"] or not snapshots["pk_all_deleted"]["count"]:
        raise FixtureError("empty table and delete-to-empty must have different snapshot histories")
    before = summary_by_table(previous, "snapshot") if previous else {}
    for table in ALL_TABLES:
        for kind in summaries:
            if len(detail_by_table(markers, kind, table)) != summaries[kind][table]["count"]:
                raise FixtureError(f"incomplete {kind} details for {table}")
        # Deleting the last key can leave a tombstone-only run that compacts to no files.
        if previous and table not in SNAPSHOT_ADVANCES[stage] and not (
                stage == "compacted" and table == "pk_all_deleted"):
            if before[table]["max_snapshot_id"] != snapshots[table]["max_snapshot_id"]:
                raise FixtureError(f"unexpected snapshot advance for {table}")

    def latest(table):
        rows = detail_by_table(markers, "snapshot", table)
        matching = [row for row in rows if row["snapshot_id"] == snapshots[table]["max_snapshot_id"]]
        if len(matching) != 1:
            raise FixtureError(f"missing latest snapshot for {table}")
        return matching[0]

    if stage == "compacted":
        for table in SNAPSHOT_ADVANCES[stage]:
            check_compaction(table, file_map(previous, table), file_map(markers, table), latest(table))

    schema_id = summaries["schema"]["append_rename"]["max_schema_id"]
    rename = {"schema_id": schema_id, "fields": formats["rename_schemas"][str(schema_id)],
              "snapshot": latest("append_rename"), "files": file_map(markers, "append_rename")}
    if not rename["files"] or len({f["id"] for f in rename["fields"]}) != 2:
        raise FixtureError("missing original columns or data files for append_rename")
    if stage == "schema":
        check_rename(previous["rename"], rename)
    elif previous and previous["rename"] != rename:
        raise FixtureError("append_rename changed before the schema barrier")
    markers["rename"] = rename
    if (formats["history"].get("id") != rename["snapshot"]["snapshot_id"]
            or formats["history"].get("schema") != rename["snapshot"]["schema_id"]):
        raise FixtureError("before_rename tag does not retain the unchanged snapshot")

    check_changes(stage, file_map(markers, "orders_change"),
                  file_map(previous, "orders_change") if previous else {}, formats["change_rows"])
    mixed = file_map(markers, "mixed_append")
    actual = {str(row["file_format"]).lower() for row in mixed.values()}
    if stage != "s1":
        active = [formats["orc"].get(name) for name, row in mixed.items()
                  if str(row["file_format"]).lower() == "orc"]
        if (not active or any(not entry or entry["stripes"] < 1 for entry in active)
                or sum(entry["rows"] for entry in active) != 65536):
            raise FixtureError("incomplete ORC footer coverage for mixed_append")
    if actual != ({"parquet"} if stage == "s1" else {"orc", "parquet"}):
        raise FixtureError("mixed_append active formats differ from the stage")
    check_sequence(stage, file_map(markers, "pk_sequence"), formats["sequence_rows"],
                   file_map(previous, "pk_sequence") if previous else {})
    limit = file_map(markers, "orders_limit")
    if len(limit) != 2 or any(f["record_count"] != 2 for f in limit.values()):
        raise FixtureError("orders_limit requires two two-row files before SDK plan validation")
    wide = file_map(markers, "orders_wide")
    if len({f["partition"] for f in wide.values()}) != 2 or not all(
            formats["wide_chunks"].get(name) for name in wide):
        raise FixtureError("orders_wide requires two partitions and separate payload chunks")
    orders = file_map(markers, "orders")
    if sum(formats["order_copies"].get(name, 0) == 1 for name in orders) != 2:
        raise FixtureError("duplicate order must occur once in each of two files")
    shards = {row["partition"] for row in detail_by_table(markers, "file", "split_scale")}
    if len(shards) != 32:
        raise FixtureError("split_scale needs 32 physical partitions")


def sanitize_output(output: str, runtime: Runtime) -> str:
    sanitized = output
    for secret in (runtime.access_key, runtime.secret_key):
        if secret:
            sanitized = sanitized.replace(secret, "<redacted>")
    return sanitized


def run_command(
    command: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    stdin: str | None = None,
    redactions: Sequence[str] = (),
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command,
        check=False,
        input=stdin,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=dict(env) if env is not None else None,
    )
    if result.returncode != 0:
        output = result.stdout
        rendered_command = " ".join(command[:4])
        for secret in redactions:
            if secret:
                output = output.replace(secret, "<redacted>")
                rendered_command = rendered_command.replace(secret, "<redacted>")
        raise FixtureError(
            f"command failed with exit {result.returncode}: {rendered_command}\n"
            f"{output[-8000:]}"
        )
    return result


def spark_command(runtime: Runtime, versions: Mapping[str, str], tag: str) -> list[str]:
    return [
        "docker",
        "run",
        # Never pull: the tag was just built from this host's own image store.
        "--pull",
        "never",
        "--interactive",
        "--rm",
        "--platform",
        versions["SPARK_IMAGE_PLATFORM"],
        "--network",
        runtime.docker_network,
        "-e",
        "AWS_ACCESS_KEY_ID",
        "-e",
        "AWS_SECRET_ACCESS_KEY",
        "-e",
        "AWS_REGION=us-east-1",
        "-e", "EXPECTED_SPARK=" + versions["SPARK_VERSION"],
        "-e", "EXPECTED_PAIMON_SPARK=" + versions["PAIMON_SPARK_JAR_SHA1"],
        "-e", "EXPECTED_PAIMON_S3=" + versions["PAIMON_S3_JAR_SHA1"],
        "-e",
        "PAIMON_WAREHOUSE",
        "-e",
        "PAIMON_S3_ENDPOINT",
        "--entrypoint",
        "/bin/bash",
        tag,
        "-lc",
        """
set -euo pipefail
test -e "/opt/spark/jars/spark-sql_2.12-$EXPECTED_SPARK.jar"
echo "$EXPECTED_PAIMON_SPARK  /opt/spark/jars/paimon-spark.jar" | sha1sum -c -
echo "$EXPECTED_PAIMON_S3  /opt/spark/jars/paimon-s3.jar" | sha1sum -c -
sql_file=/tmp/paimon-fixture.sql
cat > "$sql_file"
/opt/spark/bin/spark-sql \
  --master local[2] \
  --conf spark.ui.enabled=false \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.jsonGenerator.ignoreNullFields=false \
  --conf spark.sql.extensions=org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions \
  --conf spark.sql.catalog.paimon=org.apache.paimon.spark.SparkCatalog \
  --conf spark.sql.catalog.paimon.warehouse="$PAIMON_WAREHOUSE" \
  --conf spark.sql.catalog.paimon.s3.endpoint="$PAIMON_S3_ENDPOINT" \
  --conf spark.sql.catalog.paimon.s3.access-key="$AWS_ACCESS_KEY_ID" \
  --conf spark.sql.catalog.paimon.s3.secret-key="$AWS_SECRET_ACCESS_KEY" \
  --conf spark.sql.catalog.paimon.s3.path.style.access=true \
  -f "$sql_file"
""".strip(),
    ]


def run_spark_stage(
    runtime: Runtime,
    versions: Mapping[str, str],
    scope: Scope,
    tag: str,
    stage: str,
) -> str:
    environment = os.environ.copy()
    environment.update(
        {
            "AWS_ACCESS_KEY_ID": runtime.access_key,
            "AWS_SECRET_ACCESS_KEY": runtime.secret_key,
            "AWS_REGION": "us-east-1",
            "PAIMON_WAREHOUSE": scope.warehouse_uri,
            "PAIMON_S3_ENDPOINT": runtime.minio_endpoint_container,
        }
    )
    result = run_command(
        spark_command(runtime, versions, tag),
        env=environment,
        stdin=render_stage(stage),
        redactions=(runtime.access_key, runtime.secret_key),
    )
    return sanitize_output(result.stdout, runtime)


def compose_mc(runtime: Runtime, script: str, target: str) -> str:
    command = [
        "docker",
        "compose",
        "--env-file",
        str(runtime.compose_env),
        "-p",
        runtime.compose_project,
        "-f",
        str(runtime.compose_file),
        "run",
        "--pull",
        "never",
        "--rm",
        "--no-deps",
        "-T",
        "--entrypoint",
        "/bin/sh",
        "mc",
        "-c",
        script,
        "_",
        target,
    ]
    result = run_command(
        command, redactions=(runtime.access_key, runtime.secret_key)
    )
    return sanitize_output(result.stdout, runtime)


def compose_mc_bytes(runtime: Runtime, script: str, target: str) -> bytes:
    command = [
        "docker",
        "compose",
        "--env-file",
        str(runtime.compose_env),
        "-p",
        runtime.compose_project,
        "-f",
        str(runtime.compose_file),
        "run",
        "--pull",
        "never",
        "--rm",
        "--no-deps",
        "-T",
        "--entrypoint",
        "/bin/sh",
        "mc",
        "-c",
        script,
        "_",
        target,
    ]
    result = subprocess.run(
        command,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        output = (result.stdout + result.stderr).decode(errors="replace")
        output = sanitize_output(output, runtime)
        raise FixtureError(
            f"command failed with exit {result.returncode}: {' '.join(command[:4])}\n"
            f"{output[-8000:]}"
        )
    return result.stdout


def cleanup_prefix(runtime: Runtime, warehouse_uri: str) -> None:
    bucket, prefix = validate_warehouse_uri(warehouse_uri)
    target = f"minio/{bucket}/{prefix}/"
    compose_mc(
        runtime,
        """
set -eu
/usr/bin/mc alias set minio http://minio:9000 "${MINIO_ROOT_USER:-admin}" "${MINIO_ROOT_PASSWORD:-admin123}" >/dev/null
/usr/bin/mc rm --recursive --force --quiet "$1"
""".strip(),
        target,
    )


def cleanup_and_assert_empty(runtime: Runtime, warehouse_uri: str, *, report_path: Path | None = None) -> bool:
    cleanup_prefix(runtime, warehouse_uri)
    remaining = collect_objects(runtime, warehouse_uri, allow_empty=True)
    if remaining:
        raise FixtureError(
            f"fixture cleanup left {len(remaining)} objects under the owned prefix"
        )
    if report_path is not None:
        write_json(report_path, {"complete": True, "warehouse_uri": warehouse_uri, "objects_reclaimed": True})
    return True


def collect_objects(
    runtime: Runtime, warehouse_uri: str, *, allow_empty: bool = False
) -> list[dict[str, Any]]:
    bucket, prefix = validate_warehouse_uri(warehouse_uri)
    target = f"minio/{bucket}/{prefix}/"
    output = compose_mc(
        runtime,
        """
set -eu
/usr/bin/mc alias set minio http://minio:9000 "${MINIO_ROOT_USER:-admin}" "${MINIO_ROOT_PASSWORD:-admin123}" >/dev/null
/usr/bin/mc ls --recursive --json "$1"
""".strip(),
        target,
    )
    objects: list[dict[str, Any]] = []
    seen = set()
    prefix_with_slash = f"{prefix}/"
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        if not line.startswith("{"):
            raise FixtureError("unexpected object inventory output")
        try:
            record = json.loads(line)
        except json.JSONDecodeError as error:
            raise FixtureError(f"invalid mc inventory record: {line}") from error
        key = str(record.get("key", ""))
        if record.get("status") == "error" or key.startswith("/"):
            raise FixtureError("invalid inventory response")
        if key.startswith(f"{bucket}/"):
            key = key[len(bucket) + 1 :]
        if key.startswith(prefix_with_slash):
            relative_key = key[len(prefix_with_slash) :]
        elif key and not key.startswith(("fixtures/", "novarocks/")) and ".." not in key.split("/"):
            # Some mc releases return a key relative to the exact listing
            # target. The command cannot list outside that target, and this
            # branch still rejects absolute paths and traversal segments.
            relative_key = key
        else:
            raise FixtureError(f"mc returned an object outside the fixture prefix: {key}")
        if (any(part in ("", ".", "..") for part in relative_key.split("/"))
                or relative_key in seen or not isinstance(record.get("etag"), str)
                or not record["etag"] or type(record.get("size")) is not int or record["size"] < 0):
            raise FixtureError("invalid key, size or ETag in remote inventory")
        seen.add(relative_key)
        objects.append(
            {
                "key": relative_key,
                "size": int(record.get("size", 0)),
                "etag": record.get("etag"),
            }
        )
    objects.sort(key=lambda value: value["key"])
    if not objects and not allow_empty:
        raise FixtureError("external writer published no objects")
    return objects


def expected_objects(output_dir: Path) -> list[dict[str, Any]]:
    objects = read_json(output_dir / "objects.json")
    if not isinstance(objects, list) or not objects:
        raise FixtureError("objects.json must contain a non-empty object inventory")
    normalized: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in objects:
        if not isinstance(item, dict):
            raise FixtureError("objects.json entries must be JSON objects")
        normalized_item = {
            "key": item.get("key"),
            "size": item.get("size"),
            "etag": item.get("etag"),
        }
        key = normalized_item["key"]
        if (
            not isinstance(key, str)
            or not key
            or key.startswith("/")
            or ".." in key.split("/")
            or key in seen
            or not isinstance(normalized_item["size"], int)
            or normalized_item["size"] < 0
            or not isinstance(normalized_item["etag"], str)
            or not normalized_item["etag"]
        ):
            raise FixtureError(f"invalid or duplicate objects.json entry: {item!r}")
        seen.add(key)
        normalized.append(normalized_item)
    normalized.sort(key=lambda value: value["key"])
    return normalized


def verify_remote_inventory(
    output_dir: Path, runtime: Runtime, warehouse_uri: str
) -> list[dict[str, Any]]:
    expected = expected_objects(output_dir)
    actual = collect_objects(runtime, warehouse_uri)
    if actual != expected:
        raise FixtureError(
            "remote fixture inventory differs from objects.json; refusing reuse or cleanup"
        )
    return actual


def object_table(key: str) -> str | None:
    parts = key.split("/")
    for position, part in enumerate(parts[:-1]):
        if part == "fixture.db" and position + 1 < len(parts):
            table = parts[position + 1]
            return table if table in ALL_TABLES else None
    return None


def read_remote_object(
    runtime: Runtime, warehouse_uri: str, relative_key: str
) -> bytes:
    bucket, prefix = validate_warehouse_uri(warehouse_uri)
    if (
        not relative_key
        or relative_key.startswith("/")
        or ".." in relative_key.split("/")
    ):
        raise FixtureError(f"invalid fixture object key: {relative_key!r}")
    target = f"minio/{bucket}/{prefix}/{relative_key}"
    return compose_mc_bytes(
        runtime,
        """
set -eu
/usr/bin/mc alias set minio http://minio:9000 "${MINIO_ROOT_USER:-admin}" "${MINIO_ROOT_PASSWORD:-admin123}" >/dev/null
/usr/bin/mc cat "$1"
""".strip(),
        target,
    )


def inspect_object_formats(
    runtime: Runtime, warehouse_uri: str, objects: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    try:
        import fastavro  # type: ignore[import-not-found]
        import pyarrow.parquet as parquet  # type: ignore[import-not-found]
    except ImportError as error:
        raise FixtureError(
            "format inspection requires the pinned packages in requirements.txt"
        ) from error

    parquet_codecs: dict[str, set[str]] = {}
    manifest_codecs: dict[str, set[str]] = {}
    inspected: list[dict[str, str]] = []
    rename_schemas, order_copies, sequence_rows = {}, {}, {}
    history = {}
    change_rows, stripes, wide_chunks = {}, {}, {}
    for item in objects:
        key = str(item["key"])
        table = object_table(key)
        if table is None:
            continue
        basename = key.rsplit("/", 1)[-1]
        if table == "append_rename" and re.fullmatch(r"schema-[0-9]+", basename):
            schema = json.loads(read_remote_object(runtime, warehouse_uri, key))
            rename_schemas[basename[7:]] = schema["fields"]
        if table == "append_rename" and key.endswith("/tag/tag-before_rename"):
            tag = json.loads(read_remote_object(runtime, warehouse_uri, key))
            sec, ms = divmod(tag["timeMillis"], 1000)
            instant = datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            history = {"id": tag["id"], "schema": tag["schemaId"], "instant": f"{instant}.{ms:03d}"}
        if table == "mixed_append" and basename.endswith(".orc"):
            import pyarrow.orc as orc
            data = orc.ORCFile(io.BytesIO(read_remote_object(runtime, warehouse_uri, key)))
            stripes[basename] = {"stripes": data.nstripes, "rows": data.nrows}
            inspected.append({"key": key, "kind": "orc-footer"})
        is_parquet = basename.endswith(".parquet")
        is_manifest = "/manifest/" in f"/{key}" and basename.startswith("manifest-")
        if not is_parquet and not is_manifest:
            continue
        content = read_remote_object(runtime, warehouse_uri, key)
        if is_parquet:
            try:
                data = parquet.ParquetFile(io.BytesIO(content))
                metadata = data.metadata
                if table == "orders" and "/dt=2026-12-30/" in key:
                    order_copies[basename] = sum(
                        row == {"id": 1, "amount": 10}
                        for row in data.read(columns=["id", "amount"]).to_pylist()
                    )
                if table == "orders_wide":
                    for group in range(metadata.num_row_groups):
                        block = metadata.row_group(group)
                        for index in range(block.num_columns):
                            col = block.column(index)
                            if col.path_in_schema == "payload" and col.total_compressed_size > 0:
                                offsets = (col.data_page_offset, col.dictionary_page_offset)
                                wide_chunks.setdefault(basename, []).append({
                                    "start": min(n for n in offsets if n is not None and n >= 0),
                                    "length": col.total_compressed_size,
                                })
                if table == "orders_change":
                    change_rows[basename] = [(r["id"], r["amount"])
                                             for r in data.read(columns=["id", "amount"]).to_pylist()]
                if table == "pk_sequence":
                    sequence_rows[basename] = [
                        (row["seq"], row["value"])
                        for row in data.read(columns=["id", "seq", "value"]).to_pylist()
                        if row.get("id") == 5
                    ]
            except Exception as error:
                raise FixtureError(f"cannot inspect Parquet footer for {key}: {error}") from error
            codecs = {
                (
                    "LZ4"
                    if str(metadata.row_group(group).column(column).compression).upper()
                    == "LZ4_RAW"
                    else str(metadata.row_group(group).column(column).compression).upper()
                )
                for group in range(metadata.num_row_groups)
                for column in range(metadata.row_group(group).num_columns)
            }
            if not codecs:
                raise FixtureError(f"Parquet object has no column codec metadata: {key}")
            parquet_codecs.setdefault(table, set()).update(codecs)
            inspected.append({"key": key, "kind": "parquet-footer"})
        else:
            try:
                reader = fastavro.reader(io.BytesIO(content))
                codec = reader.metadata.get("avro.codec", "null")
            except Exception as error:
                raise FixtureError(f"cannot inspect Avro OCF header for {key}: {error}") from error
            if isinstance(codec, bytes):
                codec = codec.decode("ascii")
            manifest_codecs.setdefault(table, set()).add(str(codec).lower())
            inspected.append({"key": key, "kind": "avro-ocf-header"})

    expected_parquet = {
        "append_none": {"UNCOMPRESSED"},
        "append_snappy": {"SNAPPY"},
        "append_zstd": {"ZSTD"},
        "append_lz4": {"LZ4"},
    }
    expected_manifest = {
        "append_none": {"null"},
        "append_snappy": {"snappy"},
        "append_zstd": {"zstandard"},
    }
    for table, expected in expected_parquet.items():
        if parquet_codecs.get(table) != expected:
            raise FixtureError(
                f"Parquet footer codec mismatch for {table}: "
                f"expected {sorted(expected)}, found {sorted(parquet_codecs.get(table, set()))}"
            )
    for table, expected in expected_manifest.items():
        if manifest_codecs.get(table) != expected:
            raise FixtureError(
                f"Avro manifest codec mismatch for {table}: "
                f"expected {sorted(expected)}, found {sorted(manifest_codecs.get(table, set()))}"
            )
    if not inspected:
        raise FixtureError("no Parquet footer or Avro OCF header was inspected")
    return {
        "parquet": {table: sorted(values) for table, values in sorted(parquet_codecs.items())},
        "avro_manifest": {
            table: sorted(values) for table, values in sorted(manifest_codecs.items())
        },
        "inspected": inspected,
        "rename_schemas": rename_schemas, "order_copies": order_copies,
        "history": history,
        "wide_chunks": wide_chunks,
        "sequence_rows": sequence_rows, "change_rows": change_rows, "orc": stripes,
    }


def publish_configs(output_dir: Path, runtime: Runtime, scope: Scope) -> None:
    source = runtime.fe_etc_dir
    if not (source / "config.properties").is_file():
        raise FixtureError(f"FE role directory does not contain config.properties: {source}")
    for path in sorted(source.rglob("*")):
        if path.is_symlink():
            raise FixtureError("FE role inputs must come from one immutable fixture publication")
        if path.is_file():
            target = output_dir / "base-server" / path.relative_to(source)
            atomic_write(target, redact_config_secrets(path.read_text(), runtime).encode())
    if runtime.sql_config.is_file():
        sql_config = redact_config_secrets(runtime.sql_config.read_text(), runtime).rstrip() + "\n"
    else:
        raise FixtureError(f"SQL runner config does not exist: {runtime.sql_config}")
    atomic_write(output_dir / "sql-runner.toml", sql_config.encode())


def redact_config_secrets(value: str, runtime: Runtime) -> str:
    replacements = (
        (runtime.secret_key, "${ENV:AWS_S3_SECRET_ACCESS_KEY}"),
        (runtime.access_key, "${ENV:AWS_S3_ACCESS_KEY_ID}"),
    )
    redacted = value
    for secret, reference in sorted(replacements, key=lambda item: len(item[0]), reverse=True):
        if secret:
            redacted = redacted.replace(secret, reference)
    return redacted


def assert_artifacts_secret_free(output_dir: Path, runtime: Runtime) -> None:
    secrets = tuple(
        secret.encode() for secret in (runtime.access_key, runtime.secret_key) if secret
    )
    for path in output_dir.rglob("*"):
        if not path.is_file() or path.name in {".fixture.lock", "FAILED.json"}:
            continue
        content = path.read_bytes()
        for secret in secrets:
            if secret in content:
                raise FixtureError(
                    f"generated artifact contains an object-store credential: {path}"
                )


def artifact_entry(path: Path, output_dir: Path) -> dict[str, Any]:
    return {
        "path": path.relative_to(output_dir).as_posix(),
        "sha256": sha256_file(path),
        "bytes": path.stat().st_size,
    }


def verify_ready(output_dir: Path) -> dict[str, Any]:
    manifest_path = output_dir / "manifest.json"
    ready_path = output_dir / "READY"
    if not manifest_path.is_file() or not ready_path.is_file():
        raise FixtureError(f"fixture is not READY: {output_dir}")
    expected = f"sha256:{sha256_file(manifest_path)}"
    actual = ready_path.read_text().strip()
    if actual != expected:
        raise FixtureError(f"READY digest mismatch: expected {expected}, found {actual}")
    return verify_manifest(output_dir, expected.removeprefix("sha256:"))


def verify_manifest(output_dir: Path, digest: str) -> dict[str, Any]:
    manifest_path = output_dir / "manifest.json"
    raw = manifest_path.read_bytes()
    if sha256_bytes(raw) != digest:
        raise FixtureError("manifest changed during verification")
    manifest = json.loads(raw)
    if manifest.get("fixture_kind") != FIXTURE_KIND:
        raise FixtureError("manifest fixture kind is not PAI-1")
    validate_warehouse_uri(str(manifest.get("warehouse_uri", "")))
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise FixtureError("manifest must contain a non-empty artifact inventory")
    required_artifacts = {"state.json", "objects.json", "formats.json"}
    version = manifest.get("publication_version", 1)
    if version not in (1, 2):
        raise FixtureError("unknown publication version")
    if version == 2:
        required_artifacts.update({"base-server/config.properties", "sql-runner.toml"})
        for stage in STAGES[:stage_number(manifest["last_stage"]) + 1]:
            required_artifacts.update({f"stages/{stage}.json", f"logs/{stage}.log", f"rendered/{stage}.sql"})
    artifact_names: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict) or not isinstance(artifact.get("path"), str):
            raise FixtureError("manifest artifact entry is invalid")
        relative = Path(artifact["path"])
        if relative.is_absolute() or ".." in relative.parts or relative.as_posix() in artifact_names:
            raise FixtureError(f"manifest artifact path is unsafe or duplicate: {relative}")
        artifact_names.add(relative.as_posix())
        path = output_dir / relative
        if (
            not path.is_file()
            or path.resolve() != path.absolute()
            or sha256_file(path) != artifact.get("sha256")
            or path.stat().st_size != artifact.get("bytes")
        ):
            raise FixtureError(f"fixture artifact digest mismatch: {path}")
    missing = required_artifacts - artifact_names
    if missing:
        raise FixtureError(f"manifest is missing required artifacts: {sorted(missing)}")
    if version == 2:
        state = read_json(output_dir / "state.json")
        for key in ("run_id", "warehouse_uri", "binding", "fixture_definition_sha256", "last_stage"):
            if state.get(key) != manifest.get(key):
                raise FixtureError("state differs from manifest: " + key)
        for name in ("objects", "formats"):
            if manifest.get(name + "_sha256") != sha256_file(output_dir / f"{name}.json"):
                raise FixtureError(name + " digest mismatch")
        inventory = expected_objects(output_dir)
        for stage in STAGES[:stage_number(manifest["last_stage"]) + 1]:
            receipt = read_json(output_dir / "stages" / f"{stage}.json")["publication"]
            if (receipt["stage"] != stage or receipt["image_id"] != manifest["writer"]["image_id"]
                    or receipt["sql_sha256"] != sha256_file(output_dir / "rendered" / f"{stage}.sql")):
                raise FixtureError("stage receipt differs from manifest")
        if receipt["objects"] != inventory or receipt["formats"] != read_json(output_dir / "formats.json"):
            raise FixtureError("final stage inventory or formats differ")
    if manifest.get("secret_scan") != "passed":
        raise FixtureError("manifest does not record a successful secret scan")
    return manifest


def state_matches(
    manifest: Mapping[str, Any], scope: Scope, definition_sha256: str
) -> None:
    expected = {
        "fixture_kind": FIXTURE_KIND,
        "run_id": scope.run_id,
        "warehouse_uri": scope.warehouse_uri,
        "fixture_definition_sha256": definition_sha256,
    }
    for name, value in expected.items():
        if manifest.get(name) != value:
            raise FixtureError(
                f"existing fixture {name} mismatch: expected {value!r}, "
                f"found {manifest.get(name)!r}"
            )


def stage_number(stage: str) -> int:
    try:
        return STAGES.index(stage)
    except ValueError as error:
        raise FixtureError(f"unknown fixture stage: {stage}") from error


def write_manifest(
    output_dir: Path,
    scope: Scope,
    versions: Mapping[str, str],
    definition_sha256: str,
    writer_receipt: Mapping[str, str],
    last_stage: str,
    objects: list[dict[str, Any]],
) -> dict[str, Any]:
    artifacts: list[dict[str, Any]] = []
    for path in sorted((output_dir / "stages").glob("*.json")):
        artifacts.append(artifact_entry(path, output_dir))
    for path in sorted((output_dir / "history").glob("*/*")):
        artifacts.append(artifact_entry(path, output_dir))
    for path in sorted((output_dir / "logs").glob("*.log")):
        artifacts.append(artifact_entry(path, output_dir))
    for path in sorted((output_dir / "rendered").glob("*.sql")):
        artifacts.append(artifact_entry(path, output_dir))
    for name in (
        "state.json",
        "objects.json",
        "formats.json",
        "sql-runner.toml",
    ):
        artifacts.append(artifact_entry(output_dir / name, output_dir))
    for path in sorted((output_dir / "base-server").rglob("*")):
        if path.is_file():
            artifacts.append(artifact_entry(path, output_dir))
    manifest = {
        "fixture_kind": FIXTURE_KIND,
        "run_id": scope.run_id,
        "warehouse_uri": scope.warehouse_uri,
        "bucket": scope.bucket,
        "prefix": scope.prefix,
        "last_stage": last_stage,
        "fixture_definition_sha256": definition_sha256,
        "writer": {
            **writer_receipt,
            "recommended_versions": {"spark": versions["SPARK_VERSION"], "paimon": versions["PAIMON_VERSION"]},
        },
        "catalog": {
            "type": "filesystem",
            "database": "fixture",
            "endpoint": None,
            "region": "us-east-1",
            "path_style_access": True,
            "credential_bindings": {
                "object_store_metadata": {
                    "name": None,
                    "generation": None,
                    "consumer_role": "frontend",
                },
                "object_store_data": {
                    "name": None,
                    "generation": None,
                    "consumer_role": "backend",
                },
            },
        },
        "object_count": len(objects),
        "object_bytes": sum(item["size"] for item in objects),
        "objects_sha256": sha256_file(output_dir / "objects.json"),
        "formats_sha256": sha256_file(output_dir / "formats.json"),
        "secret_scan": "passed",
        "artifacts": artifacts,
    }
    # Endpoint and credential binding names are useful non-secret inputs, but
    # are filled by prepare after the generic manifest body is built.
    return manifest


@contextlib.contextmanager
def prefix_lock(warehouse_uri: str):
    """All controllers for a fixture store share this local state directory."""
    validate_warehouse_uri(warehouse_uri)
    root = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state")
    directory = root / "novarocks/paimon-read"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / sha256_bytes(warehouse_uri.encode())).open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise FixtureError("warehouse is busy in another output directory") from error
        yield


def runtime_binding(runtime: Runtime) -> dict[str, str]:
    return {
        "env_id": runtime.env_id,
        "endpoint": runtime.minio_endpoint_host,
        "container_endpoint": runtime.minio_endpoint_container,
        "compose_project": runtime.compose_project,
        "credential_name": runtime.credential_name,
        "credential_generation": runtime.credential_generation,
    }


def require_binding(record: dict, runtime: Runtime):
    if record.get("binding") != runtime_binding(runtime):
        raise FixtureError("fixture environment or credential binding differs")


def execute_prepare(args: argparse.Namespace) -> int:
    output_dir = Path(args.output_dir).expanduser().resolve()
    if output_dir == Path("/"):
        raise FixtureError("output directory cannot be the filesystem root")
    env_file = Path(args.env_file).resolve()
    runtime = None if args.dry_run else load_runtime(env_file)
    env_id = require_value(parse_env_file(env_file), "NOVA_ENV_ID")
    if runtime and runtime.env_id != env_id:
        raise FixtureError("environment changed during preparation")
    versions = load_versions()
    definition = fixture_definition_sha256()
    scope = make_scope(args.run_id, env_id, definition)
    output_dir.mkdir(parents=True, exist_ok=True)
    with (output_dir / ".fixture.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        empty = all(path.name == ".fixture.lock" for path in output_dir.iterdir())
        if args.dry_run:
            if not empty:
                raise FixtureError("dry-run requires an empty output directory")
            for stage in STAGES[: stage_number(args.stop_after) + 1]:
                atomic_write(output_dir / "rendered" / f"{stage}.sql", render_stage(stage).encode())
            report = {
                "fixture_kind": FIXTURE_KIND, "run_id": scope.run_id,
                "warehouse_uri": scope.warehouse_uri, "target_stage": args.stop_after,
                "fixture_definition_sha256": definition, "ready_published": False,
                "writer": {"spark_version": versions["SPARK_VERSION"],
                           "paimon_version": versions["PAIMON_VERSION"]},
            }
            write_json(output_dir / "dry-run.json", report)
            print(json.dumps(report, sort_keys=True))
            return 0

        with prefix_lock(scope.warehouse_uri):
            if empty:
                if collect_objects(runtime, scope.warehouse_uri, allow_empty=True):
                    raise FixtureError("warehouse already owned by another publication")
                writer = prepare_writer_image(getattr(args, "fixture_store", None))
                start = 0
            else:
                existing = verify_ready(output_dir)
                state_matches(existing, scope, definition)
                if existing.get("publication_version") != 2:
                    raise FixtureError("legacy fixture is verify/cleanup only")
                require_binding(existing, runtime)
                verify_remote_inventory(output_dir, runtime, scope.warehouse_uri)
                start = stage_number(existing["last_stage"]) + 1
                if start > stage_number(args.stop_after):
                    print(output_dir / "manifest.json")
                    return 0
                writer = existing["writer"]

            if not writer.get("image_id"):
                raise FixtureError("original writer image is unknown")
            for stage in STAGES[start:stage_number(args.stop_after) + 1]:
                publish_stage(output_dir, runtime, scope, versions, definition, writer, stage)
    print(output_dir / "manifest.json")
    return 0


def publish_stage(output_dir, runtime, scope, versions, definition, writer, stage):
    start = time.monotonic()
    state = {
        "fixture_kind": FIXTURE_KIND, "publication_version": 2,
        "run_id": scope.run_id, "warehouse_uri": scope.warehouse_uri,
        "fixture_definition_sha256": definition, "binding": runtime_binding(runtime),
        "writer": writer, "last_stage": stage,
    }
    ready = output_dir / "READY"
    if ready.exists():
        previous = read_json(output_dir / "manifest.json")
        history = output_dir / "history" / previous["last_stage"]
        for name in ("manifest.json", "READY", "state.json", "objects.json", "formats.json"):
            atomic_write(history / name, (output_dir / name).read_bytes())
        ready.unlink()

    objects = None
    try:
        write_json(output_dir / "state.json", state)
        sql = render_stage(stage)
        atomic_write(output_dir / "rendered" / f"{stage}.sql", sql.encode())
        output = sanitize_output(run_spark_stage(runtime, versions, scope, writer["image_id"], stage), runtime)
        atomic_write(output_dir / "logs" / f"{stage}.log", output.encode())
        markers = parse_markers(output, stage)
        validate_stage_markers(output_dir, stage, markers)
        objects = collect_objects(runtime, scope.warehouse_uri)
        formats = inspect_object_formats(runtime, scope.warehouse_uri, objects)
        validate_layout(output_dir, stage, markers, formats)
        markers["publication"] = {
            "stage": stage, "timezone": "UTC", "verified_inputs": dict(versions), "image_id": writer["image_id"],
            "sql_sha256": sha256_bytes(sql.encode()), "objects": objects, "formats": formats,
            "elapsed_seconds": round(time.monotonic() - start, 3),
            "oracle_rows": len(markers["oracle"]), "tables": len(ALL_TABLES),
        }
        write_json(output_dir / "stages" / f"{stage}.json", markers)
        write_json(output_dir / "objects.json", objects)
        write_json(output_dir / "formats.json", formats)
        if stage == "s1":
            publish_configs(output_dir, runtime, scope)
        manifest = write_manifest(output_dir, scope, versions, definition, writer, stage, objects)
        manifest["publication_version"] = 2
        manifest["binding"] = runtime_binding(runtime)
        manifest["catalog"]["endpoint"] = runtime.minio_endpoint_host
        for binding in manifest["catalog"]["credential_bindings"].values():
            binding["name"] = runtime.credential_name
            binding["generation"] = runtime.credential_generation
        write_json(output_dir / "manifest.json", manifest)
        assert_artifacts_secret_free(output_dir, runtime)
        verify_remote_inventory(output_dir, runtime, scope.warehouse_uri)
        digest = sha256_file(output_dir / "manifest.json")
        verify_manifest(output_dir, digest)
        atomic_write(ready, f"sha256:{digest}\n".encode())
    except Exception as error:
        failure = {**state, "error": sanitize_output(str(error), runtime)}
        # Never replay a partial INSERT. Preserve evidence and require explicit cleanup.
        if objects is not None:
            # Never adopt a changed inventory after detecting drift at publication.
            failure["objects"] = objects
        else:
            with contextlib.suppress(FixtureError):
                failure["objects"] = collect_objects(runtime, scope.warehouse_uri, allow_empty=True)
        write_json(output_dir / "FAILED.json", failure)
        atomic_write(output_dir / "FAILED.sha256", sha256_file(output_dir / "FAILED.json").encode())
        raise FixtureError(failure["error"]) from None


def execute_cleanup(args: argparse.Namespace) -> int:
    root = Path(args.output_dir).expanduser().resolve()
    if not root.is_dir():
        raise FixtureError("fixture output directory does not exist")
    with (root / ".fixture.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        ready = root / "READY"
        pending = root / "CLEANING"
        if (root / "CLEANED").exists():
            raise FixtureError("fixture already cleaned")
        if ready.is_file():
            record = verify_ready(root)
        elif pending.is_file():
            record = verify_manifest(root, pending.read_text().strip().removeprefix("sha256:"))
        else:
            if not (root / "FAILED.sha256").is_file() or (
                sha256_file(root / "FAILED.json") != (root / "FAILED.sha256").read_text()
            ):
                raise FixtureError("unverified failure record, manual review required")
            record = read_json(root / "FAILED.json")
            if record.get("publication_version") != 2 or not isinstance(record.get("objects"), list):
                raise FixtureError("missing failure inventory, manual review required")
        if record.get("run_id") != args.run_id:
            raise FixtureError("run id mismatch")
        uri = record["warehouse_uri"]
        validate_warehouse_uri(uri)
        if args.dry_run:
            print(uri)
            return 0
        runtime = load_runtime(Path(args.env_file).resolve())
        definition = record["fixture_definition_sha256"]
        scope = make_scope(args.run_id, runtime.env_id, definition)
        state_matches(record, scope, definition)
        if record.get("publication_version") == 2:
            require_binding(record, runtime)
        elif record["catalog"]["endpoint"] != runtime.minio_endpoint_host:
            raise FixtureError("legacy fixture endpoint differs")
        with prefix_lock(uri):
            expected = expected_objects(root) if ready.exists() or pending.exists() else record["objects"]
            actual = collect_objects(runtime, uri, allow_empty=True)
            if actual != expected and not (pending.exists() and not actual):
                raise FixtureError("inventory drift, refusing cleanup")
            if ready.exists():
                ready.replace(pending)
            cleanup_and_assert_empty(runtime, uri, report_path=root / "cleanup-report.json")
            write_json(root / "CLEANED", {
                "fixture_kind": FIXTURE_KIND, "objects_reclaimed": True,
                "cleanup_owner": "fixture-producer", "run_id": args.run_id,
                "warehouse_uri": uri, "input_sha256": sha256_bytes(canonical_json(record)),
            })
            pending.unlink(missing_ok=True)
    print(uri)
    return 0


def execute_verify(args: argparse.Namespace) -> int:
    manifest = verify_ready(Path(args.output_dir).expanduser().resolve())
    print(json.dumps(manifest, sort_keys=True))
    return 0


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    commands = result.add_subparsers(dest="command", required=True)

    prepare = commands.add_parser("prepare", help="write or advance a fixture")
    prepare.add_argument("--run-id", required=True)
    prepare.add_argument("--output-dir", required=True)
    prepare.add_argument("--env-file", required=True)
    prepare.add_argument("--fixture-store", default=os.environ.get("NOVA_FIXTURE_STORE"))
    prepare.add_argument("--stop-after", choices=STAGES, default="schema")
    prepare.add_argument("--dry-run", action="store_true")
    prepare.set_defaults(handler=execute_prepare)

    cleanup = commands.add_parser("cleanup", help="remove one manifest-owned prefix")
    cleanup.add_argument("--output-dir", required=True)
    cleanup.add_argument("--env-file", required=True)
    cleanup.add_argument("--run-id", required=True)
    cleanup.add_argument("--dry-run", action="store_true")
    cleanup.set_defaults(handler=execute_cleanup)

    verify = commands.add_parser("verify", help="verify READY and all artifact hashes")
    verify.add_argument("--output-dir", required=True)
    verify.set_defaults(handler=execute_verify)
    return result


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        return int(args.handler(args))
    except FixtureError as error:
        print(f"paimon fixture error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
